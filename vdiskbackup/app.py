"""Flask application for the virtual disk + incremental online backup demo.

HTTP surface
------------
GET  /                     HTML console
GET  /api/disk             block list, dirty flags, revision counters
GET  /api/block/<id>       one block, hex + legible body
PUT  /api/block/<id>       write one block (JSON {"data": "..."} or raw body)
POST /api/backup/start     start one backup (single-flight), optional delay_ms/retry
POST /api/backup/delay     change per-block throttle of the running export
POST /api/backup/pause     pause the running export
POST /api/backup/resume    resume a paused export
POST /api/backup/abort     abort the running export (keeps the old package)
POST /api/prune/start      retire one intermediate restore point
GET  /api/status           live export progress + metrics + download/prune info
GET  /download[?id=N]      download the latest (or a given) retained package
"""

from __future__ import annotations

import base64
import os
import re
import threading
from pathlib import Path
from typing import Any

from flask import (
    Flask,
    abort,
    jsonify,
    render_template,
    request,
    send_file,
)
from werkzeug.exceptions import BadRequest

from .coordination import ActivityGate, DownloadRegistry
from .db import BLOCK_COUNT, BLOCK_SIZE, Store
from .engine import BackupManager
from .prune import PruneError, PruneManager

def create_app(config: dict[str, Any] | None = None) -> Flask:
    cfg = {
        "DATABASE": os.environ.get("VDISK_DB", "/data/vdisk.db"),
        "PACKAGES_DIR": os.environ.get("VDISK_PACKAGES", "/data/packages"),
        "MAX_CONTENT_LENGTH": BLOCK_SIZE * 4,
        # Test hook: when set, building a prune replacement raises after the
        # temp ZIP is written, simulating a new-package generation failure.
        "PRUNE_FAIL_BUILD": False,
        # Test/demo hook: throttle each download body chunk by this many ms so
        # an in-flight download overlaps a concurrent prune.
        "SLOW_DOWNLOAD_MS": 0,
    }
    if config:
        cfg.update(config)

    app = Flask(__name__, template_folder="templates", static_folder="static")
    app.config.update(cfg)

    db_path = app.config["DATABASE"]
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    store = Store(db_path)
    store.initialise()
    packages_dir = Path(app.config["PACKAGES_DIR"])
    gate = ActivityGate()
    downloads = DownloadRegistry()
    manager = BackupManager(store, packages_dir, gate=gate)
    pruner = PruneManager(store, packages_dir, gate, downloads)
    if app.config.get("PRUNE_FAIL_BUILD"):
        pruner.fail_build = True  # type: ignore[attr-defined]
    # Test/demo latches: backup id -> Event held for the download's lifetime.
    slow_latches: dict[int, Any] = {}

    # WSGI wrapper that guarantees download-hold release.  Real servers close
    # the returned iterator (and Flask's call_on_close handles it there); the
    # test client path does not close the original response, so we attach the
    # release to the iterator itself for both cases.
    flask_wsgi = app.wsgi_app

    def wsgi_app(environ, start_response):
        # Expose any registered slow-download latch to the download view via
        # the WSGI environ (test/demo hook only).
        qs = environ.get("QUERY_STRING", "")
        for token in qs.split("&"):
            if token.startswith("id="):
                try:
                    latch_id = int(token[3:])
                except ValueError:
                    break
                latch = slow_latches.get(latch_id)
                if latch is not None:
                    environ["vdisk.slow_latch"] = latch
                break
        result = flask_wsgi(environ, start_response)
        hold_id = environ.get("vdisk.download_hold")
        if hold_id is None:
            return result

        class _ReleasingIterator:
            def __iter__(self):
                return self

            def __next__(self):
                return next(result)

            def close(self):
                close = getattr(result, "close", None)
                if close is not None:
                    close()
                downloads.release(hold_id)

        return _ReleasingIterator()

    app.wsgi_app = wsgi_app  # type: ignore[assignment]

    app.extensions["vdisk"] = {
        "store": store,
        "manager": manager,
        "pruner": pruner,
        "gate": gate,
        "downloads": downloads,
        "slow_latches": slow_latches,
    }

    # ---------------------------------------------------------------- helpers
    def _json() -> dict[str, Any]:
        try:
            data = request.get_json(silent=True)
        except BadRequest:
            data = None
        return data if isinstance(data, dict) else {}

    def _error(status: int, msg: str, **extra: Any):
        payload = {"ok": False, "error": msg}
        payload.update(extra)
        return jsonify(payload), status

    def _parse_body() -> bytes:
        """Accept raw bytes or hex/base64/zero form in JSON."""
        if request.is_json:
            data = _json()
            if "data" in data:
                raw = data["data"]
                if not isinstance(raw, str):
                    raise ValueError("data must be a string")
                return _decode_block_text(raw)
            return b""
        if request.data:
            return request.get_data(cache=False, as_text=False)
        return b""

    # ------------------------------------------------------------------ pages
    @app.get("/")
    def index():
        return render_template(
            "index.html",
            block_count=BLOCK_COUNT,
            block_size=BLOCK_SIZE,
        )

    # ------------------------------------------------------------------- API
    @app.get("/api/disk")
    def api_disk():
        stats = store.disk_stats()
        return jsonify({
            "ok": True,
            "block_count": stats["block_count"],
            "block_size": stats["block_size"],
            "dirty": stats["dirty"],
            "written": stats["written"],
            "revisions": stats["revisions"],
            "blocks": stats["blocks"],
        })

    @app.get("/api/block/<int:block_id>")
    def api_get_block(block_id: int):
        if not 0 <= block_id < BLOCK_COUNT:
            return _error(404, f"block id out of range 0..{BLOCK_COUNT - 1}")
        row = store.read_block(block_id)
        if row is None:
            return _error(404, "block not found")
        body = bytes(row["body"])
        return jsonify({
            "ok": True,
            "block_id": block_id,
            "rev": row["rev"],
            "dirty": bool(row["dirty"]),
            "updated_at": row["updated_at"],
            "size": len(body),
            "non_zero_bytes": sum(1 for b in body if b != 0),
            "hex": body.hex(),
            "preview": _preview(body),
        })

    @app.put("/api/block/<int:block_id>")
    def api_put_block(block_id: int):
        if not 0 <= block_id < BLOCK_COUNT:
            return _error(404, f"block id out of range 0..{BLOCK_COUNT - 1}")
        try:
            body = _parse_body()
        except ValueError as exc:
            return _error(400, str(exc))
        if len(body) != BLOCK_SIZE:
            return _error(
                400,
                f"body must be exactly {BLOCK_SIZE} bytes (got {len(body)})",
            )
        try:
            result = store.write_block(block_id, body)
        except KeyError:
            return _error(404, "block not found")
        return jsonify({"ok": True, **result})

    # --------------------------------------------------------------- backups
    @app.post("/api/backup/start")
    def api_backup_start():
        data = _json()
        try:
            delay_ms = int(data.get("delay_ms", 0) or 0)
        except (TypeError, ValueError):
            return _error(400, "delay_ms must be an integer")
        retry = bool(data.get("retry", False))
        try:
            status = manager.start(delay_ms=delay_ms, retry=retry)
        except RuntimeError as exc:
            return _error(409, str(exc))
        except ValueError as exc:
            return _error(409, str(exc))
        return jsonify({"ok": True, **status})

    @app.post("/api/backup/delay")
    def api_backup_delay():
        data = _json()
        try:
            delay_ms = int(data.get("delay_ms", 0) or 0)
        except (TypeError, ValueError):
            return _error(400, "delay_ms must be an integer")
        if delay_ms < 0 or delay_ms > 60_000:
            return _error(400, "delay_ms must be between 0 and 60000")
        if not manager.busy():
            return _error(409, "no backup is running")
        return jsonify({"ok": True, **manager.set_delay(delay_ms)})

    @app.post("/api/backup/pause")
    def api_backup_pause():
        if not manager.busy():
            return _error(409, "no backup is running")
        return jsonify({"ok": True, **manager.pause()})

    @app.post("/api/backup/resume")
    def api_backup_resume():
        if not manager.busy():
            return _error(409, "no backup is running")
        return jsonify({"ok": True, **manager.resume()})

    @app.post("/api/backup/abort")
    def api_backup_abort():
        if not manager.busy():
            return _error(409, "no backup is running")
        return jsonify({"ok": True, **manager.abort()})

    # ------------------------------------------------------------- pruning
    @app.post("/api/prune/start")
    def api_prune_start():
        data = _json()
        try:
            target_id = int(data.get("backup_id"))
        except (TypeError, ValueError):
            return _error(400, "backup_id must be an integer")
        if manager.busy():
            return _error(409, "备份导出正在进行：淘汰与备份导出互斥，请等导出结束")
        try:
            result = pruner.prune(target_id)
        except PruneError as exc:
            # Validation mistakes are 400; busy/conflict style failures are 409.
            status = 409 if "互斥" in str(exc) or "正在" in str(exc) else 400
            return _error(status, str(exc), prune=pruner.status())
        return jsonify({"ok": True, **result})

    @app.get("/api/status")
    def api_status():
        data = manager.status()
        data["disk"] = _disk_summary(store)
        data["history"] = [_public_history(h) for h in store.history(limit=12)]
        data["prune"] = pruner.status()
        data["downloads"] = downloads.snapshot()
        return jsonify({"ok": True, **data})

    # -------------------------------------------------------------- download
    @app.get("/download")
    def download():
        wanted = request.args.get("id", type=int)
        if wanted is not None:
            pkg = store.successful_package(wanted)
            if pkg is None:
                # A pruned point keeps its row (status success) but no longer
                # has a package; say so explicitly rather than 404-in-the-dark.
                row = store.backup_by_id(wanted)
                if row is not None and row.get("status") == "success" \
                        and not row.get("package"):
                    return _error(404, f"备份 #{wanted} 的恢复点包已被淘汰，"
                                       "不再提供下载；请下载其保留后继的包")
                return abort(404, description="no successful package for that id")
        else:
            pkg = store.previous_package()
            if pkg is None:
                return abort(404, description="no successful package yet")
        path = Path(pkg["package"])
        if not path.exists():
            return abort(404, description="package file is missing")
        size = int(pkg["package_bytes"] or path.stat().st_size)

        # Register the download before opening the file.  A prune racing with
        # us either happens before registration (the row lookup above would no
        # longer resolve the old package) or marks this hold as retired while
        # the unlinked inode keeps streaming to completion.  The hold id rides
        # on the WSGI environ so the wrapping middleware releases it when the
        # response iterator closes (server finish or test-client close).
        hold_id = downloads.acquire(path, size)
        request.environ["vdisk.download_hold"] = hold_id
        try:
            response = send_file(
                path,
                mimetype="application/zip",
                as_attachment=True,
                download_name=f"vdisk-incremental-backup-{pkg['id']}.zip",
                max_age=0,
                conditional=True,
            )
        except BaseException:
            downloads.release(hold_id)
            request.environ.pop("vdisk.download_hold", None)
            raise

        # Test/demo hook: throttle the response body so a slow download stays
        # in flight long enough for a concurrent prune to be observed.  Two
        # knobs exist:
        #   * SLOW_DOWNLOAD_MS: per-chunk sleep inside the body generator;
        #   * an environ latch "vdisk.slow_latch" (an Event-like object) that
        #     keeps the registered hold alive until it is set, modelling a
        #     client that takes a long time to finish even when the WSGI
        #     server (e.g. waitress) buffers and closes the app_iter early.
        hold_latch = request.environ.get("vdisk.slow_latch")
        if hold_latch is not None:
            def _hold_until_latched(hold_id=hold_id):
                hold_latch.wait()
                downloads.release(hold_id)

            threading.Thread(
                target=_hold_until_latched, daemon=True, name="slow-download-hold"
            ).start()
            # Suppress the middleware's normal release: this latch owns it.
            request.environ.pop("vdisk.download_hold", None)

        slow_ms = app.config.get("SLOW_DOWNLOAD_MS", 0)
        if slow_ms and response.status_code == 200:
            upstream = response.response

            def _throttled():
                import time as _time
                for chunk in upstream:
                    _time.sleep(slow_ms / 1000.0)
                    yield chunk
                close = getattr(upstream, "close", None)
                if close is not None:
                    close()

            response.response = _throttled()
            response.direct_passthrough = False
        return response

    # -------------------------------------------------------------- errors
    @app.errorhandler(404)
    def not_found(_exc):
        if request.path.startswith("/api/") or request.path == "/download":
            return jsonify({"ok": False, "error": "not found"}), 404
        return render_template("index.html", block_count=BLOCK_COUNT,
                               block_size=BLOCK_SIZE), 404

    return app


def _decode_block_text(text: str) -> bytes:
    """Decode a 4 KiB block from ``zero``, hex, or base64 text."""
    t = text.strip()
    if t == "" or t.lower() in ("zero", "zeros", "null"):
        return b"\x00" * BLOCK_SIZE
    compact = re.sub(r"(?i)0x", "", t)
    compact = re.sub(r"[\s:_-]+", "", compact)
    if len(compact) == BLOCK_SIZE * 2 and all(c in "0123456789abcdefABCDEF" for c in compact):
        return bytes.fromhex(compact)
    if len(compact) == BLOCK_SIZE // 2:
        try:
            raw = base64.b64decode(compact, validate=True)
            if len(raw) == BLOCK_SIZE:
                return raw
        except Exception:
            pass
    raise ValueError("data must be 'zero', 4096 raw bytes, 8192 hex chars, "
                     f"or {BLOCK_SIZE // 2} base64 chars")


def _preview(body: bytes) -> str:
    out = []
    for b in body[:48]:
        if b == 0:
            out.append(".")
        elif 32 <= b < 127:
            out.append(chr(b))
        else:
            out.append("·")
    return "".join(out)


def _disk_summary(store: Store) -> dict[str, Any]:
    s = store.disk_stats()
    return {
        "block_count": s["block_count"],
        "block_size": s["block_size"],
        "dirty": s["dirty"],
        "written": s["written"],
        "revisions": s["revisions"],
    }


def _public_history(h: dict[str, Any]) -> dict[str, Any]:
    out = dict(h)
    has_package = bool(out.pop("package", None))
    # Expose a flag instead of the server-side path so the UI can mark points
    # whose package was reclaimed by pruning.
    out["downloadable"] = has_package
    return out
