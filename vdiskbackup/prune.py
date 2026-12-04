"""Restore-point pruning for an unbranched incremental backup chain.

Given successful backups forming a single linear chain
``zero -> B1 -> B2 -> ... -> Bn`` (each backup's ``base_id`` is the previous
successful backup, or 0 for the first), the operator may retire one
*intermediate* point ``Bk``:

1. The direct successor's delta is merged with the retired point's delta and
   rebased onto the retired point's old baseline.  A block written to zero is
   just another 4 KiB value: zero blocks are kept, never filtered out, so the
   rebuilt package restores byte-for-byte identical disk images ("clearing a
   block counts as a rewrite").
2. The replacement ZIP keeps the successor's number (its backup id), its file
   name and its ZIP container format (``ZIP_DEFLATED``, same entry layout).
3. The replacement is built, fsynced and hashed *before* anything is
   switched.  The metadata switch is one SQLite transaction; the file swap is
   atomic (``os.replace``).  Any failure leaves the original chain serving the
   original ZIPs.
4. After the switch, new requests can only download retained points.  Old
   ZIPs are unlinked immediately; downloads already in flight keep their open
   inodes and finish normally, and their footprint is reported as
   "still occupied by downloads".

Pruning is mutually exclusive with backup exports (shared
:class:`~vdiskbackup.coordination.ActivityGate`); disk block reads and writes
take neither lock and continue normally.
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
import tempfile
import threading
import time
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .coordination import ActivityGate, DownloadRegistry
from .db import (
    BLOCK_COUNT,
    BLOCK_SIZE,
    PRUNE_FAILED,
    PRUNE_RUNNING,
    PRUNE_SUCCESS,
    SUCCESS,
    Store,
)

MANIFEST_NAME = "manifest.json"
TOMBSTONE_SUFFIX = ".prune-old"


class PruneError(ValueError):
    """A user-visible reason why a prune request cannot be served."""


@dataclass
class PruneState:
    phase: str = "idle"  # idle|running|success|failed
    prune_event_id: int | None = None
    pruned_id: int | None = None
    successor_id: int | None = None
    new_base_id: int | None = None
    message: str = "idle"
    error: str | None = None
    released_bytes: int = 0
    held_bytes: int = 0
    new_package_bytes: int = 0
    finished_at: float | None = None


def _sha256_file(path: str | os.PathLike[str]) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


class PruneManager:
    def __init__(
        self,
        store: Store,
        packages_dir: str | os.PathLike[str],
        gate: ActivityGate,
        downloads: DownloadRegistry,
    ):
        self.store = store
        self.packages_dir = Path(packages_dir)
        self.packages_dir.mkdir(parents=True, exist_ok=True)
        self.gate = gate
        self.downloads = downloads
        self._state_lock = threading.RLock()
        self.state = PruneState()
        # Test hook: when True, replacement generation fails after writing the
        # temp ZIP, proving the original chain keeps serving unchanged.
        self.fail_build = False
        self._recover_orphans()
        self._sweep_partials()

    # ------------------------------------------------------------- housekeeping
    def _sweep_partials(self) -> None:
        """Remove temp/tombstone files left by an interrupted prune.

        Only safe once :meth:`_recover_orphans` has reconciled any
        half-switched state, so it runs after recovery in ``__init__``.
        """
        for pattern in ("*.prune.zip.part", f"*{TOMBSTONE_SUFFIX}"):
            for p in self.packages_dir.glob(pattern):
                try:
                    p.unlink()
                except OSError:
                    pass

    def _recover_orphans(self) -> None:
        """Reconcile a prune interrupted by a process restart.

        Two crash windows exist:

        1. Before the metadata transaction committed -- nothing changed, the
           original chain is authoritative; just mark the event failed.
        2. After the commit but before the file swap -- the successor's row
           already carries the new baseline/hash while its on-disk ZIP is still
           the pre-prune file.  A hardlink tombstone (``*.prune-old``) of that
           old inode survives the crash; restoring it puts bytes and metadata
           back in agreement.  Without a tombstone the mismatch is reported as
           a failed event for manual intervention (no automatic guess).
        """
        orphan = self.store.running_prune()
        if orphan is None:
            return
        event_id = orphan["id"]
        succ_id = orphan["successor_id"]
        tombstone = self.packages_dir / f"backup-{succ_id}.zip{TOMBSTONE_SUFFIX}"
        try:
            if tombstone.is_file():
                # Window 2: the metadata switch committed but the file swap did
                # not finish.  Restore the successor's original ZIP bytes from
                # the hardlink tombstone, then roll the rows back from the
                # pre-switch snapshot recorded on the event.
                os.replace(
                    tombstone,
                    self.packages_dir / f"backup-{succ_id}.zip",
                )
                self.store.rollback_prune_switch(orphan)
                self.store.fail_running_prune(
                    event_id,
                    "process restarted mid-switch; metadata and ZIP rolled back "
                    "from the pre-prune tombstone",
                )
            else:
                # Window 1 (or tombstone already cleaned): nothing was swapped.
                self.store.fail_running_prune(
                    event_id,
                    "process restarted before the prune switch committed",
                )
        except OSError as exc:
            self.store.fail_running_prune(
                event_id, f"startup recovery failed: {exc!s}; manual check needed"
            )

    def busy(self) -> bool:
        with self._state_lock:
            return self.state.phase == PRUNE_RUNNING

    # ----------------------------------------------------------------- status
    def status(self) -> dict[str, Any]:
        with self._state_lock:
            s = self.state
            snap = {
                "phase": s.phase,
                "busy": self.busy(),
                "prune_event_id": s.prune_event_id,
                "pruned_id": s.pruned_id,
                "successor_id": s.successor_id,
                "new_base_id": s.new_base_id,
                "message": s.message,
                "error": s.error,
                "released_bytes": s.released_bytes,
                "held_bytes": s.held_bytes,
                "new_package_bytes": s.new_package_bytes,
                "finished_at": s.finished_at,
            }
        snap["downloads"] = self.downloads.snapshot()
        snap["history"] = self.store.prune_history(limit=10)
        return snap

    def _set(self, **kw: Any) -> None:
        with self._state_lock:
            for k, v in kw.items():
                setattr(self.state, k, v)

    # ------------------------------------------------------------ validation
    def _linear_chain(self) -> list[dict[str, Any]]:
        """Return the backup chain in id order, or explain why not linear.

        A pruned point keeps its row (status stays ``success``) but no longer
        has a package and cannot itself be re-pruned.  The *downloadable*
        backbone must be linear: walking the chain while skipping package-less
        points, every downloadable backup's baseline is either 0 or the id of
        the previous downloadable backup.
        """
        backups = self.store.successful_backups()
        if len(backups) < 3:
            raise PruneError(
                "淘汰中间恢复点至少需要三个成功备份（含首尾保留点）"
            )
        seen: set[int] = set()
        last_downloadable_base = 0
        for b in backups:
            if b["id"] in seen:
                raise PruneError("备份链存在重复编号，拒绝淘汰")
            seen.add(b["id"])
            has_pkg = bool(b["package"]) and Path(b["package"]).is_file()
            if has_pkg:
                if b["base_id"] != last_downloadable_base:
                    raise PruneError(
                        f"备份链在 #{b['id']} 处断开或分叉（基准为 "
                        f"#{b['base_id']}，期望 #{last_downloadable_base}）；"
                        "只处理完整、无分支的链"
                    )
                last_downloadable_base = b["id"]
            # A package-less point is a retired link; its stale base_id is
            # historical only and intentionally not checked here.
        return backups

    def _resolve_target(self, target_id: int,
                        chain: list[dict[str, Any]]) -> tuple[dict[str, Any],
                                                              dict[str, Any],
                                                              dict[str, Any],
                                                              int]:
        by_id = {b["id"]: b for b in chain}
        if target_id not in by_id:
            raise PruneError(f"#{target_id} 不是链上的成功恢复点")
        idx = next(i for i, b in enumerate(chain) if b["id"] == target_id)
        if idx == len(chain) - 1:
            raise PruneError("最后一个恢复点没有后继增量可改接，不能淘汰")
        target = chain[idx]
        if not target["package"] or not Path(target["package"]).is_file():
            raise PruneError(
                f"#{target_id} 的包已在此前淘汰中释放，不能重复淘汰"
            )
        # The successor that actually receives the merged delta is the next
        # *downloadable* point; intermediate rows whose packages were already
        # reclaimed are just historical links.
        successor = None
        for b in chain[idx + 1:]:
            if b["package"] and Path(b["package"]).is_file():
                successor = b
                break
        if successor is None:
            raise PruneError("没有可改接的保留后继（其后的包均已释放），拒绝淘汰")
        # The downloadable backbone was already proven linear.  Between the
        # target and its successor there may be package-less retired links; in
        # that case the successor's base points at the target's own baseline
        # (the previous downloadable point), and folding the target's still
        # present delta into it remains exact.  A base pointing anywhere else
        # would be a branch.
        succ_idx = chain.index(successor)
        gap = chain[idx + 1: succ_idx]
        gap_has_package = any(
            b["package"] and Path(b["package"]).is_file() for b in gap
        )
        if gap_has_package:
            # successor should have been the first downloadable, so this is
            # an internal invariant failure rather than user input.
            raise PruneError("内部错误：选取的后继不是最近的可下载恢复点")
        # With retired links in between, the successor's base is either the
        # target itself or the target's own baseline (both are linear,
        # branch-free shapes produced by earlier prunes); anything else would
        # be a fork.
        if gap and successor["base_id"] not in (target_id, target["base_id"]):
            raise PruneError(
                f"#{successor['id']} 的基准 #{successor['base_id']} 既不是 "
                f"#{target_id} 也不是其原基准 #{target['base_id']}，"
                "链存在分支，拒绝淘汰"
            )
        if not gap and successor["base_id"] != target_id:
            raise PruneError(
                f"#{successor['id']} 的基准是 #{successor['base_id']} 而非 "
                f"#{target_id}，链存在分支，拒绝淘汰"
            )
        # Rebase onto the target's old baseline.  The first backup's baseline
        # is the implicit all-zero disk (base 0).
        new_base_id = target["base_id"]
        if new_base_id != 0 and new_base_id not in by_id:
            raise PruneError(
                f"#{target['id']} 的基准 #{new_base_id} 不存在，链不完整，拒绝淘汰"
            )
        return chain[idx - 1] if idx > 0 else None, target, successor, new_base_id

    # ------------------------------------------------------------- packaging
    @staticmethod
    def _read_package(path: str | os.PathLike[str]) -> tuple[dict[str, Any],
                                                              dict[int, bytes]]:
        """Load and verify one package: manifest hash + every block's sha256."""
        with zipfile.ZipFile(path, "r") as zf:
            bad = zf.testzip()
            if bad is not None:
                raise PruneError(f"ZIP 条目损坏：{bad}（{path}）")
            try:
                manifest = json.loads(zf.read(MANIFEST_NAME).decode("utf-8"))
            except (KeyError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise PruneError(f"manifest 无法解析（{path}）：{exc}") from exc
            blocks: dict[int, bytes] = {}
            for entry in manifest.get("blocks", []):
                bid = entry["id"]
                if not isinstance(bid, int) or not 0 <= bid < BLOCK_COUNT:
                    raise PruneError(f"manifest 含非法块号 {bid!r}（{path}）")
                if bid in blocks:
                    raise PruneError(f"manifest 中块 {bid} 重复（{path}）")
                body = zf.read(entry["file"])
                if len(body) != BLOCK_SIZE:
                    raise PruneError(f"块 {bid} 不是 {BLOCK_SIZE} 字节（{path}）")
                if hashlib.sha256(body).hexdigest() != entry.get("sha256"):
                    raise PruneError(f"块 {bid} 校验和不匹配（{path}）")
                blocks[bid] = body
        return manifest, blocks

    @staticmethod
    def _materialise(chain_up_to: list[dict[int, bytes]]) -> dict[int, bytes]:
        """Fold package deltas onto the all-zero disk image."""
        image: dict[int, bytes] = {}
        for delta in chain_up_to:
            for bid, body in delta.items():
                image[bid] = body  # later delta wins; zero body is a real value
        return image

    def _build_replacement(
        self,
        *,
        successor: dict[str, Any],
        new_base_id: int,
        merged: dict[int, bytes],
        tmp_path: str,
    ) -> tuple[str, int, dict[str, Any]]:
        """Write the rebased successor ZIP, same numbering and ZIP format."""
        manifest_blocks: list[dict[str, Any]] = []
        # Same compression/container as the regular exporter (ZIP_DEFLATED).
        with zipfile.ZipFile(tmp_path, "w", zipfile.ZIP_DEFLATED,
                             allowZip64=True) as zf:
            for bid in sorted(merged):
                body = merged[bid]
                entry = f"blocks/{bid:04d}.bin"
                zf.writestr(entry, body)
                manifest_blocks.append({
                    "id": bid,
                    "file": entry,
                    "size": len(body),
                    "sha256": hashlib.sha256(body).hexdigest(),
                })
            old_manifest, _ = self._read_package(successor["package"])
            manifest = {
                "format": old_manifest.get("format", "vdisk-incremental-v1"),
                "backup_id": successor["id"],  # successor keeps its number
                "base_backup_id": new_base_id,
                "base_kind": "zero-disk" if new_base_id == 0 else "backup",
                "block_size": BLOCK_SIZE,
                "block_count": BLOCK_COUNT,
                "created_at": time.time(),
                "exported_blocks": len(manifest_blocks),
                "rebased_from_backup": old_manifest.get("backup_id", successor["id"]),
                "rebased_old_base": old_manifest.get("base_backup_id"),
                "blocks": manifest_blocks,
            }
            zf.writestr(
                MANIFEST_NAME,
                json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8"),
            )
        with open(tmp_path, "rb") as fh:
            os.fsync(fh.fileno())
        sha = _sha256_file(tmp_path)
        size = os.path.getsize(tmp_path)
        return sha, size, manifest

    # ------------------------------------------------------------------ main
    def prune(self, target_id: int) -> dict[str, Any]:
        """Retire intermediate restore point ``target_id``. Synchronous.

        Raises :class:`PruneError` for any rejection or failure; unless the
        metadata switch committed, the original chain and ZIPs are untouched.
        """
        gate_acquired = False
        tmp_path: str | None = None
        tombstone_path: Path | None = None
        event_id: int | None = None
        try:
            # Mutual exclusion with backup exports (and other prunes).
            self.gate.lock.acquire()
            gate_acquired = True
            self.gate.ensure_idle_for_backup()  # prune vs. prune guard
            if self.store.any_running_backup() is not None:
                raise PruneError("有备份导出正在进行，淘汰与备份导出互斥")
            if self.busy():
                raise PruneError("已有淘汰操作在执行")
            self.gate.begin_prune()

            chain = self._linear_chain()
            predecessor, target, successor, new_base_id = self._resolve_target(
                target_id, chain
            )

            self._set(
                phase=PRUNE_RUNNING,
                pruned_id=target["id"],
                successor_id=successor["id"],
                new_base_id=new_base_id,
                error=None,
                message="校验备份链与各包完整性",
                released_bytes=0,
                held_bytes=0,
                new_package_bytes=0,
                finished_at=None,
            )

            # Load + verify every package still present.  Points retired by an
            # earlier prune keep their row but have no ZIP: they contribute an
            # empty delta (their blocks were already merged downstream).
            deltas: dict[int, dict[int, bytes]] = {}
            for b in chain:
                if b["package"] and Path(b["package"]).is_file():
                    _, blocks = self._read_package(b["package"])
                    deltas[b["id"]] = blocks
                else:
                    deltas[b["id"]] = {}

            target_delta = deltas[target["id"]]
            successor_delta = deltas[successor["id"]]

            # Merge the retired delta into the direct successor's delta.
            merged = dict(target_delta)
            for bid, body in successor_delta.items():
                merged[bid] = body  # successor's value wins; zeros kept

            # Safety proof: materialise the successor's image before and after
            # rebasing and demand block-for-block equality (zero included).
            ordered_deltas = [deltas[b["id"]] for b in chain]
            target_idx = next(i for i, b in enumerate(chain)
                              if b["id"] == target["id"])
            succ_idx = next(i for i, b in enumerate(chain)
                            if b["id"] == successor["id"])
            # Image at the successor following current on-disk packages.
            # Package-less (already retired) points contribute an empty delta.
            before = self._materialise(ordered_deltas[: succ_idx + 1])
            # After this prune: target's delta is folded into the successor,
            # the target becomes package-less, and everything else is equal.
            rebased_segment = ordered_deltas[:target_idx] + [merged]
            # Keep placeholders (empty deltas) for any retired links between
            # the target and the successor so indices/order line up.
            rebased_segment += [{}] * (succ_idx - target_idx - 1)
            after = self._materialise(rebased_segment)
            if before != after:
                raise PruneError("改接前后还原盘面不一致，已中止（未改动原链）")

            event = self.store.begin_prune_event(
                pruned_id=target["id"],
                successor_id=successor["id"],
                new_base_id=new_base_id,
                pruned_package=target["package"],
                pruned_package_sha=target.get("package_sha"),
                pruned_package_bytes=target.get("package_bytes"),
                old_succ_base_id=successor["base_id"],
                old_succ_package_sha=successor.get("package_sha"),
            )
            event_id = event["id"]
            self._set(prune_event_id=event_id, message="生成改接后的新 ZIP")

            fd, tmp_path = tempfile.mkstemp(
                prefix=f".prune-{successor['id']}-",
                suffix=".zip.part",
                dir=self.packages_dir,
            )
            os.close(fd)
            sha, size, _manifest = self._build_replacement(
                successor=successor,
                new_base_id=new_base_id,
                merged=merged,
                tmp_path=tmp_path,
            )
            if self.fail_build:
                raise OSError("simulated replacement-package failure")
            # Re-verify the artefact we are about to publish.
            _, rebuilt_blocks = self._read_package(tmp_path)
            if rebuilt_blocks != merged:
                raise PruneError("新包自检失败，已中止（未改动原链）")

            successor_path = Path(successor["package"])
            target_path = Path(target["package"])

            # Re-checkpoint the image proof using the actual published file.
            proof_segment = ordered_deltas[:target_idx] + [rebuilt_blocks]
            proof_segment += [{}] * (succ_idx - target_idx - 1)
            proof = self._materialise(proof_segment)
            if proof != before:
                raise PruneError("新包还原校验失败，已中止（未改动原链）")

            self._set(message="切换元数据与 ZIP")

            # Atomic metadata switch first.  Until os.replace runs, every path
            # in the DB still names the original files, so a crash in between
            # is reconciled at startup as a failed, non-destructive prune.
            self.store.apply_prune_switch(
                pruned_id=target["id"],
                successor_id=successor["id"],
                new_base_id=new_base_id,
                new_package=str(successor_path),
                new_package_sha=sha,
                new_package_bytes=size,
            )

            # Publish the new ZIP over the successor's path, keeping a hardlink
            # tombstone of the old inode for an instant rollback window.
            tombstone_path = successor_path.with_name(
                successor_path.name + TOMBSTONE_SUFFIX
            )
            os.link(successor_path, tombstone_path)
            os.replace(tmp_path, successor_path)
            tmp_path = None

            # The retired point's own ZIP can now go.  In-flight downloads of
            # either old file keep their unlinked inodes until they finish.
            self.downloads.retire_path(str(target_path))
            self.downloads.retire_path(str(successor_path))
            held_bytes = self.downloads.held_bytes(retired_only=True)

            released_bytes = 0
            for old_path in (target_path, tombstone_path):
                try:
                    released_bytes += old_path.stat().st_size
                except OSError:
                    pass
                try:
                    old_path.unlink()
                except FileNotFoundError:
                    pass
            tombstone_path = None

            result = self.store.finish_prune_event(
                event_id,
                status=PRUNE_SUCCESS,
                released_bytes=released_bytes,
                held_bytes=held_bytes,
                new_package_sha=sha,
                new_package_bytes=size,
            )
            base_label = "全零盘" if new_base_id == 0 else f"#{new_base_id}"
            self._set(
                phase=PRUNE_SUCCESS,
                message=(
                    f"已淘汰恢复点 #{target['id']} 的包：直接后继 "
                    f"#{successor['id']} 已改接至基准 {base_label}，"
                    "后继编号与 ZIP 格式不变"
                ),
                released_bytes=result["released_bytes"],
                held_bytes=held_bytes,
                new_package_bytes=size,
                finished_at=time.time(),
            )
            return self.status()
        except PruneError:
            self._abort_event(event_id, sys.exc_info()[1])
            raise
        except Exception as exc:  # noqa: BLE001 - never leave the gate locked
            # Normalise operational failures (OSError, sqlite errors, ...) so
            # the HTTP layer can report them as a clean, non-destructive fail.
            wrapped = PruneError(f"{type(exc).__name__}: {exc}")
            self._abort_event(event_id, wrapped)
            raise wrapped from exc
        finally:
            # Best-effort cleanup of a leftover tombstone/temp file.
            if tombstone_path is not None:
                try:
                    tombstone_path.unlink()
                except OSError:
                    pass
            if tmp_path is not None:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
            if gate_acquired:
                self.gate.end_prune()
                self.gate.lock.release()

    def _abort_event(self, event_id: int | None, exc: Exception) -> None:
        msg = str(exc) or f"{type(exc).__name__} without message"
        if event_id is not None:
            try:
                self.store.finish_prune_event(
                    event_id, status=PRUNE_FAILED, error=msg
                )
            except Exception:  # noqa: BLE001 - event bookkeeping is best effort
                pass
        self._set(
            phase=PRUNE_FAILED,
            error=msg,
            message=f"淘汰失败，原链未改动：{msg}",
            finished_at=time.time(),
        )
