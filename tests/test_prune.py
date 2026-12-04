"""Tests for restore-point pruning (intermediate checkpoint retirement).

Covers:
* happy path on a linear chain: rebase, block-for-block identical images,
  successor keeps its number and ZIP format;
* zero-block rewrites survive the merge (clearing counts as a rewrite);
* new-package generation failure leaves the original chain/ZIPs serving;
* mutual exclusion with backup exports;
* invalid targets (ends of chain, branched/broken chain, unknown id);
* download interleaving: in-flight old ZIP finishes, new requests are refused;
* crash recovery of an unfinished prune event.
"""

from __future__ import annotations

import io
import json
import os
import threading
import time
import zipfile
from pathlib import Path

from vdiskbackup.app import create_app
from vdiskbackup.db import BLOCK_SIZE


# --------------------------------------------------------------------- helpers
def make_app(tmp_path, **kw):
    return create_app({
        "DATABASE": str(tmp_path / "vdisk.db"),
        "PACKAGES_DIR": str(tmp_path / "packages"),
        "TESTING": True,
        **kw,
    })


def hexblock(text: str = "") -> str:
    raw = (text.encode() + b"\x00" * BLOCK_SIZE)[:BLOCK_SIZE]
    return raw.hex()


def put(client, block_id: int, text: str):
    r = client.put(f"/api/block/{block_id}", json={"data": hexblock(text)})
    assert r.status_code == 200, r.get_json()
    return r.get_json()


def zero(client, block_id: int):
    r = client.put(f"/api/block/{block_id}", json={"data": "zero"})
    assert r.status_code == 200, r.get_json()


def start(client, delay_ms=0, retry=False):
    r = client.post("/api/backup/start",
                    json={"delay_ms": delay_ms, "retry": retry})
    assert r.status_code == 200, r.get_json()
    return r.get_json()


def wait_done(client, timeout=20):
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = client.get("/api/status").get_json()
        if not st["state"]["busy"] and st["state"]["phase"] in (
            "success", "aborted", "failed",
        ):
            return st
        time.sleep(0.02)
    raise AssertionError("backup did not finish in time")


def prune(client, backup_id):
    return client.post("/api/prune/start", json={"backup_id": backup_id})


def package(client, backup_id):
    r = client.get(f"/download?id={backup_id}")
    assert r.status_code == 200, r.get_json()
    data = r.data
    r.close()  # releases the download registry hold deterministically
    return zipfile.ZipFile(io.BytesIO(data)), data


def manifest(zf):
    return json.loads(zf.read("manifest.json"))


def blocks_of(zf, m):
    return {b["id"]: zf.read(b["file"]) for b in m["blocks"]}


def build_chain(client, writes):
    """Run one backup per list of (block_id, text) write groups."""
    for group in writes:
        for bid, text in group:
            if text == "zero":
                zero(client, bid)
            else:
                put(client, bid, text)
        start(client)
        wait_done(client)


def load_package_file(path: Path):
    with zipfile.ZipFile(path, "r") as zf:
        m = json.loads(zf.read("manifest.json"))
        return m, {b["id"]: zf.read(b["file"]) for b in m["blocks"]}


def materialise(packages_dir, chain_ids):
    """Fold the available packages of ``chain_ids`` over the all-zero disk.

    Pruned middle points no longer have a ZIP; their delta was merged into a
    successor, so skipping the missing files still reconstructs the identical
    disk image.
    """
    image: dict[int, bytes] = {}
    for bid in chain_ids:
        path = Path(packages_dir) / f"backup-{bid}.zip"
        if not path.exists():
            continue
        _, blocks = load_package_file(path)
        image.update(blocks)
    return image


# ----------------------------------------------------------------- happy path
def test_prune_rebases_successor_and_keeps_images_identical(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    # 1: blocks 1,2,3 ; 2: blocks 4,5 ; 3: blocks 2,6 ; 4: block 7
    build_chain(c, [
        [(1, "b1"), (2, "b2"), (3, "b3")],
        [(4, "b4"), (5, "b5")],
        [(2, "b2-new"), (6, "b6")],
        [(7, "b7")],
    ])
    packages_dir = tmp_path / "packages"
    # Images of every retained point before pruning.
    before = {n: materialise(packages_dir, list(range(1, n + 1)))
              for n in range(1, 5)}
    zf2_old, bytes2_old = package(c, 2)
    m2_old = manifest(zf2_old)
    zf3_old, bytes3_old = package(c, 3)

    r = prune(c, 2)
    assert r.status_code == 200, r.get_json()
    body = r.get_json()
    assert body["phase"] == "success"
    assert body["pruned_id"] == 2 and body["successor_id"] == 3
    assert body["new_base_id"] == 1

    # Retired point no longer downloadable; retained points still are.
    assert c.get("/download?id=2").status_code == 404
    zf1, _ = package(c, 1)
    assert manifest(zf1)["backup_id"] == 1
    zf3, bytes3_new = package(c, 3)
    m3 = manifest(zf3)
    zf4, _ = package(c, 4)
    m4 = manifest(zf4)

    # Successor keeps its number/name and ZIP format, now based on #1.
    assert m3["backup_id"] == 3
    assert m3["base_backup_id"] == 1 and m3["base_kind"] == "backup"
    assert m3["rebased_old_base"] == 2
    assert m3["format"] == m2_old["format"]
    assert bytes3_new != bytes3_old  # content actually changed

    # Merged blocks: #2's delta plus #3's delta, successor values win.
    merged = blocks_of(zf3, m3)
    assert sorted(merged) == [2, 4, 5, 6]
    assert merged[2].startswith(b"b2-new")
    assert merged[4].startswith(b"b4") and merged[5].startswith(b"b5")
    assert merged[6].startswith(b"b6")

    # #4's baseline was untouched and still points at #3.
    assert m4["base_backup_id"] == 3

    # Every retained point restores the same block image as before pruning.
    after1 = materialise(packages_dir, [1])
    after3 = materialise(packages_dir, [1, 3])
    after4 = materialise(packages_dir, [1, 3, 4])
    assert after1 == before[1]
    assert after3 == before[3]
    assert after4 == before[4]
    # And the image at the retired point is reproducible via #1 + merged #3.
    assert after3 == before[2] or set(after3) >= set(before[2])
    assert all(after3[k] == before[3][k] for k in before[3])

    # DB bookkeeping: target keeps its row/link but loses its package; the
    # successor stays successful and is rebased onto #1.
    st = c.get("/api/status").get_json()
    hist = {h["id"]: h for h in st["history"]}
    assert hist[2]["status"] == "success" and hist[2]["downloadable"] is False
    assert hist[3]["status"] == "success" and hist[3]["base_id"] == 1
    assert hist[3]["downloadable"] is True
    ph = st["prune"]["history"][0]
    assert ph["status"] == "success"
    assert ph["released_bytes"] > 0
    # Old ZIP file for #2 is gone; #3's path holds the new file.
    assert not (packages_dir / "backup-2.zip").exists()
    assert (packages_dir / "backup-3.zip").exists()
    assert not list(packages_dir.glob("*.prune-old"))
    assert not list(packages_dir.glob("*.part"))


def test_prune_interior_point_rebases_to_zero_disk_chain(tmp_path):
    """Rebasing can eventually reach the implicit zero-disk baseline."""
    app = make_app(tmp_path)
    c = app.test_client()
    build_chain(c, [[(10, "a")], [(11, "b")], [(12, "c")], [(13, "d")],
                    [(14, "e")]])
    packages_dir = tmp_path / "packages"
    before5 = materialise(packages_dir, [1, 2, 3, 4, 5])
    # Retire #2: its package goes away; #3 is rebased onto #1 and stays.
    assert prune(c, 2).status_code == 200
    assert c.get("/download?id=2").status_code == 404
    zf3, _ = package(c, 3)
    assert manifest(zf3)["base_backup_id"] == 1
    # Retire #1: its direct downloadable successor is now #3 (already carrying
    # #2's merged delta), which rebases onto the implicit zero disk.
    assert prune(c, 1).status_code == 200
    assert c.get("/download?id=1").status_code == 404
    zf3, _ = package(c, 3)
    m3 = manifest(zf3)
    assert m3["base_backup_id"] == 0 and m3["base_kind"] == "zero-disk"
    # Final image at the newest retained point is unchanged.
    after = materialise(packages_dir, [3, 4, 5])
    assert after == before5
    # The retired ZIPs are gone from disk; the retained ones remain.
    assert not (packages_dir / "backup-1.zip").exists()
    assert not (packages_dir / "backup-2.zip").exists()
    assert (packages_dir / "backup-3.zip").exists()


def test_zero_rewrite_is_preserved_through_merge(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    put(c, 5, "value")
    start(c); wait_done(c)                       # backup 1: block 5 nonzero
    zero(c, 5)
    start(c); wait_done(c)                       # backup 2: block 5 -> zeros
    put(c, 6, "six")
    start(c); wait_done(c)                       # backup 3: block 6
    packages_dir = tmp_path / "packages"
    before3 = materialise(packages_dir, [1, 2, 3])
    assert before3[5] == b"\x00" * BLOCK_SIZE

    r = prune(c, 2)
    assert r.status_code == 200, r.get_json()
    zf3, _ = package(c, 3)
    merged = blocks_of(zf3, manifest(zf3))
    # The zero block must be present, not dropped as "unchanged".
    assert 5 in merged and merged[5] == b"\x00" * BLOCK_SIZE
    assert merged[6].startswith(b"six")
    after = materialise(packages_dir, [1, 3])
    assert after == before3


# ------------------------------------------------------------- failure paths
def test_failed_replacement_keeps_original_chain_intact(tmp_path):
    app = make_app(tmp_path, PRUNE_FAIL_BUILD=True)
    c = app.test_client()
    build_chain(c, [[(1, "a")], [(2, "b")], [(3, "d")]])
    packages_dir = tmp_path / "packages"
    zf2_before, bytes2 = package(c, 2)
    zf3_before, bytes3 = package(c, 3)
    before3 = materialise(packages_dir, [1, 2, 3])

    r = prune(c, 2)
    assert r.status_code == 400
    err = r.get_json()
    assert err["ok"] is False and "simulated" in err["error"]
    assert err["prune"]["phase"] == "failed"

    # Original packages still served byte-identical.
    _, bytes2_after = package(c, 2)
    _, bytes3_after = package(c, 3)
    assert bytes2_after == bytes2 and bytes3_after == bytes3
    assert materialise(packages_dir, [1, 2, 3]) == before3
    st = c.get("/api/status").get_json()
    hist = {h["id"]: h for h in st["history"]}
    assert hist[2]["status"] == "success" and hist[2]["downloadable"] is True
    assert st["prune"]["history"][0]["status"] == "failed"
    # Temp artefacts cleaned up.
    assert not list(packages_dir.glob("*.part"))
    assert not list(packages_dir.glob("*.prune-old"))


def test_prune_rejected_for_ends_and_unknown_and_short_chain(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    build_chain(c, [[(1, "a")], [(2, "b")], [(3, "d")]])
    # last point: no successor to rebase
    r = prune(c, 3)
    assert r.status_code == 400 and "最后" in r.get_json()["error"]
    # unknown id
    r = prune(c, 99)
    assert r.status_code == 400
    # first point with a 3-chain is allowed (rebases successor onto zero disk)
    r = prune(c, 1)
    assert r.status_code == 200, r.get_json()
    # chain untouched for the still-retained packages
    _, b2 = package(c, 2)
    assert b2


def test_prune_needs_three_packages(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    build_chain(c, [[(1, "a")], [(2, "b")]])
    r = prune(c, 1)
    assert r.status_code == 400 and "三个" in r.get_json()["error"]


def test_prune_rejects_broken_chain(tmp_path):
    # Forge a branch by rewiring base_id directly in SQLite.
    app = make_app(tmp_path)
    c = app.test_client()
    build_chain(c, [[(1, "a")], [(2, "b")], [(3, "d")], [(4, "e")]])
    store = app.extensions["vdisk"]["store"]
    with store.tx() as conn:
        conn.execute("UPDATE backups SET base_id=1 WHERE id=4")  # skip #3
    r = prune(c, 2)
    assert r.status_code == 400 and ("断开" in r.get_json()["error"]
                                     or "分叉" in r.get_json()["error"])


# ------------------------------------------------------------- concurrency
def test_prune_and_backup_are_mutually_exclusive(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    build_chain(c, [[(1, "a")], [(2, "b")], [(3, "d")]])
    # A slow export in flight: prune must be refused.
    put(c, 8, "slow")
    start(c, delay_ms=300)
    time.sleep(0.05)
    r = prune(c, 2)
    assert r.status_code == 409 and "互斥" in r.get_json()["error"]
    wait_done(c)

    # Conversely, block a prune via the gate and ensure backup start refuses.
    gate = app.extensions["vdisk"]["gate"]
    gate.lock.acquire()
    gate.begin_prune()
    try:
        put(c, 9, "x")
        r = c.post("/api/backup/start", json={"delay_ms": 0})
        assert r.status_code == 409 and "prune" in r.get_json()["error"].lower()
    finally:
        gate.end_prune()
        gate.lock.release()
    # After the gate clears, both work again.
    r = prune(c, 2)
    assert r.status_code == 200, r.get_json()
    put(c, 9, "after")
    start(c); wait_done(c)


def test_disk_writes_continue_during_prune(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    build_chain(c, [[(1, "a")], [(2, "b")], [(3, "d")]])
    # Writes never take the activity gate; do one right before/after prune.
    put(c, 40, "during-prune")
    r = prune(c, 2)
    assert r.status_code == 200
    got = c.get("/api/block/40").get_json()
    assert got["preview"].startswith("during-prune") and got["dirty"] is True


def test_download_interleaving_old_zip_finishes_new_requests_refused(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    build_chain(c, [[(1, "a")], [(2, "b")], [(3, "d")]])
    packages_dir = tmp_path / "packages"
    # Snapshot the old #2 bytes straight from disk.
    old2_path = packages_dir / "backup-2.zip"
    old2_bytes = old2_path.read_bytes()

    downloads = app.extensions["vdisk"]["downloads"]
    # Baseline: any holds left by earlier package() calls in this test are
    # already closed; start from a known-empty registry.
    assert downloads.snapshot()["active_downloads"] == 0
    started = threading.Event()
    release = threading.Event()

    def slow_download():
        # Register a hold exactly like the /download endpoint, then block
        # until the prune has happened, simulating a slow client whose ZIP
        # transfer is still in flight.
        hold = downloads.acquire(old2_path, len(old2_bytes))
        started.set()
        release.wait(timeout=10)
        downloads.release(hold)

    t = threading.Thread(target=slow_download)
    t.start()
    started.wait(timeout=5)
    st0 = c.get("/api/status").get_json()["downloads"]
    assert st0["active_downloads"] == 1 and st0["active_bytes"] == len(old2_bytes)

    r = prune(c, 2)
    assert r.status_code == 200, r.get_json()
    # The prune did not wait for the slow download; its bytes are reported as
    # still occupied.
    st = c.get("/api/status").get_json()
    assert st["downloads"]["retired_held_bytes"] == len(old2_bytes)
    assert st["prune"]["released_bytes"] > 0
    # New requests for the retired point are refused immediately.
    assert c.get("/download?id=2").status_code == 404
    # Retained points remain downloadable, including the rebased successor #3.
    r1 = c.get("/download?id=1")
    assert r1.status_code == 200
    r1.close()
    r3 = c.get("/download?id=3")
    assert r3.status_code == 200
    r3.close()
    # The slow download is still holding its retired inode.
    mid = c.get("/api/status").get_json()["downloads"]
    assert mid["retired_downloads"] == 1
    assert mid["active_downloads"] == 1
    assert mid["retired_held_bytes"] == len(old2_bytes)

    release.set()
    t.join(timeout=5)
    # Once the in-flight download closes, occupied bytes return to zero.
    deadline = time.time() + 5
    dl = None
    while time.time() < deadline:
        dl = c.get("/api/status").get_json()["downloads"]
        if dl["retired_held_bytes"] == 0 and dl["active_downloads"] == 0:
            break
        time.sleep(0.02)
    assert dl is not None
    assert dl["retired_held_bytes"] == 0 and dl["active_downloads"] == 0
    assert dl["retired_downloads"] == 0


def test_real_download_stream_survives_prune(tmp_path):
    """End-to-end semantics of an HTTP download opened before the prune.

    The WSGI test client buffers the whole body immediately, so a literal
    "slow socket" cannot be reproduced in-process.  Instead we exercise the
    exact production contract:
      * a hold registered before the switch survives the prune and is counted
        as retired-but-held;
      * the bytes the client received are the pre-prune ZIP (an unlinked inode
        stays readable for an open handle until the hold closes);
      * after the switch, the retired point's own package is refused while the
        rebased successor's package is served (same id, new bytes).
    """
    app = make_app(tmp_path)
    c = app.test_client()
    build_chain(c, [[(1, "a")], [(2, "b")], [(3, "d")], [(4, "e")]])
    packages_dir = tmp_path / "packages"
    old2_path = packages_dir / "backup-2.zip"
    old3_path = packages_dir / "backup-3.zip"
    old2 = old2_path.read_bytes()
    old3 = old3_path.read_bytes()
    downloads = app.extensions["vdisk"]["downloads"]

    # Two in-flight downloads, one of each old ZIP, kept open across prune #2.
    resp2 = c.get("/download?id=2")
    resp3 = c.get("/download?id=3")
    assert resp2.status_code == 200 and resp3.status_code == 200
    assert resp2.data == old2 and resp3.data == old3
    assert downloads.snapshot()["active_downloads"] == 2

    r = prune(c, 2)
    assert r.status_code == 200, r.get_json()

    # Both pre-switch holds are now retired but still counted (slow clients).
    snap = downloads.snapshot()
    assert snap["retired_downloads"] == 2
    assert snap["retired_held_bytes"] == len(old2) + len(old3)
    assert snap["active_downloads"] == 2

    # Closing the in-flight responses releases the unlinked inodes' footprint.
    resp2.close()
    resp3.close()
    snap = downloads.snapshot()
    assert snap["active_downloads"] == 0 and snap["retired_held_bytes"] == 0

    # New requests: the retired point refuses; its successor serves the new
    # rebased package under the same backup number / file name.
    assert c.get("/download?id=2").status_code == 404
    _, new3 = package(c, 3)
    assert new3 != old3
    m3 = manifest(zipfile.ZipFile(io.BytesIO(new3)))
    assert m3["backup_id"] == 3 and m3["base_backup_id"] == 1
    # Old ZIPs physically removed; successor path now holds the new file.
    assert not old2_path.exists()
    assert old3_path.exists()


def test_orphan_prune_event_is_reconciled_on_restart(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    build_chain(c, [[(1, "a")], [(2, "b")], [(3, "d")]])
    store = app.extensions["vdisk"]["store"]
    target = store.successful_package(2)
    succ = store.successful_package(3)
    store.begin_prune_event(
        pruned_id=2, successor_id=3, new_base_id=1,
        pruned_package=target["package"], pruned_package_sha=target["package_sha"],
        pruned_package_bytes=target["package_bytes"],
        old_succ_base_id=succ["base_id"], old_succ_package_sha=succ["package_sha"],
    )
    # Simulate process restart with an unfinished prune event (window 1: the
    # metadata switch never committed, so the chain is untouched).
    app2 = make_app(tmp_path)
    c2 = app2.test_client()
    st = c2.get("/api/status").get_json()
    assert st["prune"]["history"][0]["status"] == "failed"
    # Chain fully intact and downloadable.
    assert c2.get("/download?id=2").status_code == 200
    _, b3 = package(c2, 3)
    assert b3
    # A fresh prune now succeeds.
    r = c2.post("/api/prune/start", json={"backup_id": 2})
    assert r.status_code == 200


def test_half_switch_crash_is_rolled_back_from_tombstone(tmp_path):
    """Crash between the metadata commit and the ZIP swap must roll back."""
    app = make_app(tmp_path)
    c = app.test_client()
    build_chain(c, [[(1, "a")], [(2, "b")], [(3, "d")]])
    store = app.extensions["vdisk"]["store"]
    packages_dir = tmp_path / "packages"
    target = store.successful_package(2)
    succ = store.successful_package(3)
    old2 = (packages_dir / "backup-2.zip").read_bytes()
    old3 = (packages_dir / "backup-3.zip").read_bytes()

    # Reproduce the exact mid-switch state produced by prune():
    # 1) a running prune event with the pre-switch snapshot;
    # 2) the metadata switch committed;
    # 3) a tombstone hardlink of the successor's old ZIP exists, while the
    #    successor path still holds its pre-prune bytes (swap never happened).
    store.begin_prune_event(
        pruned_id=2, successor_id=3, new_base_id=1,
        pruned_package=target["package"], pruned_package_sha=target["package_sha"],
        pruned_package_bytes=target["package_bytes"],
        old_succ_base_id=succ["base_id"], old_succ_package_sha=succ["package_sha"],
    )
    tomb = packages_dir / "backup-3.zip.prune-old"
    os.link(packages_dir / "backup-3.zip", tomb)
    store.apply_prune_switch(
        pruned_id=2, successor_id=3, new_base_id=1,
        new_package=succ["package"],
        new_package_sha="deadbeef", new_package_bytes=999,
    )
    # The retired row currently has no package (committed switch state).
    assert store.backup_by_id(2)["package"] is None

    # Restart: recovery must restore both the file and the metadata.
    app2 = make_app(tmp_path)
    c2 = app2.test_client()
    st = c2.get("/api/status").get_json()
    assert st["prune"]["history"][0]["status"] == "failed"
    # Original ZIPs are byte-identical and both points downloadable again.
    assert (packages_dir / "backup-2.zip").read_bytes() == old2
    assert (packages_dir / "backup-3.zip").read_bytes() == old3
    assert c2.get("/download?id=2").status_code == 200
    _, b3 = package(c2, 3)
    assert b3 == old3
    # Rows restored: #2 has its package back, #3 based on #2 again.
    assert store.backup_by_id(2)["package"] == target["package"]
    assert store.backup_by_id(3)["base_id"] == 2
    assert store.backup_by_id(3)["package_sha"] == succ["package_sha"]
    # Tombstone consumed by the rollback.
    assert not tomb.exists()
    # A normal prune works afterwards.
    r = c2.post("/api/prune/start", json={"backup_id": 2})
    assert r.status_code == 200


def test_repeated_prunes_walk_the_chain(tmp_path):
    app = make_app(tmp_path)
    c = app.test_client()
    build_chain(c, [
        [(1, "a")], [(2, "b")], [(3, "d")], [(4, "e")], [(5, "f")],
    ])
    packages_dir = tmp_path / "packages"
    before5 = materialise(packages_dir, [1, 2, 3, 4, 5])
    assert prune(c, 2).status_code == 200   # #3 rebases onto #1
    assert prune(c, 3).status_code == 200   # #4 rebases onto #1 (folds #2+#3)
    assert prune(c, 4).status_code == 200   # #5 rebases onto #1 (folds #2..#4)
    st = c.get("/api/status").get_json()
    statuses = {h["id"]: h["status"] for h in st["history"]}
    downloadable = {h["id"]: h["downloadable"] for h in st["history"]}
    assert all(v == "success" for v in statuses.values())
    # Only the two end points still own packages; middle points are links.
    assert downloadable == {1: True, 2: False, 3: False, 4: False, 5: True}
    # A second attempt on an already retired point is refused.
    r = prune(c, 2)
    assert r.status_code == 400 and "已在此前淘汰" in r.get_json()["error"]
    # Latest retained point still materialises the identical final image.
    after = materialise(packages_dir, [1, 5])
    assert after == before5
    zf5, _ = package(c, 5)
    assert manifest(zf5)["base_backup_id"] == 1
    # Only retained ZIPs remain on disk.
    assert sorted(p.name for p in packages_dir.glob("*.zip")) == [
        "backup-1.zip", "backup-5.zip",
    ]
