"""Process-wide coordination primitives.

Two pieces live here:

* :class:`ActivityGate` -- a single lock plus a "prune in progress" flag shared
  by the backup worker and the restore-point pruner, so an export and a prune
  can never run at the same time.  Disk block reads/writes deliberately do not
  take this lock and keep working throughout either operation.
* :class:`DownloadRegistry` -- tracks ZIP files currently being streamed to
  clients.  When a prune unpublishes an old ZIP, any in-flight download keeps
  its open file handle (the unlinked inode survives until close); the registry
  remembers how many bytes of retired ZIPs are still held this way so the UI
  can show "released" vs. "still occupied by downloads".

Both are in-process only: the service runs single-process (waitress), and a
process restart cannot have surviving download handles, so the registry starts
empty safely.
"""

from __future__ import annotations

import os
import threading
from dataclasses import dataclass
from pathlib import Path


class ActivityGate:
    """Serialises backup exports against restore-point pruning."""

    def __init__(self) -> None:
        self.lock = threading.RLock()
        self._pruning = False

    def begin_prune(self) -> None:
        with self.lock:
            if self._pruning:
                raise RuntimeError("a restore-point prune is already running")
            self._pruning = True

    def end_prune(self) -> None:
        with self.lock:
            self._pruning = False

    def pruning(self) -> bool:
        with self.lock:
            return self._pruning

    def ensure_idle_for_backup(self) -> None:
        with self.lock:
            if self._pruning:
                raise RuntimeError("a restore-point prune is in progress; try again shortly")


@dataclass
class _Hold:
    path: str
    size: int
    retired: bool = False


class DownloadRegistry:
    """Keeps count of active ZIP downloads and their byte footprint."""

    def __init__(self) -> None:
        self._cond = threading.Condition()
        self._holds: dict[int, _Hold] = {}
        self._seq = 0

    def acquire(self, path: str | os.PathLike[str], size: int) -> int:
        """Register a download that is about to start. Returns a hold id."""
        with self._cond:
            self._seq += 1
            hold_id = self._seq
            self._holds[hold_id] = _Hold(path=str(path), size=int(size))
            return hold_id

    def release(self, hold_id: int) -> None:
        with self._cond:
            self._holds.pop(hold_id, None)
            self._cond.notify_all()

    def retire_path(self, path: str | os.PathLike[str]) -> int:
        """Mark every active hold of ``path`` as retired.

        Called while the prune still holds :class:`ActivityGate`, i.e. before
        the old file is unlinked.  A download that registered before this call
        keeps streaming the old (soon unlinked) inode and is counted as
        "still occupied"; a download arriving afterwards cannot resolve the
        package any more (its DB row no longer points at the old file).
        """
        target = str(path)
        count = 0
        with self._cond:
            for hold in self._holds.values():
                if not hold.retired and hold.path == target:
                    hold.retired = True
                    count += 1
        return count

    def active_count(self) -> int:
        with self._cond:
            return len(self._holds)

    def held_bytes(self, *, retired_only: bool = False) -> int:
        with self._cond:
            return sum(
                h.size for h in self._holds.values()
                if not retired_only or h.retired
            )

    def snapshot(self) -> dict[str, int]:
        with self._cond:
            active = list(self._holds.values())
        return {
            "active_downloads": len(active),
            "active_bytes": sum(h.size for h in active),
            "retired_downloads": sum(1 for h in active if h.retired),
            "retired_held_bytes": sum(h.size for h in active if h.retired),
        }
