"""
Thread-safe local storage for one node, with versioning and disk persistence.

Synchronisation used here
-------------------------
* self._lock (RLock) protects the dictionary itself - every read/write of
  self._data happens while holding it, so no two threads corrupt it.
* key_lock(key) hands out ONE lock per key.  The primary holds that lock for
  the whole read-modify-write-replicate sequence of a PUT/DELETE/INCR, so two
  clients updating the same key are serialised (no lost update), while
  updates to DIFFERENT keys still run in parallel.
* Locks are always taken in the same order (key lock -> dict lock) and the
  dict lock is never held while doing network I/O, so no deadlock can occur.

Every value carries a version [counter, timestamp_ms, origin_node].  Replicas
only accept a value whose version is newer than what they hold, so updates
that arrive late or twice can never overwrite fresher data.
"""
import json
import os
import threading
import time


def newer(v1, v2):
    """True if version v1 is newer than v2 (None counts as oldest)."""
    if v2 is None:
        return True
    if v1 is None:
        return False
    return tuple(v1) > tuple(v2)


class KVStore:
    def __init__(self, path=None):
        self.path = path
        self._data = {}            # key -> {"value", "version", "deleted", "ts"}
        self._lock = threading.RLock()
        self._key_locks = {}
        self._key_locks_guard = threading.Lock()
        self._dirty = False

    # ---------------------------------------------------------------- locks
    def key_lock(self, key):
        with self._key_locks_guard:
            lock = self._key_locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._key_locks[key] = lock
            return lock

    # ---------------------------------------------------------------- reads
    def get(self, key):
        with self._lock:
            e = self._data.get(key)
            return dict(e) if e else None

    def snapshot(self):
        """Copy of all entries (taken under the lock, used without it)."""
        with self._lock:
            return {k: dict(v) for k, v in self._data.items()}

    def live_count(self):
        with self._lock:
            return sum(1 for e in self._data.values() if not e["deleted"])

    # --------------------------------------------------------------- writes
    def apply(self, key, value, version, deleted=False):
        """Unconditional write - only the primary (holding the key lock) calls it."""
        with self._lock:
            self._data[key] = {"value": value, "version": list(version),
                               "deleted": deleted, "ts": time.time()}
            self._dirty = True

    def merge(self, key, entry):
        """Apply a replicated entry only if it is newer. Returns True if applied."""
        with self._lock:
            cur = self._data.get(key)
            if cur is not None and not newer(entry["version"], cur["version"]):
                return False
            self._data[key] = {"value": entry.get("value"), "version": list(entry["version"]),
                               "deleted": bool(entry.get("deleted")), "ts": time.time()}
            self._dirty = True
            return True

    def remove_if_version(self, key, version):
        """Drop a handed-off copy, but only if nobody updated it meanwhile."""
        with self._lock:
            cur = self._data.get(key)
            if cur is not None and list(cur["version"]) == list(version):
                del self._data[key]
                self._dirty = True
                return True
            return False

    # ---------------------------------------------------------- persistence
    def load(self):
        if not self.path or not os.path.exists(self.path):
            return 0
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except (OSError, ValueError):
            return 0
        with self._lock:
            self._data = data
        return len(data)

    def flush(self):
        """Write a snapshot to disk atomically (temp file + rename)."""
        if not self.path:
            return False
        with self._lock:
            if not self._dirty:
                return False
            data = json.dumps(self._data)
            self._dirty = False
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(data)
        os.replace(tmp, self.path)
        return True
