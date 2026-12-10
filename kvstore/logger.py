"""Timestamped, thread-safe operation log (file + in-memory ring buffer)."""
import collections
import datetime
import os
import threading


class NodeLogger:
    def __init__(self, node_id, log_dir="logs", echo=True, keep=3000):
        self.node_id = node_id
        self.echo = echo
        os.makedirs(log_dir, exist_ok=True)
        self.path = os.path.join(log_dir, f"{node_id}.log")
        self._file = open(self.path, "a", encoding="utf-8")
        self._buffer = collections.deque(maxlen=keep)
        self._seq = 0
        self._lock = threading.Lock()

    def log(self, category, message, level="INFO"):
        now = datetime.datetime.now()
        ts = now.strftime("%Y-%m-%d %H:%M:%S.") + f"{now.microsecond // 1000:03d}"
        with self._lock:
            self._seq += 1
            rec = {"seq": self._seq, "ts": ts, "t": now.timestamp(), "node": self.node_id,
                   "level": level, "cat": category, "msg": message}
            self._buffer.append(rec)
            line = f"[{ts}] [{self.node_id}] {level:<5} {category:<6} {message}"
            self._file.write(line + "\n")
            self._file.flush()
        if self.echo:
            print(line, flush=True)

    def since(self, seq, limit=400):
        with self._lock:
            recs = [r for r in self._buffer if r["seq"] > seq]
        return recs[-limit:]

    def close(self):
        with self._lock:
            self._file.close()
