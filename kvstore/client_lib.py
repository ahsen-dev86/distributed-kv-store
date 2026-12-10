"""
KVClient - talks to the cluster over TCP with automatic failover.

The client keeps one persistent connection to a node.  If that node stops
answering, the client transparently reconnects to the next node in the list
and re-sends the request, so the user keeps working while a node is down.
"""
import json
import os
import threading
import time

from .protocol import Connection


def load_config(path=None):
    path = path or os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "cluster.json")
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


class KVClient:
    def __init__(self, nodes, client_id="client", preferred=None, timeout=10.0,
                 auto_failover=True, on_event=None):
        self.nodes = list(nodes)                    # [{"id","host","port"}]
        self.client_id = client_id
        self.timeout = timeout
        self.auto_failover = auto_failover
        self.on_event = on_event or (lambda text: None)
        self.current = None                         # node dict we are connected to
        self._conn = None
        self._lock = threading.Lock()               # one request at a time per connection
        if preferred:
            self.set_preferred(preferred)

    def set_preferred(self, node):
        """node: id string or a {"id","host","port"} dict."""
        with self._lock:
            if isinstance(node, str):
                node = next(n for n in self.nodes if n["id"] == node)
            elif node not in self.nodes:
                self.nodes.insert(0, node)
            self._close()
            self.current = node

    def _close(self):
        if self._conn:
            self._conn.close()
        self._conn = None

    def close(self):
        with self._lock:
            self._close()

    def _order(self):
        if self.current is None:
            return list(self.nodes)
        rest = [n for n in self.nodes if n is not self.current]
        return [self.current] + (rest if self.auto_failover else [])

    def request(self, msg):
        msg = dict(msg, client=self.client_id)
        with self._lock:
            last_error = "no nodes configured"
            for node in self._order():
                if self._conn is None or self.current is not node:
                    self._close()
                    try:
                        self._conn = Connection(node["host"], int(node["port"]), self.timeout)
                    except OSError as exc:
                        last_error = f"{node['id']}: {exc}"
                        if self.auto_failover:
                            self.on_event(f"cannot reach {node['id']} - trying next node")
                        continue
                    if self.current is not None and self.current is not node:
                        self.on_event(f"AUTO-FAILOVER: switched connection "
                                      f"{self.current['id']} -> {node['id']}")
                    self.current = node
                t0 = time.perf_counter()
                try:
                    reply = self._conn.call(msg, self.timeout)
                except (OSError, ConnectionError, ValueError) as exc:
                    last_error = f"{node['id']}: {exc}"
                    self.on_event(f"lost connection to {node['id']}")
                    self._close()
                    continue
                if not reply.get("ok") and reply.get("retry"):
                    last_error = reply.get("error")
                    self._close()
                    continue
                reply["rtt_ms"] = round((time.perf_counter() - t0) * 1000, 2)
                reply["via"] = node["id"]
                return reply
            raise ConnectionError(f"no node reachable ({last_error})")

    # convenience wrappers
    def put(self, key, value):
        return self.request({"op": "PUT", "key": key, "value": value})

    def get(self, key):
        return self.request({"op": "GET", "key": key})

    def delete(self, key):
        return self.request({"op": "DELETE", "key": key})

    def incr(self, key, delta=1):
        return self.request({"op": "INCR", "key": key, "delta": delta})
