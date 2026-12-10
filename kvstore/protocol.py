"""
Wire protocol + connection pool.

Every message is ONE JSON object followed by a newline ("\n") sent over a TCP
socket.  A connection can carry many request/response pairs one after another
(persistent connections), which keeps the number of sockets low.

    client  ->  {"op": "PUT", "key": "a", "value": "1", "req_id": 7}\n
    node    ->  {"ok": true, "served_by": "node2", ...}\n
"""
import json
import queue
import socket
import threading

ENCODING = "utf-8"


def send_msg(sock, obj):
    """Serialise a dict as one JSON line and send all of it."""
    data = (json.dumps(obj, separators=(",", ":")) + "\n").encode(ENCODING)
    sock.sendall(data)


def recv_msg(rfile):
    """Read one JSON line from a socket file object. Raises ConnectionError on EOF."""
    line = rfile.readline()
    if not line:
        raise ConnectionError("connection closed by peer")
    return json.loads(line.decode(ENCODING))


class Connection:
    """A TCP connection plus a buffered reader for line-based messages."""

    def __init__(self, host, port, timeout=3.0):
        self.addr = (host, port)
        # short connect timeout so a dead node is detected quickly
        self.sock = socket.create_connection((host, port), timeout=min(timeout, 2.0))
        self.sock.settimeout(timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.rfile = self.sock.makefile("rb")

    def call(self, msg, timeout=None):
        if timeout is not None:
            self.sock.settimeout(timeout)
        send_msg(self.sock, msg)
        return recv_msg(self.rfile)

    def close(self):
        for closer in (self.rfile.close, self.sock.close):
            try:
                closer()
            except OSError:
                pass


def one_shot(host, port, msg, timeout=2.0):
    """Open a connection, send one request, return the reply and close."""
    conn = Connection(host, port, timeout)
    try:
        return conn.call(msg)
    finally:
        conn.close()


class ConnectionPool:
    """
    Thread-safe pool of persistent connections to other nodes.

    Many worker threads talk to the same peer at once (replication, forwarding,
    heartbeats).  Each thread borrows an idle connection from a per-peer
    queue.Queue (a thread-safe collection) or opens a new one, and returns it
    afterwards.  Broken connections are discarded, never returned.
    """

    def __init__(self, timeout=2.0, max_idle=8):
        self.timeout = timeout
        self.max_idle = max_idle
        self._queues = {}
        self._lock = threading.Lock()   # protects the _queues dict itself

    def _queue_for(self, addr):
        with self._lock:
            q = self._queues.get(addr)
            if q is None:
                q = queue.Queue(maxsize=self.max_idle)
                self._queues[addr] = q
            return q

    def call(self, host, port, msg, timeout=None):
        addr = (host, port)
        q = self._queue_for(addr)
        timeout = timeout or self.timeout
        # First try a pooled connection (it may be stale), then a fresh one.
        for attempt in range(2):
            pooled = False
            try:
                conn = q.get_nowait()
                pooled = True
            except queue.Empty:
                try:
                    conn = Connection(host, port, timeout)
                except OSError as exc:
                    raise ConnectionError(f"peer {host}:{port} unreachable ({exc})") from None
            try:
                reply = conn.call(msg, timeout)
            except (OSError, ConnectionError, ValueError):
                conn.close()
                if pooled and attempt == 0:
                    continue          # stale pooled socket: retry with a new one
                raise ConnectionError(f"peer {host}:{port} unreachable")
            try:
                q.put_nowait(conn)
            except queue.Full:
                conn.close()
            return reply
        raise ConnectionError(f"peer {host}:{port} unreachable")

    def drop(self, host, port):
        """Close every idle connection to a peer (used when it is declared dead)."""
        q = self._queue_for((host, port))
        while True:
            try:
                q.get_nowait().close()
            except queue.Empty:
                break
