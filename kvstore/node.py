"""
StorageNode - one server process of the distributed key-value store.

Threads running inside every node
---------------------------------
  accept thread        : accepts TCP connections and hands each one to the pool
  worker thread pool   : ThreadPoolExecutor that serves connections in parallel
  replication pool     : ThreadPoolExecutor that sends a write to all backups at once
  heartbeat threads    : one per peer, sends HEARTBEAT every `heartbeat_interval`
  failure detector     : marks a peer DEAD when no heartbeat for `failure_timeout`
  anti-entropy thread  : periodically re-syncs replicas, re-replicates after a
                         failure and hands keys back after a recovery
  flush thread         : saves a snapshot of the store to disk every 2 s

Request flow
------------
A client may send PUT / GET / DELETE / INCR to ANY node.  The node hashes the
key on the consistent-hash ring, finds the effective primary (first alive node
clockwise) and either executes the request itself or forwards it there.
The primary applies the write under a per-key lock and synchronously copies it
to every alive backup before answering, so replicas stay consistent.
"""
import os
import socket
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor

from .hashring import HashRing
from .logger import NodeLogger
from .protocol import ConnectionPool, recv_msg, send_msg
from .storage import KVStore

CLIENT_OPS = ("PUT", "GET", "DELETE", "INCR")


class StorageNode:
    def __init__(self, node_id, config, data_dir="data", log_dir="logs", echo=True, bind_host="0.0.0.0"):
        if node_id not in {n["id"] for n in config["nodes"]}:
            raise ValueError(f"unknown node id {node_id!r} - check cluster.json")
        self.id = node_id
        self.cfg = config
        self.nodes = {n["id"]: (n["host"], int(n["port"])) for n in config["nodes"]}
        self.peers = [n for n in self.nodes if n != node_id]
        self.port = self.nodes[node_id][1]
        self.bind_host = bind_host
        self.rf = max(1, min(int(config.get("replication_factor", 2)), len(self.nodes)))
        self.ring = HashRing(self.nodes.keys(), int(config.get("virtual_nodes", 40)))
        self.hb_interval = float(config.get("heartbeat_interval", 1.0))
        self.failure_timeout = float(config.get("failure_timeout", 3.5))
        self.ae_interval = float(config.get("anti_entropy_interval", 6.0))

        os.makedirs(data_dir, exist_ok=True)
        self.store = KVStore(os.path.join(data_dir, f"{node_id}.json"))
        self.log = NodeLogger(node_id, log_dir, echo=echo)
        self.pool = ConnectionPool(timeout=2.0)
        self.workers = ThreadPoolExecutor(max_workers=int(config.get("worker_threads", 128)),
                                          thread_name_prefix=f"{node_id}-worker")
        self.repl_pool = ThreadPoolExecutor(max_workers=16, thread_name_prefix=f"{node_id}-repl")

        # membership (protected by _member_lock)
        self._member_lock = threading.Lock()
        self._alive = {self.id}
        self._last_seen = {}

        # statistics (protected by _stats_lock)
        self._stats_lock = threading.Lock()
        self.stats = defaultdict(int)
        self.active_conns = 0

        self.state = "STARTING"
        self.started_at = time.time()
        self._stop = threading.Event()
        self._ae_trigger = threading.Event()
        self._server = None

    # ================================================================ helpers
    def _bump(self, *names):
        with self._stats_lock:
            for n in names:
                self.stats[n] += 1

    def alive_view(self):
        with self._member_lock:
            return set(self._alive)

    def mark_alive(self, peer):
        if peer not in self.nodes or peer == self.id:
            return
        with self._member_lock:
            self._last_seen[peer] = time.time()
            came_back = peer not in self._alive
            self._alive.add(peer)
        if came_back:
            self.log.log("HB", f"node {peer} is UP (heartbeat received) - membership: "
                               f"{sorted(self.alive_view())}")
            self._ae_trigger.set()          # hand its keys back / sync it

    def mark_dead(self, peer, reason):
        with self._member_lock:
            was_alive = peer in self._alive
            self._alive.discard(peer)
            alive = set(self._alive)
        if not was_alive:
            return
        self.pool.drop(*self.nodes[peer])
        takeover = 0
        for key, e in self.store.snapshot().items():
            if e["deleted"]:
                continue
            eff = self.ring.effective_replicas(key, self.rf, alive)
            if self.ring.home_replicas(key, self.rf)[0] == peer and eff and eff[0] == self.id:
                takeover += 1
        self._bump("failures_detected")
        self.log.log("FAIL", f"node {peer} declared DEAD ({reason}). "
                             f"Taking over as primary for {takeover} of its keys. "
                             f"membership: {sorted(alive)}", level="WARN")
        self._ae_trigger.set()              # re-replicate to restore the replication factor

    # ================================================================ lifecycle
    def start(self):
        loaded = self.store.load()
        self.log.log("SYS", f"starting {self.id} on port {self.port} | RF={self.rf} | "
                            f"{len(self.nodes)} nodes in cluster | {loaded} keys loaded from disk")
        self._server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):            # Windows: refuse double bind
            self._server.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        else:
            self._server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server.bind((self.bind_host, self.port))
        self._server.listen(256)
        self.state = "RECOVERING"

        self._spawn(self._accept_loop, "accept")
        for peer in self.peers:
            self._spawn(self._heartbeat_loop, f"hb-{peer}", peer)
        self._spawn(self._failure_detector_loop, "failure-detector")

        self._recover()

        self.state = "ACTIVE"
        self._spawn(self._anti_entropy_loop, "anti-entropy")
        self._spawn(self._flush_loop, "flush")
        self.log.log("SYS", f"{self.id} is ACTIVE and serving requests")

    def _spawn(self, target, name, *args):
        t = threading.Thread(target=target, args=args, name=f"{self.id}-{name}", daemon=True)
        t.start()
        return t

    def stop(self):
        self._stop.set()
        try:
            self._server.close()
        except OSError:
            pass
        self.store.flush()
        self.log.log("SYS", f"{self.id} stopped")

    def _recover(self):
        """Pull every key we are responsible for from the peers before serving."""
        time.sleep(min(1.5, self.hb_interval * 1.5))   # let heartbeats discover peers
        updated, contacted = 0, []
        for peer in self.peers:
            try:
                reply = self.pool.call(*self.nodes[peer], {"op": "SYNC_PULL", "from": self.id}, timeout=6.0)
            except ConnectionError:
                continue
            contacted.append(peer)
            for key, entry in reply.get("entries", []):
                if self.store.merge(key, entry):
                    updated += 1
        self.log.log("SYNC", f"recovery sync: contacted {contacted or 'no peers'}, "
                             f"{updated} keys updated from replicas")

    # ================================================================ server
    def _accept_loop(self):
        while not self._stop.is_set():
            try:
                conn, addr = self._server.accept()
            except OSError:
                break
            self.workers.submit(self._handle_connection, conn, addr)

    def _handle_connection(self, conn, addr):
        conn.settimeout(90)
        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        rfile = conn.makefile("rb")
        with self._stats_lock:
            self.active_conns += 1
        try:
            while not self._stop.is_set():
                try:
                    msg = recv_msg(rfile)
                except (ConnectionError, OSError, ValueError):
                    break
                try:
                    reply = self.dispatch(msg)
                except Exception as exc:                    # never kill the worker
                    self._bump("errors")
                    self.log.log("ERROR", f"{msg.get('op')} failed: {exc!r}", level="ERROR")
                    reply = {"ok": False, "error": f"internal error: {exc}"}
                try:
                    send_msg(conn, reply)
                except OSError:
                    break
                if reply.get("crash"):
                    self.store.flush()
                    os._exit(1)                             # simulate a real crash
        finally:
            with self._stats_lock:
                self.active_conns -= 1
            try:
                rfile.close()
                conn.close()
            except OSError:
                pass

    def dispatch(self, msg):
        op = msg.get("op")
        if op in CLIENT_OPS:
            return self.handle_client(msg)
        if op == "HEARTBEAT":
            if msg.get("state") == "ACTIVE":
                self.mark_alive(msg.get("from"))
            return {"ok": True, "from": self.id, "state": self.state}
        if op == "REPLICATE":
            applied = self.store.merge(msg["key"], msg["entry"])
            self._bump("repl_in")
            what = "DELETE" if msg["entry"].get("deleted") else "PUT"
            self.log.log("REPL", f"replica {what} '{msg['key']}' v{msg['entry']['version'][0]} "
                                 f"from primary {msg.get('from')} ({'applied' if applied else 'already up to date'})")
            return {"ok": True, "applied": applied}
        if op == "SYNC_PUSH":
            applied = sum(1 for key, entry in msg.get("entries", []) if self.store.merge(key, entry))
            if applied:
                self._bump("sync_applied")
                self.log.log("SYNC", f"anti-entropy from {msg.get('from')}: {applied} keys updated")
            return {"ok": True, "applied": applied}
        if op == "SYNC_PULL":
            return self._handle_sync_pull(msg.get("from"))
        if op == "STATUS":
            return self.status(msg)
        if op == "PING":
            return {"ok": True, "node": self.id, "state": self.state}
        if op == "ADMIN_CRASH":
            self.log.log("SYS", f"CRASH requested by {msg.get('by', 'admin')} - process exits now", level="WARN")
            return {"ok": True, "crash": True, "node": self.id}
        return {"ok": False, "error": f"unknown op {op!r}"}

    # ================================================================ client ops
    def handle_client(self, msg):
        op, key = msg.get("op"), msg.get("key")
        route = list(msg.get("route", [])) + [self.id]
        if not isinstance(key, str) or not key.strip():
            return {"ok": False, "error": "key must be a non-empty string", "route": route}
        if self.state != "ACTIVE":
            return {"ok": False, "error": f"{self.id} is {self.state}, try another node",
                    "retry": True, "route": route}
        for _ in range(3):
            eff = self.ring.effective_replicas(key, self.rf, self.alive_view())
            primary = eff[0]
            loop = primary in route[:-1] or len(route) > 4
            if primary == self.id or (loop and self.id in eff):
                return self._execute_as_primary(msg, eff, route)
            fwd = dict(msg, route=route, forwarded=True)
            try:
                reply = self.pool.call(*self.nodes[primary], fwd, timeout=8.0)
            except ConnectionError:
                self.mark_dead(primary, "unreachable while forwarding a request")
                continue
            self._bump("forwarded")
            self.log.log("ROUTE", f"{op} '{key}' from {msg.get('client', 'client')} "
                                  f"forwarded to primary {primary}")
            return reply
        self._bump("errors")
        return {"ok": False, "error": "could not reach any replica", "route": route}

    def _execute_as_primary(self, msg, eff, route):
        t0 = time.perf_counter()
        op, key = msg["op"], msg["key"]
        client = msg.get("client", "client")
        home = self.ring.home_replicas(key, self.rf)
        failover = home[0] != self.id
        base = {"ok": True, "op": op, "key": key, "served_by": self.id, "home_primary": home[0],
                "home_replicas": home, "replicas": eff, "failover": failover, "route": route}
        tag = f" [FAILOVER for {home[0]}]" if failover else ""
        if failover:
            self._bump("failover_served")

        if op == "GET":
            e = self.store.get(key)
            found = e is not None and not e["deleted"]
            self._bump("gets", "total_ops")
            self.log.log("CLIENT", f"GET '{key}' by {client} -> {'HIT' if found else 'MISS'}{tag}")
            return dict(base, found=found, value=e["value"] if found else None,
                        version=e["version"] if e else None,
                        latency_ms=round((time.perf_counter() - t0) * 1000, 2))

        with self.store.key_lock(key):              # serialise writers of THIS key
            cur = self.store.get(key)
            live = cur is not None and not cur["deleted"]
            counter = (cur["version"][0] if cur else 0) + 1
            version = [counter, int(time.time() * 1000), self.id]
            if op == "PUT":
                value, deleted = msg.get("value"), False
            elif op == "DELETE":
                if not live:
                    self._bump("deletes", "total_ops")
                    self.log.log("CLIENT", f"DELETE '{key}' by {client} -> not found{tag}")
                    return dict(base, found=False, value=None, acks=[],
                                latency_ms=round((time.perf_counter() - t0) * 1000, 2))
                value, deleted = None, True
            else:  # INCR - atomic read-modify-write
                try:
                    current = int(cur["value"]) if live else 0
                    delta = int(msg.get("delta", 1))
                except (TypeError, ValueError):
                    return dict(base, ok=False, error=f"value of '{key}' is not an integer")
                value, deleted = str(current + delta), False
            self.store.apply(key, value, version, deleted)
            entry = {"value": value, "version": version, "deleted": deleted}
            acks = self._replicate(key, entry, eff[1:])

        self._bump({"PUT": "puts", "DELETE": "deletes", "INCR": "incrs"}[op], "total_ops")
        shown = "" if deleted else f" = {str(value)[:40]!r}"
        self.log.log("CLIENT", f"{op} '{key}'{shown} by {client} -> v{counter}, "
                               f"replicated to {acks or 'no backups'}{tag}")
        return dict(base, found=True, value=value, version=version, acks=acks,
                    latency_ms=round((time.perf_counter() - t0) * 1000, 2))

    def _send_replica(self, target, key, entry):
        try:
            reply = self.pool.call(*self.nodes[target],
                                   {"op": "REPLICATE", "key": key, "entry": entry, "from": self.id},
                                   timeout=3.0)
            self._bump("repl_out")
            return bool(reply.get("ok"))
        except ConnectionError:
            self.mark_dead(target, "did not acknowledge replication")
            return False

    def _replicate(self, key, entry, targets):
        """Send the write to all backups IN PARALLEL and wait for their acks."""
        acked, tried = [], set(targets)
        while targets:
            futures = [(t, self.repl_pool.submit(self._send_replica, t, key, entry)) for t in targets]
            failed = False
            for t, f in futures:
                if f.result():
                    acked.append(t)
                else:
                    failed = True
            if not failed:
                break
            # A backup died mid-write: pick the next alive node(s) clockwise instead.
            eff = self.ring.effective_replicas(key, self.rf, self.alive_view())
            targets = [n for n in eff if n != self.id and n not in tried]
            tried.update(targets)
        return acked

    # ================================================================ heartbeats
    def _heartbeat_loop(self, peer):
        host, port = self.nodes[peer]
        while not self._stop.is_set():
            try:
                reply = self.pool.call(host, port, {"op": "HEARTBEAT", "from": self.id,
                                                    "state": self.state}, timeout=1.0)
                if reply.get("state") == "ACTIVE":
                    self.mark_alive(peer)
            except Exception:          # any failure = missed heartbeat; never let this thread die
                pass
            self._stop.wait(self.hb_interval)

    def _failure_detector_loop(self):
        while not self._stop.wait(0.25):
            now = time.time()
            with self._member_lock:
                suspects = [p for p in self._alive
                            if p != self.id and now - self._last_seen.get(p, 0) > self.failure_timeout]
            for p in suspects:
                self.mark_dead(p, f"no heartbeat for {self.failure_timeout:.1f}s")

    # ================================================================ anti-entropy
    def _anti_entropy_loop(self):
        while not self._stop.is_set():
            self._ae_trigger.wait(self.ae_interval)
            self._ae_trigger.clear()
            if self._stop.is_set():
                break
            time.sleep(0.3)        # let a burst of membership changes settle
            try:
                self.anti_entropy()
            except Exception as exc:
                self.log.log("SYNC", f"anti-entropy round failed: {exc!r}", level="ERROR")

    def anti_entropy(self):
        """
        For every key we hold, push it to the other nodes that should hold it now.
        * keeps backups in sync (repairs anything missed during a failure)
        * restores the replication factor after a node dies
        * hands keys back to a recovered node and drops our temporary copy
        """
        alive = self.alive_view()
        pushes = defaultdict(list)
        handoffs = {}
        for key, e in self.store.snapshot().items():
            eff = self.ring.effective_replicas(key, self.rf, alive)
            entry = {"value": e["value"], "version": e["version"], "deleted": e["deleted"]}
            for t in eff:
                if t != self.id:
                    pushes[t].append([key, entry])
            if self.id not in eff:
                handoffs[key] = (e["version"], eff)

        def push(target, entries):
            applied = 0
            for i in range(0, len(entries), 400):
                reply = self.pool.call(*self.nodes[target], {"op": "SYNC_PUSH", "from": self.id,
                                                             "entries": entries[i:i + 400]}, timeout=8.0)
                applied += reply.get("applied", 0)
            return applied

        futures = {t: self.repl_pool.submit(push, t, entries) for t, entries in pushes.items()}
        ok_targets, applied = set(), 0
        for t, f in futures.items():
            try:
                applied += f.result()
                ok_targets.add(t)
            except ConnectionError:
                pass
        handed = sum(1 for key, (ver, eff) in handoffs.items()
                     if all(t in ok_targets for t in eff) and self.store.remove_if_version(key, ver))
        if applied or handed:
            self.log.log("SYNC", f"anti-entropy: {applied} replica updates pushed, "
                                 f"{handed} keys handed back to their owners")

    def _handle_sync_pull(self, requester):
        if requester not in self.nodes:
            return {"ok": False, "error": "unknown node"}
        alive = self.alive_view() | {requester}
        out = []
        for key, e in self.store.snapshot().items():
            if (requester in self.ring.home_replicas(key, self.rf)
                    or requester in self.ring.effective_replicas(key, self.rf, alive)):
                out.append([key, {"value": e["value"], "version": e["version"], "deleted": e["deleted"]}])
        self.log.log("SYNC", f"{requester} is recovering - sent it {len(out)} keys")
        return {"ok": True, "entries": out}

    def _flush_loop(self):
        while not self._stop.wait(2.0):
            try:
                self.store.flush()
            except OSError as exc:
                self.log.log("SYS", f"snapshot failed: {exc!r}", level="ERROR")

    # ================================================================ status
    def status(self, msg):
        with self._stats_lock:
            stats = dict(self.stats)
            conns = self.active_conns
        reply = {"ok": True, "node": self.id, "state": self.state, "port": self.port,
                 "uptime": round(time.time() - self.started_at, 1), "rf": self.rf,
                 "alive_view": sorted(self.alive_view()), "stats": stats,
                 "active_conns": conns, "threads": threading.active_count(),
                 "key_count": self.store.live_count(), "pid": os.getpid()}
        if msg.get("include_keys"):
            reply["keys"] = [[k, None if e["deleted"] else str(e["value"])[:80], e["version"], e["deleted"]]
                             for k, e in sorted(self.store.snapshot().items())][:5000]
        seq = int(msg.get("log_seq", 0))
        logs = self.log.since(seq)
        reply["logs"] = logs
        reply["log_seq"] = logs[-1]["seq"] if logs else seq
        return reply
