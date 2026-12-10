"""
End-to-end test: starts 4 real node processes on separate ports, then checks
concurrent clients, replication, consistency, failover and recovery.

    python tests/test_cluster.py
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from kvstore.client_lib import KVClient          # noqa: E402
from kvstore.hashring import HashRing           # noqa: E402
from kvstore.protocol import one_shot           # noqa: E402

BASE_PORT = 6101
NODES = [{"id": f"node{i + 1}", "host": "127.0.0.1", "port": BASE_PORT + i} for i in range(4)]
CONFIG = {"replication_factor": 2, "virtual_nodes": 40, "heartbeat_interval": 0.5,
          "failure_timeout": 2.0, "anti_entropy_interval": 2.0, "worker_threads": 128, "nodes": NODES}

results = []


def check(name, cond, detail=""):
    results.append(cond)
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f"  ({detail})" if detail else ""), flush=True)


def status(node, keys=False):
    try:
        return one_shot(node["host"], node["port"], {"op": "STATUS", "include_keys": keys, "log_seq": 10 ** 9})
    except OSError:
        return None


def wait_for(pred, timeout=20.0, step=0.25):
    end = time.time() + timeout
    while time.time() < end:
        if pred():
            return True
        time.sleep(step)
    return False


def placement():
    """key -> {node: version} over all reachable nodes (live keys only)."""
    where = {}
    for n in NODES:
        st = status(n, keys=True)
        if not st:
            continue
        for key, _val, ver, deleted in st["keys"]:
            if not deleted:
                where.setdefault(key, {})[n["id"]] = ver
    return where


def main():
    tmp = tempfile.mkdtemp(prefix="kvtest-")
    cfg_path = os.path.join(tmp, "cluster.json")
    with open(cfg_path, "w") as f:
        json.dump(CONFIG, f)
    procs = {}

    def start(nid):
        procs[nid] = subprocess.Popen(
            [sys.executable, os.path.join(ROOT, "run_node.py"), "--id", nid, "--config", cfg_path,
             "--data-dir", os.path.join(tmp, "data"), "--log-dir", os.path.join(tmp, "logs"), "--quiet"])

    try:
        print("Starting 4 storage nodes ...", flush=True)
        for n in NODES:
            start(n["id"])
        ok = wait_for(lambda: all((s := status(n)) and len(s["alive_view"]) == 4 for n in NODES))
        check("all 4 nodes up and see each other via heartbeats", ok)

        # ---------------------------------------------------------- 1. concurrent clients
        print("Test 1: 4 clients writing concurrently through different nodes", flush=True)
        errors = []

        def writer(cid):
            c = KVClient(NODES, f"client{cid}", preferred=NODES[cid]["id"])
            try:
                for i in range(150):
                    r = c.put(f"user:{cid}:{i}", f"value-{cid}-{i}")
                    if not r.get("ok"):
                        errors.append(r)
            except Exception as exc:
                errors.append(repr(exc))
            finally:
                c.close()

        threads = [threading.Thread(target=writer, args=(i,)) for i in range(4)]
        t0 = time.time()
        [t.start() for t in threads]
        [t.join() for t in threads]
        check("600 concurrent PUTs succeeded", not errors, f"{time.time() - t0:.2f}s, errors={errors[:2]}")

        reader = KVClient(NODES, "reader", preferred="node3")
        wrong = [k for k in (f"user:{c}:{i}" for c in range(4) for i in range(150))
                 if reader.get(k).get("value") != f"value-{k.split(':')[1]}-{k.split(':')[2]}"]
        check("all 600 keys readable from any node with correct value", not wrong, f"wrong={wrong[:3]}")

        # ---------------------------------------------------------- 2. replication
        where = placement()
        ring = HashRing([n["id"] for n in NODES], 40)
        bad = [k for k, holders in where.items()
               if set(holders) != set(ring.home_replicas(k, 2)) or len(set(map(tuple, holders.values()))) != 1]
        check("every key stored on exactly primary+backup with identical versions",
              not bad and len(where) >= 600, f"keys={len(where)} bad={bad[:3]}")

        # ---------------------------------------------------------- 3. no lost update
        print("Test 2: 8 threads x 100 INCR on one counter (lost-update check)", flush=True)

        def incr_worker(i):
            c = KVClient(NODES, f"inc{i}", preferred=NODES[i % 4]["id"])
            for _ in range(100):
                c.incr("counter")
            c.close()

        threads = [threading.Thread(target=incr_worker, args=(i,)) for i in range(8)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        val = reader.get("counter")["value"]
        check("counter == 800 (no lost updates)", val == "800", f"got {val}")
        where = placement()
        check("counter replicas consistent", len(set(map(tuple, where["counter"].values()))) == 1,
              str(where["counter"]))

        # ---------------------------------------------------------- 4. failover
        print("Test 3: crash a primary and read its keys from the backup", flush=True)
        key = "user:0:7"
        primary, backup = ring.home_replicas(key, 2)
        pnode = next(n for n in NODES if n["id"] == primary)
        try:
            one_shot(pnode["host"], pnode["port"], {"op": "ADMIN_CRASH", "by": "test"})
        except OSError:
            pass
        procs[primary].wait(5)
        others = [n for n in NODES if n["id"] != primary]
        detected = wait_for(lambda: all(primary not in (status(n) or {"alive_view": [primary]})["alive_view"]
                                        for n in others), timeout=10)
        check(f"heartbeat failure detector noticed {primary} is dead", detected)
        r = KVClient(others, "after-crash").get(key)
        check(f"GET {key} served by backup {backup} after primary crashed",
              r.get("value") == "value-0-7" and r.get("served_by") == backup and r.get("failover"),
              f"served_by={r.get('served_by')} failover={r.get('failover')}")
        r = KVClient(others, "after-crash").put(key, "updated-during-failure")
        check("PUT during failure succeeds on the backup", r.get("ok") and r.get("served_by") == backup)
        dead_keys = [k for k in where if primary in ring.home_replicas(k, 2)]
        cl = KVClient(others, "scan")
        missing = [k for k in dead_keys if not cl.get(k).get("found")]
        check(f"all {len(dead_keys)} keys that lived on {primary} still readable", not missing, f"{missing[:3]}")
        time.sleep(CONFIG["anti_entropy_interval"] + 1.5)
        where = placement()
        under = [k for k, h in where.items() if len(h) < 2]
        check("re-replication restored 2 copies of every key while node is down", not under, f"{under[:3]}")

        # ---------------------------------------------------------- 5. recovery
        print(f"Test 4: restart {primary} and check it catches up", flush=True)
        start(primary)
        ok = wait_for(lambda: (s := status(pnode)) and s["state"] == "ACTIVE" and len(s["alive_view"]) == 4, 15)
        check(f"{primary} rejoined the cluster", ok)
        r = KVClient(NODES, "post").get(key)
        check("recovered primary serves the value written during its downtime",
              r.get("value") == "updated-during-failure" and r.get("served_by") == primary,
              f"value={r.get('value')} served_by={r.get('served_by')}")

        def settled():
            w = placement()
            return all(set(h) == set(ring.home_replicas(k, 2)) for k, h in w.items())
        check("hand-off copies cleaned up: every key back on its home primary+backup", wait_for(settled, 15))

        # ---------------------------------------------------------- 6. delete
        r = reader.delete("user:1:1")
        g = KVClient(NODES, "x", preferred="node4").get("user:1:1")
        check("DELETE propagates (key gone when read through another node)", r.get("found") and not g.get("found"))
    finally:
        for p in procs.values():
            if p.poll() is None:
                p.terminate()
        for p in procs.values():
            try:
                p.wait(5)
            except subprocess.TimeoutExpired:
                p.kill()
        shutil.rmtree(tmp, ignore_errors=True)

    print(f"\n{sum(results)}/{len(results)} checks passed")
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
