# Distributed Key-Value Store with Replication
### Parallel and Distributed Computing – Semester Project Report

**Group members:** _(fill in names / roll numbers)_
**Language / tools:** Python 3.12, TCP sockets, `threading`, `concurrent.futures`, Tkinter

---

## 1. Introduction

A key-value store keeps data as pairs such as `student:1001 → "Ali - BSCS"`. On a single server, all
data is lost when that server fails. This project spreads the data over **several storage nodes** that
run as separate programs and talk only over **TCP**:

* **Partitioning**: each key is mapped to a node with *consistent hashing*, so every node stores only part of the data.
* **Replication**: every key is also copied to a *backup* node (replication factor 2, configurable).
* **Consistency**: a write goes through the key's primary, which orders writes with a per-key lock
  and copies each write to the backups before it replies. Every value carries a version number.
* **Fault tolerance**: nodes send each other *heartbeats*. When a node goes silent, it is declared dead,
  its backup becomes primary, and the cluster copies data again to restore the replication factor.
  When the node returns, it catches up and gets its keys back.
* **Concurrency**: each node serves many clients at once with a thread pool, and the GUIs do all
  network work on background threads.

## 2. System Architecture

```
                 ┌──────────────┐   ┌──────────────┐   ┌──────────────┐
                 │  Client A    │   │  Client B    │   │  Client C    │     client_gui.py
                 │ (Tk GUI +    │   │              │   │              │     (any number, any PC)
                 │  load test)  │   │              │   │              │
                 └──────┬───────┘   └──────┬───────┘   └──────┬───────┘
                        │ TCP (JSON lines) │                  │
        ┌───────────────┼──────────────────┼──────────────────┼────────────────┐
        │               ▼                  ▼                  ▼                │
        │   ┌──────────────┐      ┌──────────────┐     ┌──────────────┐  ┌──────────────┐
        │   │   node1      │◄────►│   node2      │◄───►│   node3      │◄►│   node4      │
        │   │  :5001       │      │  :5002       │     │  :5003       │  │  :5004       │
        │   │ ┌──────────┐ │      │              │     │              │  │              │
        │   │ │accept thr│ │  heartbeats, REPLICATE, forwarding, SYNC_PUSH/PULL         │
        │   │ │worker    │ │◄──────────────────────────────────────────────────────────►│
        │   │ │pool (128)│ │      │              │     │              │  │              │
        │   │ │repl pool │ │      │              │     │              │  │              │
        │   │ │hb threads│ │      │              │     │              │  │              │
        │   │ │fail det. │ │      │              │     │              │  │              │
        │   │ │anti-entr.│ │      │              │     │              │  │              │
        │   │ └──────────┘ │      │              │     │              │  │              │
        │   │ KVStore +    │      │ KVStore +    │     │ KVStore +    │  │ KVStore +    │
        │   │ data/node1.json     │ snapshot     │     │ snapshot     │  │ snapshot     │
        │   └──────────────┘      └──────────────┘     └──────────────┘  └──────────────┘
        │                         storage cluster (cluster.json)                       │
        └───────────────────────────────────▲──────────────────────────────────────────┘
                                            │ STATUS polling / ADMIN_CRASH (TCP)
                                   ┌────────┴────────┐
                                   │  dashboard.py   │  placement table, hash ring,
                                   │  (monitor GUI)  │  live charts, merged event log
                                   └─────────────────┘
```

**Hash ring (consistent hashing).** Each node is placed on a 32-bit ring 40 times (virtual nodes).
A key is hashed with MD5 onto the ring. Walking clockwise, the first node found is the
**primary** and the next distinct node is the **backup**. If a node is down it is skipped, so the next
node clockwise takes over its keys. Only the keys of the failed node move.

## 3. Message Flow Between Programs

All messages are single-line JSON objects over TCP, e.g.
`{"op":"PUT","key":"student:1001","value":"Ali","client":"Client A"}`.

### 3.1 PUT (write) – client connected to a non-primary node

```
Client A          node2 (entry)          node1 (primary)            node2 (backup)
   │  PUT k=v          │                        │                          │
   │──────────────────►│ hash(k) → primary=node1│                          │
   │                   │──── PUT (forwarded) ──►│ lock(k)                  │
   │                   │                        │ version = v+1, store     │
   │                   │                        │──── REPLICATE k,v,ver ──►│ merge if newer
   │                   │                        │◄──────── ack ────────────│
   │                   │                        │ unlock(k)                │
   │                   │◄── ok, served_by=node1,│ acks=[node2] ────────────│
   │◄──────────────────│    route=[node2,node1] │                          │
```

### 3.2 GET (read)
The entry node forwards the request to the current primary, which reads from its local store and
returns the value, version, replica list and route. Writes are acknowledged only after every alive
backup has the copy, so a read from the primary always returns the latest value.

### 3.3 Failure detection and failover

```
node1 ✖ (crash)
node2 ── HEARTBEAT ──► node1     (no reply …)
node2: no heartbeat for 3.5 s → "node1 declared DEAD, taking over N keys"
Client ── GET k ──► node3 ── forward ──► node2 (first ALIVE node clockwise = backup)
node2 ── ok, failover=true, served_by=node2 ──► Client
node2 ── SYNC_PUSH ──► node4     (anti-entropy: restore 2 copies of node1's keys)
```

A node that cannot reach a peer while forwarding or replicating marks it dead at once, so failover
can happen before the heartbeat timeout expires.

### 3.4 Recovery

```
node1 restarts → loads data/node1.json snapshot → state RECOVERING
node1 ── SYNC_PULL ──► node2, node3, node4 → merge newer versions
node1 ── HEARTBEAT(state=ACTIVE) ──► peers → peers mark node1 UP
peers ── SYNC_PUSH ──► node1, then drop their temporary (hand-off) copies
```

### 3.5 Monitoring
`dashboard.py` polls each node once a second with `STATUS` (in parallel). The reply holds the node's
membership view, statistics, key list (with versions) and the new log records since the last poll.

## 4. Parallel and Distributed Computing Concepts Used

| Concept | Where it appears in the code |
|---|---|
| **Client–server over TCP sockets** | `kvstore/protocol.py` – `send_msg`, `recv_msg`, `Connection`; server socket in `StorageNode.start` / `_accept_loop` (`kvstore/node.py`) |
| **Thread pool for many connections** | `StorageNode.__init__`: `self.workers = ThreadPoolExecutor(...)`; `_accept_loop` submits every connection to it (`_handle_connection`) |
| **Parallel replication** | `StorageNode._replicate` sends the write to all backups at once through `self.repl_pool` and waits for the futures |
| **Background (daemon) threads** | heartbeat thread per peer (`_heartbeat_loop`), `_failure_detector_loop`, `_anti_entropy_loop`, `_flush_loop` |
| **Mutual exclusion / no lost update** | `KVStore.key_lock(key)` (`kvstore/storage.py`): the primary holds the key's lock for the whole read-modify-write-replicate in `_execute_as_primary`; tested with 800 concurrent `INCR`s |
| **Thread-safe shared data** | `KVStore._lock` (RLock) guards the dictionary; `_member_lock` guards membership; `_stats_lock` guards counters; `NodeLogger._lock` guards the log; `queue.Queue` in `ConnectionPool` |
| **Deadlock avoidance** | fixed lock order (key lock → dict lock); the dict lock is never held during network I/O; membership callbacks run outside `_member_lock` |
| **Data partitioning** | `kvstore/hashring.py` – `HashRing` with virtual nodes; `preference_list`, `home_replicas`, `effective_replicas` |
| **Replication & consistency** | primary-backup replication with synchronous acks; versions `[counter, timestamp, origin]` and `KVStore.merge` (newer-wins) so late or duplicate copies are ignored |
| **Failure detection (heartbeats)** | `_heartbeat_loop` + `_failure_detector_loop`; `mark_dead` / `mark_alive` |
| **Failover** | `handle_client` routes to the first alive replica; `_execute_as_primary` reports `failover=true` |
| **Anti-entropy / hinted hand-off** | `StorageNode.anti_entropy` (re-replication + hand-back), `SYNC_PUSH`, `_handle_sync_pull`, `_recover` |
| **Request forwarding / routing** | `handle_client` forwards to the primary with a hop list (loop protection) |
| **Connection pooling** | `ConnectionPool` reuses persistent sockets between nodes (thread-safe per-peer queues) |
| **Responsive GUI** | Client and dashboard run network calls on worker threads and pass results to the Tk thread through `queue.Queue` (`ClientApp.background` / `_drain`, `Dashboard._poller` / `_drain`) |
| **Timestamped logging** | `kvstore/logger.py` – every operation is written with a millisecond timestamp to `logs/<node>.log` and shown live in the dashboard |

## 5. Additional Features (beyond the requirements)

1. **Self-healing cluster.** After a failure, the cluster copies data again automatically to keep 2 copies of every key.
   It hands keys back when the node returns, and each node saves **snapshots to disk** so it reloads its data after a crash.
2. **Built-in load tester with live charts.** Multi-threaded clients run a PUT/GET mix or an *atomic
   INCR counter race*. The tester shows throughput and latency (avg/p95) charts, how many requests each node served, and an automatic
   **lost-update check**.
3. **Live consistent-hash ring visualisation and key lookup.** The ring is drawn with each node's ownership,
   the keys, and the primary and backup of any key typed in. Dead nodes turn grey.
4. **Client auto-failover and request-path view.** If a client's entry node dies, the client reconnects to another node by itself.
   Each response shows the path the request took (`You → entry → primary → replicas ✓`).

## 6. Screenshots

| | |
|---|---|
| ![Client operations](screenshots/client_ops.png) Client: PUT forwarded from node2 to primary node1 and replicated to node2 | ![Load test](screenshots/client_load.png) Client: load test (8 threads, ~3,000 ops/s, 0 errors) |
| ![Dashboard](screenshots/dash_placement.png) Dashboard: 4 nodes alive, every key's primary and backup | ![Event log](screenshots/dash_log.png) Dashboard: merged timestamped log of all nodes |
| ![After crash](screenshots/fo_placement.png) node1 crashed: detected as DOWN, keys being re-replicated | ![Ring](screenshots/fo_ring.png) Hash ring with node1 down: student:1001 now primary node2, backup node4 |
| ![Failover read](screenshots/fo_client.png) Client reads student:1001 from the backup while the primary is down | |

_(Add photos of the multi-computer demo here.)_

## 7. Testing with Multiple Clients

**Automated test** – `python tests/test_cluster.py` starts 4 node processes and runs:

```
[PASS] all 4 nodes up and see each other via heartbeats
[PASS] 600 concurrent PUTs succeeded  (4 clients through 4 different nodes)
[PASS] all 600 keys readable from any node with correct value
[PASS] every key stored on exactly primary+backup with identical versions
[PASS] counter == 800 (no lost updates)      (8 threads x 100 INCR)
[PASS] counter replicas consistent
[PASS] heartbeat failure detector noticed node1 is dead
[PASS] GET user:0:7 served by backup node2 after primary crashed
[PASS] PUT during failure succeeds on the backup
[PASS] all 273 keys that lived on node1 still readable
[PASS] re-replication restored 2 copies of every key while node is down
[PASS] node1 rejoined the cluster
[PASS] recovered primary serves the value written during its downtime
[PASS] hand-off copies cleaned up: every key back on its home primary+backup
[PASS] DELETE propagates (key gone when read through another node)
15/15 checks passed
```

**Manual test with GUIs**

| # | Scenario | Expected | Result |
|---|---|---|---|
| 1 | 3 client windows PUT/GET the same keys through different nodes | same value from every node | ✔ |
| 2 | Load test, 8 threads × 1500 ops, spread over all nodes | 0 errors, requests served by all nodes | ✔ |
| 3 | Counter race from 2 clients at the same time | final counter = total INCRs | ✔ |
| 4 | Crash a node during a load test | clients fail over, 0 data loss, dashboard shows FAILOVER | ✔ |
| 5 | Restart the crashed node | node loads snapshot, syncs, gets keys back | ✔ |
| 6 | Nodes on 2–3 different PCs (LAN) | same behaviour as above | _(fill in)_ |

## 8. Contribution of Each Member

| Member | Contribution |
|---|---|
| _Name 1_ | _e.g. storage node, replication, consistency_ |
| _Name 2_ | _e.g. hashing, heartbeats, failover/recovery_ |
| _Name 3_ | _e.g. client GUI, dashboard, testing, report_ |

## 9. Conclusion

The system meets every requirement. At least three storage nodes run as separate TCP servers, and keys are
spread with consistent hashing and copied to a backup. Writes go through each key's primary under a
per-key lock, which keeps replicas consistent. Heartbeats detect failures, and backups serve requests
while the primary is down. Every node is multithreaded, and all operations are logged with timestamps. The
GUIs show where every key and replica lives and let you trigger failures live. The project covers
partitioning, replication, consistency, fault tolerance and concurrent programming in one working system.
