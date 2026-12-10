# Distributed Key-Value Store with Replication

A distributed storage system written in **Python 3** (standard library only: `socket`, `threading`,
`concurrent.futures`, `tkinter`). Keys are split across storage nodes with **consistent hashing**.
Each key is copied to a **backup** node, nodes watch each other with **heartbeats**, and when a node
crashes its backup takes over automatically.

| Program | What it is |
|---|---|
| `run_node.py` | One storage node (TCP server with a thread pool). Run one per node. |
| `client_gui.py` | Client app: PUT / GET / DELETE / INCR, request-path view, load tester. Run several at once. |
| `dashboard.py` | Cluster dashboard: node health, key placement and replicas, hash ring, live charts, merged log, crash/start buttons. |
| `launch_cluster.py` | Starts all nodes, the dashboard and 3 clients on one PC with a single command. |
| `tests/test_cluster.py` | Automated end-to-end test (concurrency, replication, failover, recovery). |

## Requirements

* Python 3.8+ (tested on 3.12, Windows 10). Tkinter is included with the standard Windows/macOS installers.
  On Linux, install it with `sudo apt install python3-tk`.
* No `pip install` needed.

## Quick start (one computer)

```powershell
cd DistributedKVStore
python launch_cluster.py
```

This opens 4 node consoles (ports 5001-5004), the dashboard, and Client A/B/C.
To start the pieces by hand, open one terminal each:

```powershell
python run_node.py --id node1
python run_node.py --id node2
python run_node.py --id node3
python run_node.py --id node4
python dashboard.py
python client_gui.py --node node1 --name "Client A"
python client_gui.py --node node3 --name "Client B"
python client_gui.py --node node4 --name "Client C"
```

## Running on several computers

1. Copy the `DistributedKVStore` folder to every machine.
2. Edit `cluster.json` on **all** machines so that every node has the real LAN IP of the PC it runs on:
   ```json
   "nodes": [
     {"id": "node1", "host": "192.168.1.10", "port": 5001},
     {"id": "node2", "host": "192.168.1.11", "port": 5002},
     {"id": "node3", "host": "192.168.1.12", "port": 5003},
     {"id": "node4", "host": "192.168.1.12", "port": 5004}
   ]
   ```
3. On each PC, start the node(s) that belong to it: `python run_node.py --id node1`. Nodes listen on all interfaces (`0.0.0.0`).
4. Run `dashboard.py` and `client_gui.py` on any PC. They only need `cluster.json`.
5. Allow Python through Windows Firewall (or open TCP ports 5001-5004) when Windows asks.

## Demo script (for the viva)

1. **Start**: run `python launch_cluster.py`. The dashboard shows 4/4 nodes alive.
2. **PUT/GET from several clients**: in Client A, PUT `student:1001`. The *Request path* shows
   `You → entry node → primary → replica ✓`. In Client B, GET the same key through a different node.
3. **Placement**: on the *Key Placement* tab, every key shows its ★ primary and ● backup. The *Hash Ring*
   tab draws the ring. Type a key into *Key lookup* to see where it goes.
4. **Concurrency**: in a client, open *Load Test*, choose *Counter race (atomic INCR)*, then Start.
   8 threads hit one counter through all nodes, and the result line reports
   `expected N, cluster has N → no lost updates`.
5. **Failure**: click **Crash** on a node in the dashboard (or close its console). Within ~3.5 s the
   other nodes log `node X declared DEAD`, keys change to *FAILOVER*, and a GET in a client shows
   **SERVED BY BACKUP**. Writes keep working, and the cluster copies data again to restore 2 replicas.
   Run a load test while you crash a node to see the client auto-failover.
6. **Recovery**: click **Start** on the crashed node. It loads its disk snapshot, pulls newer data
   from its peers, becomes primary again, and the temporary copies are handed back.
7. **Logs**: the *Event Log* tab merges the timestamped logs of all nodes. They can be filtered and exported.
   Each node also writes `logs/<node>.log`.

## Configuration (`cluster.json`)

| Field | Meaning | Default |
|---|---|---|
| `replication_factor` | copies of each key (primary + backups) | 2 |
| `virtual_nodes` | points per node on the hash ring | 40 |
| `heartbeat_interval` | seconds between heartbeats | 1.0 |
| `failure_timeout` | silence before a node is declared dead | 3.5 |
| `anti_entropy_interval` | seconds between background replica syncs | 6.0 |
| `worker_threads` | size of each node's connection thread pool | 128 |

The project works with 3 or more nodes. To run exactly 3, delete `node4` from the list.

## Protocol

Newline-delimited JSON over TCP, with persistent connections.

| op | sent by | purpose |
|---|---|---|
| `PUT`, `GET`, `DELETE`, `INCR` | client → any node (forwarded node → primary) | key operations |
| `REPLICATE` | primary → backups | synchronous copy of a write |
| `HEARTBEAT` | node → node, every second | failure detection |
| `SYNC_PUSH` | node → node | anti-entropy / re-replication / hand-off |
| `SYNC_PULL` | recovering node → peers | catch up after a restart |
| `STATUS`, `ADMIN_CRASH`, `PING` | dashboard → node | monitoring and fault injection |

## Running the automated test

```powershell
python tests/test_cluster.py
```

This starts 4 nodes on ports 6101-6104 and checks 15 things: concurrent writers, replica placement and
versions, 800 concurrent INCRs with no lost updates, failure detection, reads and writes served by the
backup, re-replication, recovery and hand-off, and delete propagation.

## Project layout

```
kvstore/protocol.py    JSON-over-TCP framing + thread-safe connection pool
kvstore/hashring.py    consistent hashing with virtual nodes
kvstore/storage.py     thread-safe versioned store, per-key locks, disk snapshots
kvstore/node.py        StorageNode: routing, replication, heartbeats, failover, anti-entropy
kvstore/client_lib.py  KVClient with automatic failover
kvstore/logger.py      timestamped thread-safe logging
kvstore/ui.py          shared dark theme + chart widget
data/  logs/           created at runtime (snapshots and log files)
```

To reset all data, stop the nodes and delete the `data/` folder.
