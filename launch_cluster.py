"""
One-click demo launcher (single computer).

    python launch_cluster.py                 # all nodes + dashboard + 3 clients
    python launch_cluster.py --clients 5
    python launch_cluster.py --nodes node1 node2 node3 --no-dashboard

Every node opens in its own console window so its live log is visible.
For a multi-computer demo, run `python run_node.py --id <id>` on each machine
instead (see README).
"""
import argparse
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from kvstore.client_lib import load_config  # noqa: E402


def spawn(args, console):
    kw = {"cwd": HERE}
    if os.name == "nt":
        kw["creationflags"] = subprocess.CREATE_NEW_CONSOLE if console else subprocess.CREATE_NO_WINDOW
    else:
        kw["start_new_session"] = True
    return subprocess.Popen([sys.executable] + args, **kw)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=os.path.join(HERE, "cluster.json"))
    ap.add_argument("--nodes", nargs="*", help="node ids to start (default: all)")
    ap.add_argument("--clients", type=int, default=3)
    ap.add_argument("--no-dashboard", action="store_true")
    args = ap.parse_args()
    cfg = load_config(args.config)
    ids = args.nodes or [n["id"] for n in cfg["nodes"]]

    for nid in ids:
        print(f"starting {nid}")
        spawn([os.path.join(HERE, "run_node.py"), "--id", nid, "--config", args.config], console=True)
    time.sleep(2.5)
    if not args.no_dashboard:
        print("starting dashboard")
        spawn([os.path.join(HERE, "dashboard.py"), "--config", args.config], console=False)
    all_ids = [n["id"] for n in cfg["nodes"]]
    for i in range(args.clients):
        name = f"Client {chr(65 + i)}"
        print(f"starting {name} -> {all_ids[i % len(all_ids)]}")
        spawn([os.path.join(HERE, "client_gui.py"), "--node", all_ids[i % len(all_ids)],
               "--name", name, "--config", args.config], console=False)
    print("done - close the node console windows (or use Crash in the dashboard) to stop nodes")


if __name__ == "__main__":
    main()
