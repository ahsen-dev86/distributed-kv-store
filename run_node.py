"""
Start one storage node.

    python run_node.py --id node1
    python run_node.py --id node2 --config cluster.json
"""
import argparse
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

from kvstore.node import StorageNode  # noqa: E402


def main():
    ap = argparse.ArgumentParser(description="Distributed KV store - storage node")
    ap.add_argument("--id", required=True, help="node id from cluster.json, e.g. node1")
    ap.add_argument("--config", default=os.path.join(HERE, "cluster.json"))
    ap.add_argument("--data-dir", default=os.path.join(HERE, "data"))
    ap.add_argument("--log-dir", default=os.path.join(HERE, "logs"))
    ap.add_argument("--bind", default="0.0.0.0", help="interface to listen on")
    ap.add_argument("--quiet", action="store_true", help="do not echo the log to the console")
    args = ap.parse_args()

    with open(args.config, "r", encoding="utf-8") as f:
        config = json.load(f)

    if os.name == "nt":
        os.system(f"title KV Storage Node - {args.id}")

    node = StorageNode(args.id, config, data_dir=args.data_dir, log_dir=args.log_dir,
                       echo=not args.quiet, bind_host=args.bind)
    try:
        node.start()
    except OSError as exc:
        print(f"Could not start {args.id}: {exc}. Is it already running?")
        sys.exit(2)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        node.stop()


if __name__ == "__main__":
    main()
