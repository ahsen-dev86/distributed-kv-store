"""
Consistent hashing with virtual nodes (data partitioning).

Each physical node is placed on a 32-bit ring many times ("virtual nodes") so
that keys spread evenly.  A key is hashed onto the ring and we walk clockwise:
the first distinct node we meet is the key's PRIMARY, the next ones are its
BACKUPS.  When a node is down we simply skip it, so the next node clockwise
takes over its keys automatically.
"""
import bisect
import hashlib

RING_SIZE = 2 ** 32


def ring_hash(text):
    return int(hashlib.md5(text.encode("utf-8")).hexdigest()[:8], 16)


class HashRing:
    def __init__(self, node_ids, virtual_nodes=40):
        self.node_ids = list(node_ids)
        self.virtual_nodes = virtual_nodes
        points = []
        for nid in self.node_ids:
            for i in range(virtual_nodes):
                points.append((ring_hash(f"{nid}#vn{i}"), nid))
        points.sort()
        self.points = points                       # [(position, node_id)]
        self._positions = [p for p, _ in points]

    def preference_list(self, key):
        """All nodes in clockwise order starting at the key's position."""
        if not self.points:
            return []
        start = bisect.bisect_right(self._positions, ring_hash(key)) % len(self.points)
        order, seen = [], set()
        for i in range(len(self.points)):
            nid = self.points[(start + i) % len(self.points)][1]
            if nid not in seen:
                seen.add(nid)
                order.append(nid)
                if len(order) == len(self.node_ids):
                    break
        return order

    def home_replicas(self, key, rf):
        """Where the key lives when every node is healthy: [primary, backup, ...]."""
        return self.preference_list(key)[:rf]

    def effective_replicas(self, key, rf, alive):
        """Where the key lives right now: the first `rf` ALIVE nodes clockwise."""
        return [n for n in self.preference_list(key) if n in alive][:rf]

    def ownership_share(self):
        """Fraction of the ring each node is primary for (for the dashboard)."""
        share = {n: 0 for n in self.node_ids}
        if not self.points:
            return share
        for i, (pos, nid) in enumerate(self.points):
            prev = self.points[i - 1][0] if i else self.points[-1][0] - RING_SIZE
            share[nid] += pos - prev
        return {n: v / RING_SIZE for n, v in share.items()}
