"""
Cluster Dashboard (GUI) - live view of every storage node.

    python dashboard.py

Shows node health (from heartbeats), which keys live on which node and where
their replicas are, the consistent-hash ring, live throughput and the merged
timestamped operation log of all nodes.  Nodes can be started / crashed from
here to demonstrate failover.  A background poller thread collects STATUS from
all nodes in parallel; the Tk thread only draws.
"""
import argparse
import bisect
import collections
import math
import os
import queue
import socket
import subprocess
import sys
import threading
import time
import tkinter as tk
from concurrent.futures import ThreadPoolExecutor
from tkinter import filedialog, messagebox, ttk

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

from kvstore import ui                                    # noqa: E402
from kvstore.client_lib import load_config                # noqa: E402
from kvstore.hashring import RING_SIZE, HashRing, ring_hash  # noqa: E402
from kvstore.protocol import ConnectionPool               # noqa: E402
from kvstore.ui import (ACCENT, AMBER, BG, BORDER, FONT, GREEN, MONO, MUTED, PANEL,  # noqa: E402
                        PANEL2, PURPLE, RED, TEXT, Card, LineChart, Pill)

LOCAL_HOSTS = {"127.0.0.1", "localhost", "0.0.0.0"}
try:
    LOCAL_HOSTS.add(socket.gethostbyname(socket.gethostname()))
except OSError:
    pass

ROLE_TEXT = {"P": "★ PRIMARY", "B": "● BACKUP", "H": "◌ HANDOFF"}
LEVEL_COLORS = {"WARN": AMBER, "ERROR": RED}
CATEGORIES = ["All", "CLIENT", "ROUTE", "REPL", "HB", "FAIL", "SYNC", "SYS", "ERROR"]


class Dashboard:
    def __init__(self, root, config, config_path):
        self.root = root
        self.config = config
        self.config_path = config_path
        self.nodes = config["nodes"]
        self.ids = [n["id"] for n in self.nodes]
        self.color = {nid: ui.node_color(i) for i, nid in enumerate(self.ids)}
        self.rf = max(1, min(int(config.get("replication_factor", 2)), len(self.ids)))
        self.ring = HashRing(self.ids, int(config.get("virtual_nodes", 40)))

        self.status = {nid: None for nid in self.ids}
        self.keys = {}                       # key -> {node: (value, version, deleted)}
        self.alive = set()
        self.logs = collections.deque(maxlen=5000)
        self.ops_hist = {nid: collections.deque([0] * 60, maxlen=60) for nid in self.ids}
        self.keys_hist = {nid: collections.deque([0] * 60, maxlen=60) for nid in self.ids}
        self.prev_ops = {}
        self.q = queue.Queue()
        self.ring_dirty = True
        self.lookup_key = None
        self.ring_sig = None

        root.title("KV Store - Cluster Dashboard")
        root.geometry("1360x880")
        root.minsize(1150, 760)
        ui.apply_theme(root)
        self._build()

        self.pool = ConnectionPool(timeout=1.5, max_idle=2)
        self.poll_pool = ThreadPoolExecutor(max_workers=len(self.ids), thread_name_prefix="poll")
        self._stop = threading.Event()
        threading.Thread(target=self._poller, daemon=True, name="poller").start()
        root.after(100, self._drain)
        root.protocol("WM_DELETE_WINDOW", self._close)

    def _close(self):
        self._stop.set()
        self.root.destroy()

    # =========================================================== background poller
    def _poller(self):
        seq = {nid: 0 for nid in self.ids}
        pids = {nid: None for nid in self.ids}

        def fetch(node):
            try:
                return self.pool.call(node["host"], int(node["port"]),
                                      {"op": "STATUS", "include_keys": True, "log_seq": seq[node["id"]]},
                                      timeout=2.0)
            except Exception:
                return None

        while not self._stop.is_set():
            t0 = time.time()
            results = dict(zip(self.ids, self.poll_pool.map(fetch, self.nodes)))
            for nid, st in results.items():
                if st:
                    if pids[nid] is not None and pids[nid] != st.get("pid"):
                        # node was restarted: its log sequence starts again from 0
                        pids[nid] = st.get("pid")
                        seq[nid] = 0
                        continue
                    pids[nid] = st.get("pid")
                    seq[nid] = max(seq[nid], st.get("log_seq", 0))
            self.q.put(results)
            self._stop.wait(max(0.2, 1.0 - (time.time() - t0)))

    def _drain(self):
        latest = None
        try:
            while True:
                latest = self.q.get_nowait()
                self._absorb_logs(latest)
        except queue.Empty:
            pass
        if latest is not None:
            self._apply(latest)
        self.root.after(250, self._drain)

    def _absorb_logs(self, results):
        new = []
        for st in results.values():
            if st:
                new.extend(st.get("logs", []))
        new.sort(key=lambda r: r["t"])
        self.logs.extend(new)
        self._append_logs(new)

    # ================================================================== layout
    def _build(self):
        header = tk.Frame(self.root, bg=BG)
        header.pack(fill="x", padx=18, pady=(14, 8))
        tk.Label(header, text="◆", fg=ACCENT, bg=BG, font=(FONT, 22)).pack(side="left")
        t = tk.Frame(header, bg=BG)
        t.pack(side="left", padx=8)
        tk.Label(t, text="Distributed KV Store  ·  Cluster Dashboard", fg=TEXT, bg=BG,
                 font=(FONT, 16, "bold")).pack(anchor="w")
        tk.Label(t, text=f"{len(self.ids)} storage nodes  ·  replication factor {self.rf}  ·  consistent hashing "
                         f"({self.ring.virtual_nodes} virtual nodes each)  ·  TCP + thread pools",
                 fg=MUTED, bg=BG, font=(FONT, 10)).pack(anchor="w")
        right = tk.Frame(header, bg=BG)
        right.pack(side="right")
        ttk.Button(right, text="＋ Open client", style="Purple.TButton", command=self.open_client).pack(side="right", padx=4)
        ttk.Button(right, text="▶ Start all local nodes", style="Green.TButton",
                   command=self.start_all).pack(side="right", padx=4)
        self.sum_pills = {}
        for name in ("ops", "keys", "alive"):
            p = Pill(right, "", PANEL2)
            p.configure(fg=TEXT)
            p.pack(side="right", padx=4)
            self.sum_pills[name] = p

        cards = tk.Frame(self.root, bg=BG)
        cards.pack(fill="x", padx=18)
        self.node_cards = {}
        for i, nid in enumerate(self.ids):
            cards.columnconfigure(i, weight=1, uniform="n")
            self.node_cards[nid] = self._node_card(cards, i, self.nodes[i])

        nb = ttk.Notebook(self.root)
        nb.pack(fill="both", expand=True, padx=18, pady=(10, 16))
        tabs = {}
        for name in ("Key Placement", "Hash Ring", "Live Metrics", "Event Log"):
            tabs[name] = tk.Frame(nb, bg=BG)
            nb.add(tabs[name], text=f"  {name}  ")
        self.nb = nb
        self._build_placement(tabs["Key Placement"])
        self._build_ring(tabs["Hash Ring"])
        self._build_metrics(tabs["Live Metrics"])
        self._build_logs(tabs["Event Log"])
        nb.bind("<<NotebookTabChanged>>", lambda e: setattr(self, "ring_dirty", True))

    def _node_card(self, parent, col, node):
        nid = node["id"]
        color = self.color[nid]
        f = tk.Frame(parent, bg=PANEL, highlightthickness=1, highlightbackground=BORDER)
        f.grid(row=0, column=col, sticky="nsew", padx=(0 if col == 0 else 8, 0))
        tk.Frame(f, bg=color, height=4).pack(fill="x")
        top = tk.Frame(f, bg=PANEL)
        top.pack(fill="x", padx=12, pady=(10, 0))
        tk.Label(top, text="●", fg=color, bg=PANEL, font=(FONT, 14)).pack(side="left")
        tk.Label(top, text=nid, fg=TEXT, bg=PANEL, font=(FONT, 13, "bold")).pack(side="left", padx=4)
        pill = Pill(top, "UNKNOWN", MUTED)
        pill.pack(side="right")
        tk.Label(f, text=f"{node['host']}:{node['port']}", fg=MUTED, bg=PANEL, font=(MONO, 9)).pack(anchor="w", padx=12)
        grid = tk.Frame(f, bg=PANEL)
        grid.pack(fill="x", padx=12, pady=6)
        vals = {}
        for i, label in enumerate(("Keys", "Primary / Backup", "Ops/s", "Connections", "Threads", "Uptime")):
            r, c = divmod(i, 2)
            cell = tk.Frame(grid, bg=PANEL)
            cell.grid(row=r, column=c, sticky="w", pady=2)
            grid.columnconfigure(c, weight=1)
            tk.Label(cell, text=label.upper(), fg=MUTED, bg=PANEL, font=(FONT, 7, "bold")).pack(anchor="w")
            v = tk.Label(cell, text="—", fg=TEXT, bg=PANEL, font=(FONT, 11, "bold"))
            v.pack(anchor="w")
            vals[label] = v
        view = tk.Label(f, text="sees: —", fg=MUTED, bg=PANEL, font=(FONT, 8), anchor="w")
        view.pack(fill="x", padx=12)
        btns = tk.Frame(f, bg=PANEL)
        btns.pack(fill="x", padx=12, pady=(6, 12))
        start = ttk.Button(btns, text="Start", style="Green.TButton", command=lambda: self.start_node(nid))
        start.pack(side="left", fill="x", expand=True, padx=(0, 4))
        crash = ttk.Button(btns, text="Crash", style="Danger.TButton", command=lambda: self.crash_node(nid))
        crash.pack(side="left", fill="x", expand=True)
        return {"pill": pill, "vals": vals, "view": view, "start": start, "crash": crash}

    def _build_placement(self, tab):
        bar = tk.Frame(tab, bg=BG)
        bar.pack(fill="x", pady=(10, 6))
        tk.Label(bar, text="Filter", fg=MUTED, bg=BG).pack(side="left")
        self.filter_var = tk.StringVar()
        e = ttk.Entry(bar, textvariable=self.filter_var, width=28)
        e.pack(side="left", padx=6)
        self.filter_var.trace_add("write", lambda *a: self._refresh_placement(force=True))
        self.hide_bench = tk.BooleanVar(value=True)
        ttk.Checkbutton(bar, text="Hide load-test keys (bench:*)", variable=self.hide_bench, style="Bg.TCheckbutton",
                        command=lambda: self._refresh_placement(force=True)).pack(side="left", padx=10)
        legend = tk.Frame(bar, bg=BG)
        legend.pack(side="right")
        for text, color in (("★ primary", ACCENT), ("● backup", GREEN), ("◌ hand-off copy", MUTED),
                            ("failover", AMBER), ("under-replicated / syncing", RED)):
            tk.Label(legend, text=text, fg=color, bg=BG, font=(FONT, 9, "bold")).pack(side="left", padx=6)
        self.placement_info = tk.Label(tab, text="", fg=MUTED, bg=BG, font=(FONT, 9), anchor="w")
        self.placement_info.pack(fill="x")
        cols = ["Key", "Value", "Version", "Home primary", "Home backup"] + self.ids + ["Status"]
        widths = [170, 170, 60, 95, 95] + [105] * len(self.ids) + [190]
        frame, self.ptree = ui.scrolled_tree(tab, cols, widths, height=14,
                                             anchors={**{n: "center" for n in self.ids}, "Version": "center",
                                                      "Home primary": "center", "Home backup": "center"})
        frame.pack(fill="both", expand=True)
        self.ptree.tag_configure("ok", foreground=TEXT)
        self.ptree.tag_configure("failover", foreground=AMBER)
        self.ptree.tag_configure("bad", foreground=RED)
        self.ptree.tag_configure("deleted", foreground=MUTED)
        self.prow = {}          # key -> values tuple currently shown

    def _build_ring(self, tab):
        wrap = tk.Frame(tab, bg=BG)
        wrap.pack(fill="both", expand=True, pady=10)
        self.ring_canvas = tk.Canvas(wrap, bg=PANEL, highlightthickness=1, highlightbackground=BORDER)
        self.ring_canvas.pack(side="left", fill="both", expand=True)
        self.ring_canvas.bind("<Configure>", lambda e: setattr(self, "ring_dirty", True))
        side = Card(wrap, "KEY LOOKUP")
        side.pack(side="left", fill="y", padx=(10, 0))
        b = side.body
        tk.Label(b, text="Type a key to see where it lives", bg=PANEL, fg=MUTED, font=(FONT, 9)).pack(anchor="w")
        self.lookup_var = tk.StringVar(value="student:1001")
        le = ttk.Entry(b, textvariable=self.lookup_var, width=26, font=(MONO, 10))
        le.pack(anchor="w", pady=4)
        le.bind("<Return>", lambda e: self.do_lookup())
        ttk.Button(b, text="Locate on ring", style="Accent.TButton", command=self.do_lookup).pack(anchor="w", fill="x")
        self.lookup_out = tk.Label(b, text="", bg=PANEL, fg=TEXT, font=(MONO, 9), justify="left", anchor="w")
        self.lookup_out.pack(anchor="w", pady=8, fill="x")
        tk.Label(b, text="RING OWNERSHIP", bg=PANEL, fg=MUTED, font=(FONT, 9, "bold")).pack(anchor="w", pady=(4, 4))
        share = self.ring.ownership_share()
        for nid in self.ids:
            row = tk.Frame(b, bg=PANEL)
            row.pack(fill="x", pady=1)
            tk.Label(row, text="■", fg=self.color[nid], bg=PANEL).pack(side="left")
            tk.Label(row, text=f"{nid}", fg=TEXT, bg=PANEL, font=(FONT, 9, "bold")).pack(side="left", padx=4)
            tk.Label(row, text=f"{share[nid] * 100:.1f}% of hash space", fg=MUTED, bg=PANEL,
                     font=(FONT, 9)).pack(side="right")
        tk.Label(b, text="Ring = hash space, each arc coloured by\nits owner (grey = node down). Dots = keys,\n"
                         "coloured by current primary. A key goes to\nthe first node clockwise from its hash.",
                 bg=PANEL, fg=MUTED, font=(FONT, 8), justify="left").pack(anchor="w", pady=(8, 0))

    def _build_metrics(self, tab):
        self.ops_chart = LineChart(tab, "OPERATIONS PER SECOND (per node)", "", height=260)
        self.ops_chart.pack(fill="both", expand=True, pady=(10, 8))
        self.keys_chart = LineChart(tab, "LIVE KEYS STORED (per node, primaries + replicas)", "", height=220)
        self.keys_chart.pack(fill="both", expand=True)

    def _build_logs(self, tab):
        bar = tk.Frame(tab, bg=BG)
        bar.pack(fill="x", pady=(10, 6))
        self.log_node = tk.StringVar(value="All")
        self.log_cat = tk.StringVar(value="All")
        self.log_search = tk.StringVar()
        for label, var, values in (("Node", self.log_node, ["All"] + self.ids), ("Category", self.log_cat, CATEGORIES)):
            tk.Label(bar, text=label, fg=MUTED, bg=BG).pack(side="left", padx=(0, 4))
            cb = ttk.Combobox(bar, values=values, textvariable=var, state="readonly", width=10)
            cb.pack(side="left", padx=(0, 12))
            cb.bind("<<ComboboxSelected>>", lambda e: self._rebuild_logs())
        tk.Label(bar, text="Search", fg=MUTED, bg=BG).pack(side="left", padx=(0, 4))
        se = ttk.Entry(bar, textvariable=self.log_search, width=24)
        se.pack(side="left")
        self.log_search.trace_add("write", lambda *a: self._rebuild_logs())
        self.log_pause = tk.BooleanVar(value=False)
        ttk.Checkbutton(bar, text="Pause", variable=self.log_pause, style="Bg.TCheckbutton").pack(side="left", padx=12)
        ttk.Button(bar, text="Export…", command=self.export_logs).pack(side="right")
        ttk.Button(bar, text="Clear view", command=self._clear_log_view).pack(side="right", padx=6)
        frame = tk.Frame(tab, bg=PANEL, highlightthickness=1, highlightbackground=BORDER)
        frame.pack(fill="both", expand=True)
        self.log_text = tk.Text(frame, bg=PANEL, fg=TEXT, relief="flat", font=(MONO, 9), wrap="none",
                                state="disabled", padx=8, pady=6)
        sb = ttk.Scrollbar(frame, command=self.log_text.yview)
        self.log_text.configure(yscrollcommand=sb.set)
        self.log_text.pack(side="left", fill="both", expand=True)
        sb.pack(side="right", fill="y")
        self.log_text.tag_configure("ts", foreground=MUTED)
        for nid in self.ids:
            self.log_text.tag_configure(nid, foreground=self.color[nid], font=(MONO, 9, "bold"))
        for lvl, col in LEVEL_COLORS.items():
            self.log_text.tag_configure(lvl, foreground=col)
        self.log_text.tag_configure("cat", foreground=PURPLE)
        self.log_cleared_at = 0

    # ================================================================== updates
    def _apply(self, results):
        self.status = results
        self.alive = {nid for nid, st in results.items() if st and st.get("state") == "ACTIVE"}
        # merge key lists from every node
        keys = {}
        for nid, st in results.items():
            if not st:
                continue
            for key, value, ver, deleted in st.get("keys", []):
                keys.setdefault(key, {})[nid] = (value, ver, deleted)
        self.keys = keys
        now = time.time()
        total_rate = 0
        for nid in self.ids:
            st = results[nid]
            rate = 0.0
            if st:
                total = st["stats"].get("total_ops", 0)
                prev = self.prev_ops.get(nid)
                if prev and total >= prev[1] and now > prev[0]:
                    rate = (total - prev[1]) / (now - prev[0])
                self.prev_ops[nid] = (now, total)
            else:
                self.prev_ops.pop(nid, None)
            total_rate += rate
            self.ops_hist[nid].append(rate)
            self.keys_hist[nid].append(st["key_count"] if st else 0)
            self._update_card(nid, st, rate)
        live_keys = sum(1 for k, h in keys.items() if any(not d for _, _, d in h.values()))
        self.sum_pills["alive"].set(f"{len(self.alive)}/{len(self.ids)} nodes alive",
                                    GREEN if len(self.alive) == len(self.ids) else (AMBER if self.alive else RED))
        self.sum_pills["keys"].set(f"{live_keys:,} keys", PANEL2)
        self.sum_pills["ops"].set(f"{total_rate:,.0f} ops/s", PANEL2)
        for p in ("keys", "ops"):
            self.sum_pills[p].configure(fg=TEXT)

        self._refresh_placement()
        sig = (frozenset(self.alive), len(keys))
        if sig != self.ring_sig:
            self.ring_sig = sig
            self.ring_dirty = True
        if self.ring_dirty and self.nb.index("current") == 1:
            self._draw_ring()
        if self.nb.index("current") == 2:
            for nid in self.ids:
                self.ops_chart.set_series(nid, self.color[nid], self.ops_hist[nid])
                self.keys_chart.set_series(nid, self.color[nid], self.keys_hist[nid])
            self.ops_chart.redraw()
            self.keys_chart.redraw()

    def _update_card(self, nid, st, rate):
        card = self.node_cards[nid]
        v = card["vals"]
        if not st:
            card["pill"].set("DOWN", RED)
            for k in v:
                v[k].configure(text="—", fg=MUTED)
            card["view"].configure(text="no response to STATUS / heartbeat")
            card["start"].configure(state="normal")
            card["crash"].configure(state="disabled")
            return
        state = st["state"]
        card["pill"].set(state if state != "ACTIVE" else "ALIVE", GREEN if state == "ACTIVE" else AMBER)
        prim = back = 0
        for key, holders in self.keys.items():
            if nid in holders and not holders[nid][2]:
                eff = self.ring.effective_replicas(key, self.rf, self.alive or {nid})
                if eff and eff[0] == nid:
                    prim += 1
                elif nid in eff:
                    back += 1
        up = int(st["uptime"])
        v["Keys"].configure(text=f"{st['key_count']:,}", fg=TEXT)
        v["Primary / Backup"].configure(text=f"{prim:,} / {back:,}", fg=TEXT)
        v["Ops/s"].configure(text=f"{rate:,.0f}", fg=GREEN if rate > 0 else TEXT)
        v["Connections"].configure(text=str(st["active_conns"]), fg=TEXT)
        v["Threads"].configure(text=str(st["threads"]), fg=TEXT)
        v["Uptime"].configure(text=f"{up // 60}m {up % 60:02d}s", fg=TEXT)
        card["view"].configure(text="sees alive: " + ", ".join(st["alive_view"]))
        card["start"].configure(state="disabled")
        card["crash"].configure(state="normal")

    def _row_for(self, key, holders):
        home = self.ring.home_replicas(key, self.rf)
        alive = self.alive
        eff = self.ring.effective_replicas(key, self.rf, alive) if alive else []
        best = max(holders.values(), key=lambda h: tuple(h[1]))
        value, version, deleted = best
        roles = []
        live_holders = []
        for nid in self.ids:
            if nid in holders:
                if nid not in alive:
                    roles.append("✖ (down)")
                    continue
                live_holders.append(nid)
                r = "P" if eff and eff[0] == nid else ("B" if nid in eff else "H")
                stale = tuple(holders[nid][1]) != tuple(version)
                roles.append(ROLE_TEXT[r] + (" (old)" if stale else ""))
            else:
                roles.append("")
        in_sync = all(tuple(holders[n][1]) == tuple(version) for n in eff if n in holders)
        missing = [n for n in eff if n not in holders]
        if deleted:
            status, tag = "deleted (tombstone)", "deleted"
        elif missing or not in_sync:
            status, tag = f"syncing → {', '.join(missing) or 'stale copy'}", "bad"
        elif len(eff) < self.rf:
            status, tag = f"UNDER-REPLICATED ({len(eff)}/{self.rf})", "bad"
        elif eff and eff[0] != home[0]:
            status, tag = f"FAILOVER: {eff[0]} serves for {home[0]}", "failover"
        elif any(r.startswith("◌") for r in roles):
            status, tag = "OK (hand-off pending)", "failover"
        else:
            status, tag = f"OK · {len(eff)} replicas in sync", "ok"
        vals = (key, "" if value is None else value, f"v{version[0]}", home[0], ", ".join(home[1:])) \
            + tuple(roles) + (status,)
        return vals, tag

    def _refresh_placement(self, force=False):
        flt = self.filter_var.get().strip().lower()
        hide = self.hide_bench.get()
        keys = sorted(k for k in self.keys
                      if (not hide or not k.startswith("bench:")) and (not flt or flt in k.lower()))
        shown = keys[:1500]
        rows = {}
        for k in shown:
            rows[k] = self._row_for(k, self.keys[k])
        tree = self.ptree
        if force or set(rows) != set(self.prow):
            for iid in set(self.prow) - set(rows):
                tree.delete(iid)
            for i, k in enumerate(shown):
                vals, tag = rows[k]
                if k in self.prow:
                    tree.move(k, "", i)
                else:
                    tree.insert("", i, iid=k, values=vals, tags=(tag,))
                    self.prow[k] = None
            self.prow = {k: self.prow.get(k) for k in shown}
        for k, (vals, tag) in rows.items():
            if self.prow.get(k) != (vals, tag):
                tree.item(k, values=vals, tags=(tag,))
                self.prow[k] = (vals, tag)
        total = len(self.keys)
        self.placement_info.configure(text=f"Showing {len(shown)} of {len(keys)} matching keys "
                                           f"({total} keys incl. tombstones across the cluster). "
                                           f"Columns {', '.join(self.ids)} show the role each node plays for the key.")

    # ------------------------------------------------------------------ ring
    def _angle(self, pos):
        return 2 * math.pi * pos / RING_SIZE - math.pi / 2

    def _draw_ring(self):
        self.ring_dirty = False
        c = self.ring_canvas
        c.delete("all")
        w, h = c.winfo_width(), c.winfo_height()
        if w < 100 or h < 100:
            return
        cx, cy = w / 2, h / 2
        R = min(w, h) / 2 - 60
        pts = self.ring.points
        # ownership arcs: the arc (prev, pos] belongs to the node at pos
        for i, (pos, nid) in enumerate(pts):
            prev = pts[i - 1][0] if i else pts[-1][0] - RING_SIZE
            a0, a1 = self._angle(prev), self._angle(pos)
            steps = max(2, int((a1 - a0) / 0.03))
            line = []
            for s in range(steps + 1):
                a = a0 + (a1 - a0) * s / steps
                line += [cx + R * math.cos(a), cy + R * math.sin(a)]
            col = self.color[nid] if nid in self.alive else "#3a465c"
            c.create_line(*line, fill=col, width=14, capstyle="butt")
        for pos, nid in pts:
            a = self._angle(pos)
            col = self.color[nid] if nid in self.alive else "#3a465c"
            c.create_line(cx + (R + 9) * math.cos(a), cy + (R + 9) * math.sin(a),
                          cx + (R + 16) * math.cos(a), cy + (R + 16) * math.sin(a), fill=col, width=2)
        # keys
        keys = [k for k, hs in self.keys.items() if any(not d for _, _, d in hs.values())]
        keys.sort(key=lambda k: k.startswith("bench:"))
        for k in keys[:600]:
            a = self._angle(ring_hash(k))
            eff = self.ring.effective_replicas(k, self.rf, self.alive) if self.alive else []
            col = self.color[eff[0]] if eff else MUTED
            r = R - 22 - (ring_hash(k + "#") % 30)
            x, y = cx + r * math.cos(a), cy + r * math.sin(a)
            c.create_oval(x - 3, y - 3, x + 3, y + 3, fill=col, outline="")
        c.create_text(cx, cy - 18, text="Consistent Hash Ring", fill=TEXT, font=(FONT, 14, "bold"))
        c.create_text(cx, cy + 6, text=f"{len(keys)} keys  ·  {len(pts)} virtual nodes", fill=MUTED, font=(FONT, 10))
        c.create_text(cx, cy + 26, text=f"alive: {', '.join(sorted(self.alive)) or 'none'}", fill=MUTED, font=(FONT, 9))
        c.create_text(cx, cy - R - 32, text="0", fill=MUTED, font=(FONT, 8))
        if self.lookup_key:
            self._draw_lookup(c, cx, cy, R)

    def _draw_lookup(self, c, cx, cy, R):
        key = self.lookup_key
        hv = ring_hash(key)
        a = self._angle(hv)
        kx, ky = cx + (R - 8) * math.cos(a), cy + (R - 8) * math.sin(a)
        c.create_line(cx + 0.45 * R * math.cos(a), cy + 0.45 * R * math.sin(a), kx, ky, fill=TEXT, width=2,
                      dash=(5, 3), arrow="last")
        c.create_oval(kx - 5, ky - 5, kx + 5, ky + 5, fill=TEXT, outline="")
        # walk clockwise to the owning virtual nodes and ring them
        eff = self.ring.effective_replicas(key, self.rf, self.alive) if self.alive else []
        positions = [p for p, _ in self.ring.points]
        idx = bisect.bisect_right(positions, hv)
        marked = []
        for i in range(len(self.ring.points)):
            pos, nid = self.ring.points[(idx + i) % len(self.ring.points)]
            if nid in eff and nid not in marked:
                marked.append(nid)
                pa = self._angle(pos)
                x, y = cx + R * math.cos(pa), cy + R * math.sin(pa)
                c.create_oval(x - 10, y - 10, x + 10, y + 10, outline=self.color[nid], width=3)
            if len(marked) == len(eff):
                break
        # callout box next to the key position, lines stacked so they never overlap
        lines = [(f"key '{key}'", TEXT)] + [(("PRIMARY  " if i == 0 else "BACKUP   ") + n, self.color[n])
                                           for i, n in enumerate(marked)]
        right = math.cos(a) >= 0
        bx = cx + (R + 34) * math.cos(a) + (0 if right else -170)
        by = cy + (R + 34) * math.sin(a) - 10 * len(lines)
        bx = min(max(bx, 6), cx * 2 - 176)
        by = min(max(by, 6), cy * 2 - 20 * len(lines) - 10)
        c.create_rectangle(bx, by, bx + 170, by + 20 * len(lines) + 8, fill=PANEL2, outline=BORDER)
        for i, (text, col) in enumerate(lines):
            c.create_text(bx + 10, by + 14 + 20 * i, text=text, anchor="w", fill=col, font=(FONT, 9, "bold"))

    def do_lookup(self):
        key = self.lookup_var.get().strip()
        if not key:
            return
        self.lookup_key = key
        hv = ring_hash(key)
        pref = self.ring.preference_list(key)
        home = pref[:self.rf]
        eff = self.ring.effective_replicas(key, self.rf, self.alive) if self.alive else []
        holders = self.keys.get(key, {})
        stored = ", ".join(f"{n} (v{v[1][0]})" for n, v in holders.items()) or "not stored yet"
        self.lookup_out.configure(text=(
            f"hash      {hv:,}  ({100 * hv / RING_SIZE:.1f}%)\n"
            f"clockwise {' → '.join(pref)}\n"
            f"home      P={home[0]}  B={', '.join(home[1:])}\n"
            f"now       P={eff[0] if eff else '-'}  B={', '.join(eff[1:]) or '-'}\n"
            f"stored on {stored}"))
        self._draw_ring()

    # ------------------------------------------------------------------ logs
    def _log_match(self, r):
        n, cat, s = self.log_node.get(), self.log_cat.get(), self.log_search.get().strip().lower()
        if n != "All" and r["node"] != n:
            return False
        if cat != "All" and r["cat"] != cat:
            return False
        if s and s not in r["msg"].lower():
            return False
        return r["t"] >= self.log_cleared_at

    def _append_logs(self, recs, rebuild=False):
        if self.log_pause.get() and not rebuild:
            return
        recs = [r for r in recs if self._log_match(r)]
        if not recs:
            return
        t = self.log_text
        at_bottom = t.yview()[1] > 0.98
        t.configure(state="normal")
        for r in recs:
            t.insert("end", f"{r['ts']}  ", "ts")
            t.insert("end", f"{r['node']:<6} ", r["node"])
            t.insert("end", f"{r['cat']:<6} ", "cat")
            t.insert("end", r["msg"] + "\n", r["level"] if r["level"] in LEVEL_COLORS else ())
        lines = int(t.index("end-1c").split(".")[0])
        if lines > 4000:
            t.delete("1.0", f"{lines - 4000}.0")
        t.configure(state="disabled")
        if at_bottom or rebuild:
            t.see("end")

    def _rebuild_logs(self):
        self.log_text.configure(state="normal")
        self.log_text.delete("1.0", "end")
        self.log_text.configure(state="disabled")
        self._append_logs(list(self.logs), rebuild=True)

    def _clear_log_view(self):
        self.log_cleared_at = time.time()
        self._rebuild_logs()

    def export_logs(self):
        path = filedialog.asksaveasfilename(defaultextension=".log", initialfile="cluster_log.log",
                                            filetypes=[("Log files", "*.log"), ("Text", "*.txt")])
        if not path:
            return
        with open(path, "w", encoding="utf-8") as f:
            for r in self.logs:
                f.write(f"[{r['ts']}] [{r['node']}] {r['level']:<5} {r['cat']:<6} {r['msg']}\n")
        messagebox.showinfo("Export", f"Saved {len(self.logs)} log lines to\n{path}")

    # ------------------------------------------------------------------ control
    def _spawn(self, args, console=True):
        kw = {}
        if os.name == "nt":
            kw["creationflags"] = subprocess.CREATE_NEW_CONSOLE if console else subprocess.CREATE_NO_WINDOW
        else:
            kw["start_new_session"] = True
        subprocess.Popen([sys.executable] + args, cwd=HERE, **kw)

    def start_node(self, nid):
        node = next(n for n in self.nodes if n["id"] == nid)
        if node["host"] not in LOCAL_HOSTS:
            messagebox.showinfo("Remote node", f"{nid} runs on {node['host']}.\nStart it on that machine with:\n\n"
                                               f"python run_node.py --id {nid}")
            return
        self._spawn([os.path.join(HERE, "run_node.py"), "--id", nid, "--config", self.config_path])
        self.node_cards[nid]["pill"].set("STARTING", AMBER)
        self.node_cards[nid]["start"].configure(state="disabled")

    def start_all(self):
        for nid in self.ids:
            if not self.status.get(nid):
                node = next(n for n in self.nodes if n["id"] == nid)
                if node["host"] in LOCAL_HOSTS:
                    self.start_node(nid)

    def crash_node(self, nid):
        node = next(n for n in self.nodes if n["id"] == nid)
        self.node_cards[nid]["pill"].set("CRASHING", RED)

        def go():
            try:
                self.pool.call(node["host"], int(node["port"]), {"op": "ADMIN_CRASH", "by": "dashboard"}, timeout=2)
            except Exception:
                pass
        threading.Thread(target=go, daemon=True).start()

    def open_client(self):
        self._client_n = getattr(self, "_client_n", 0) + 1
        nid = self.ids[(self._client_n - 1) % len(self.ids)]
        self._spawn([os.path.join(HERE, "client_gui.py"), "--node", nid, "--name",
                     f"Client {chr(64 + self._client_n)}", "--config", self.config_path], console=False)


def main():
    ap = argparse.ArgumentParser(description="KV store cluster dashboard")
    ap.add_argument("--config", default=os.path.join(HERE, "cluster.json"))
    args = ap.parse_args()
    config = load_config(args.config)
    root = tk.Tk()
    Dashboard(root, config, os.path.abspath(args.config))
    root.mainloop()


if __name__ == "__main__":
    main()
