"""
KV Store Client (GUI).  Run several of these at the same time:

    python client_gui.py --node node1 --name "Client A"
    python client_gui.py --node node3 --name "Client B"

All network work runs on background threads; results are handed to the Tk
main thread through a queue.Queue, so the window never freezes.
"""
import argparse
import datetime
import os
import queue
import random
import string
import sys
import threading
import time
import tkinter as tk
from tkinter import ttk

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

from kvstore import ui                                   # noqa: E402
from kvstore.client_lib import KVClient, load_config     # noqa: E402
from kvstore.ui import (ACCENT, AMBER, BG, BORDER, FONT, GREEN, MONO, MUTED, PANEL,  # noqa: E402
                        PANEL2, PURPLE, RED, TEXT, Card, LineChart, Pill)


def now():
    return datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]


class LoadTest:
    """Runs many client threads at once against the cluster."""

    def __init__(self, nodes, threads, ops, write_pct, keyspace, mode, spread, prefix):
        self.nodes, self.threads, self.ops = nodes, threads, ops
        self.write_pct, self.keyspace, self.mode = write_pct, keyspace, mode
        self.spread, self.prefix = spread, prefix
        self.lock = threading.Lock()          # protects every counter below
        self.done = 0
        self.errors = 0
        self.failovers = 0
        self.latencies = []
        self.window = []                      # latencies since last UI sample
        self.served = {}
        self.stop_event = threading.Event()
        self.finished = threading.Event()
        self.start_time = None
        self.counter_key = f"{prefix}:counter"

    def start(self):
        self.start_time = time.perf_counter()
        workers = [threading.Thread(target=self._worker, args=(i,), daemon=True) for i in range(self.threads)]
        for w in workers:
            w.start()

        def waiter():
            for w in workers:
                w.join()
            self.elapsed = time.perf_counter() - self.start_time
            self.finished.set()
        threading.Thread(target=waiter, daemon=True).start()

    def _on_event(self, text):
        if "FAILOVER" in text:
            with self.lock:
                self.failovers += 1

    def _worker(self, idx):
        pref = self.nodes[idx % len(self.nodes)]["id"] if self.spread else self.nodes[0]["id"]
        c = KVClient(self.nodes, f"load-{idx}", preferred=pref, timeout=10, on_event=self._on_event)
        rnd = random.Random(idx)
        try:
            for _ in range(self.ops):
                if self.stop_event.is_set():
                    break
                t0 = time.perf_counter()
                try:
                    if self.mode == "counter":
                        r = c.incr(self.counter_key)
                    else:
                        key = f"{self.prefix}:{rnd.randrange(self.keyspace)}"
                        if rnd.random() * 100 < self.write_pct:
                            r = c.put(key, "".join(rnd.choices(string.ascii_letters, k=12)))
                        else:
                            r = c.get(key)
                    ok = r.get("ok", False)
                except ConnectionError:
                    r, ok = {}, False
                lat = (time.perf_counter() - t0) * 1000
                with self.lock:
                    self.done += 1
                    if ok:
                        self.latencies.append(lat)
                        self.window.append(lat)
                        sb = r.get("served_by", "?")
                        self.served[sb] = self.served.get(sb, 0) + 1
                    else:
                        self.errors += 1
        finally:
            c.close()

    def sample(self):
        with self.lock:
            win, self.window = self.window, []
            return dict(done=self.done, errors=self.errors, failovers=self.failovers,
                        served=dict(self.served), window=win, all=list(self.latencies))


class ClientApp:
    def __init__(self, root, config, preferred, name):
        self.root = root
        self.config = config
        self.nodes = config["nodes"]
        self.name = name
        self.q = queue.Queue()                 # background thread -> UI thread
        self.client = KVClient(self.nodes, name, preferred=preferred,
                               on_event=lambda t: self.ui(self._on_client_event, t))
        self.history = 0
        self.load = None
        self.tp_hist, self.lat_hist = [], []

        root.title(f"KV Store Client - {name}")
        root.geometry("1180x800")
        root.minsize(1000, 680)
        ui.apply_theme(root)
        self._build()
        root.after(40, self._drain)
        self.connect()

    # ------------------------------------------------------------ threading glue
    def ui(self, fn, *args):
        self.q.put((fn, args))

    def _drain(self):
        try:
            while True:
                fn, args = self.q.get_nowait()
                fn(*args)
        except queue.Empty:
            pass
        self.root.after(40, self._drain)

    def background(self, work, done=None):
        def run():
            try:
                res = work()
                err = None
            except Exception as exc:
                res, err = None, exc
            if done:
                self.ui(done, res, err)
        threading.Thread(target=run, daemon=True).start()

    # ------------------------------------------------------------------- layout
    def _build(self):
        header = tk.Frame(self.root, bg=BG)
        header.pack(fill="x", padx=18, pady=(14, 6))
        tk.Label(header, text="◆", fg=ACCENT, bg=BG, font=(FONT, 20)).pack(side="left")
        titles = tk.Frame(header, bg=BG)
        titles.pack(side="left", padx=8)
        tk.Label(titles, text="Distributed KV Store", fg=TEXT, bg=BG, font=(FONT, 16, "bold")).pack(anchor="w")
        tk.Label(titles, text=f"Client  ·  {self.name}", fg=MUTED, bg=BG, font=(FONT, 10)).pack(anchor="w")

        conn = tk.Frame(header, bg=BG)
        conn.pack(side="right")
        self.status_pill = Pill(conn, "connecting…", AMBER)
        self.status_pill.pack(side="right", padx=(10, 0))
        ttk.Button(conn, text="Connect", style="Accent.TButton", command=self.connect).pack(side="right", padx=4)
        self.failover_var = tk.BooleanVar(value=True)
        ttk.Checkbutton(conn, text="Auto-failover", variable=self.failover_var, style="Bg.TCheckbutton",
                        command=self._toggle_failover).pack(side="right", padx=8)
        choices = [f"{n['id']}  ({n['host']}:{n['port']})" for n in self.nodes]
        self.node_var = tk.StringVar(value=next(c for c in choices if c.startswith(self.client.current["id"]))
                                     if self.client.current else choices[0])
        cb = ttk.Combobox(conn, values=choices, textvariable=self.node_var, state="readonly", width=24)
        cb.pack(side="right")
        cb.bind("<<ComboboxSelected>>", lambda e: self.connect())
        tk.Label(conn, text="Entry node", fg=MUTED, bg=BG, font=(FONT, 9)).pack(side="right", padx=6)

        nb = ttk.Notebook(self.root)
        nb.pack(fill="both", expand=True, padx=18, pady=(4, 16))
        self.ops_tab = tk.Frame(nb, bg=BG)
        self.load_tab = tk.Frame(nb, bg=BG)
        self.log_tab = tk.Frame(nb, bg=BG)
        nb.add(self.ops_tab, text="  Operations  ")
        nb.add(self.load_tab, text="  Load Test  ")
        nb.add(self.log_tab, text="  Activity Log  ")
        self._build_ops()
        self._build_load()
        self._build_log()

    def _build_ops(self):
        top = tk.Frame(self.ops_tab, bg=BG)
        top.pack(fill="x", pady=(12, 8))
        top.columnconfigure(0, weight=2, uniform="c")
        top.columnconfigure(1, weight=3, uniform="c")

        req = Card(top, "REQUEST")
        req.grid(row=0, column=0, sticky="nsew", padx=(0, 8))
        b = req.body
        tk.Label(b, text="Key", bg=PANEL, fg=MUTED, font=(FONT, 9)).pack(anchor="w")
        self.key_var = tk.StringVar(value="student:1001")
        key_row = tk.Frame(b, bg=PANEL)
        key_row.pack(fill="x", pady=(2, 8))
        ke = ttk.Entry(key_row, textvariable=self.key_var, font=(MONO, 11))
        ke.pack(side="left", fill="x", expand=True)
        ttk.Button(key_row, text="🎲", width=3, command=self._random_key).pack(side="left", padx=(6, 0))
        tk.Label(b, text="Value", bg=PANEL, fg=MUTED, font=(FONT, 9)).pack(anchor="w")
        self.value_text = tk.Text(b, height=4, bg=PANEL2, fg=TEXT, insertbackground=TEXT, relief="flat",
                                  font=(MONO, 11), padx=8, pady=6, highlightthickness=1,
                                  highlightbackground=BORDER, highlightcolor=ACCENT)
        self.value_text.insert("1.0", "Hello, distributed world!")
        self.value_text.pack(fill="x", pady=(2, 10))
        btns = tk.Frame(b, bg=PANEL)
        btns.pack(fill="x")
        for i in range(4):
            btns.columnconfigure(i, weight=1)
        ttk.Button(btns, text="PUT", style="Accent.TButton", command=lambda: self.do("PUT")).grid(row=0, column=0, sticky="ew", padx=2)
        ttk.Button(btns, text="GET", style="Green.TButton", command=lambda: self.do("GET")).grid(row=0, column=1, sticky="ew", padx=2)
        ttk.Button(btns, text="DELETE", style="Danger.TButton", command=lambda: self.do("DELETE")).grid(row=0, column=2, sticky="ew", padx=2)
        ttk.Button(btns, text="INCR +1", style="Purple.TButton", command=lambda: self.do("INCR")).grid(row=0, column=3, sticky="ew", padx=2)
        tk.Label(b, text="Ctrl+Enter = PUT   ·   Enter in key box = GET", bg=PANEL, fg=MUTED,
                 font=(FONT, 8)).pack(anchor="w", pady=(8, 0))
        ke.bind("<Return>", lambda e: self.do("GET"))
        self.root.bind("<Control-Return>", lambda e: (self.do("PUT"), "break")[1])

        res = Card(top, "RESPONSE")
        res.grid(row=0, column=1, sticky="nsew")
        r = res.body
        row = tk.Frame(r, bg=PANEL)
        row.pack(fill="x")
        self.result_pill = Pill(row, "READY", MUTED)
        self.result_pill.pack(side="left")
        self.failover_pill = Pill(row, "", PANEL)
        self.failover_pill.pack(side="left", padx=8)
        self.latency_lbl = tk.Label(row, text="", bg=PANEL, fg=MUTED, font=(FONT, 9))
        self.latency_lbl.pack(side="right")
        self.value_lbl = tk.Label(r, text="—", bg=PANEL, fg=TEXT, font=(MONO, 15, "bold"), anchor="w",
                                  justify="left", wraplength=560)
        self.value_lbl.pack(fill="x", pady=(10, 4))
        grid = tk.Frame(r, bg=PANEL)
        grid.pack(fill="x")
        self.info = {}
        for i, label in enumerate(("Served by", "Version", "Home placement", "Current replicas")):
            tk.Label(grid, text=label, bg=PANEL, fg=MUTED, font=(FONT, 9)).grid(row=i, column=0, sticky="w", pady=1)
            v = tk.Label(grid, text="—", bg=PANEL, fg=TEXT, font=(FONT, 10, "bold"))
            v.grid(row=i, column=1, sticky="w", padx=12)
            self.info[label] = v
        tk.Label(r, text="REQUEST PATH", bg=PANEL, fg=MUTED, font=(FONT, 8, "bold")).pack(anchor="w", pady=(8, 0))
        self.route_canvas = tk.Canvas(r, bg=PANEL, height=92, highlightthickness=0)
        self.route_canvas.pack(fill="x")

        hist = Card(self.ops_tab, "HISTORY")
        hist.pack(fill="both", expand=True)
        cols = ("Time", "Op", "Key", "Value", "Served by", "Route", "Replicas", "ms", "Result")
        frame, self.hist_tree = ui.scrolled_tree(hist.body, cols, (95, 60, 150, 170, 85, 170, 120, 60, 110),
                                                 anchors={"ms": "e", "Op": "center"})
        frame.pack(fill="both", expand=True)
        self.hist_tree.tag_configure("ok", foreground=TEXT)
        self.hist_tree.tag_configure("fo", foreground=AMBER)
        self.hist_tree.tag_configure("err", foreground=RED)
        self.hist_tree.tag_configure("miss", foreground=MUTED)
        self.hist_tree.bind("<Double-1>", self._history_pick)

    def _build_load(self):
        wrap = tk.Frame(self.load_tab, bg=BG)
        wrap.pack(fill="both", expand=True, pady=12)
        left = Card(wrap, "LOAD TEST SETTINGS")
        left.pack(side="left", fill="y", padx=(0, 10))
        b = left.body
        self.lt = {}
        for label, key, val, lo, hi in (("Client threads", "threads", 8, 1, 64),
                                        ("Operations per thread", "ops", 1500, 1, 100000),
                                        ("Key space (distinct keys)", "keys", 200, 1, 100000)):
            tk.Label(b, text=label, bg=PANEL, fg=MUTED, font=(FONT, 9)).pack(anchor="w", pady=(6, 0))
            var = tk.IntVar(value=val)
            ttk.Spinbox(b, from_=lo, to=hi, textvariable=var, width=18).pack(anchor="w", pady=2)
            self.lt[key] = var
        tk.Label(b, text="Write percentage", bg=PANEL, fg=MUTED, font=(FONT, 9)).pack(anchor="w", pady=(8, 0))
        self.write_pct = tk.IntVar(value=50)
        wl = tk.Label(b, text="50 % writes", bg=PANEL, fg=TEXT, font=(FONT, 9, "bold"))
        ttk.Scale(b, from_=0, to=100, variable=self.write_pct, length=200,
                  command=lambda v: wl.configure(text=f"{int(float(v))} % writes")).pack(anchor="w")
        wl.pack(anchor="w")
        tk.Label(b, text="Workload", bg=PANEL, fg=MUTED, font=(FONT, 9)).pack(anchor="w", pady=(10, 0))
        self.mode_var = tk.StringVar(value="mix")
        for text, val in (("Random PUT / GET mix", "mix"), ("Counter race (atomic INCR)", "counter")):
            tk.Radiobutton(b, text=text, value=val, variable=self.mode_var, bg=PANEL, fg=TEXT,
                           selectcolor=PANEL2, activebackground=PANEL, activeforeground=ACCENT,
                           font=(FONT, 10)).pack(anchor="w")
        self.spread_var = tk.BooleanVar(value=True)
        ttk.Checkbutton(b, text="Spread threads over all nodes", variable=self.spread_var).pack(anchor="w", pady=(10, 0))
        btns = tk.Frame(b, bg=PANEL)
        btns.pack(fill="x", pady=(16, 0))
        self.start_btn = ttk.Button(btns, text="▶  Start", style="Green.TButton", command=self.start_load)
        self.start_btn.pack(side="left", fill="x", expand=True, padx=(0, 4))
        self.stop_btn = ttk.Button(btns, text="■  Stop", style="Danger.TButton", command=self.stop_load,
                                   state="disabled")
        self.stop_btn.pack(side="left", fill="x", expand=True)
        tk.Label(b, text="Tip: crash a node from the dashboard\nwhile the test runs to see failover.",
                 bg=PANEL, fg=MUTED, font=(FONT, 8), justify="left").pack(anchor="w", pady=(14, 0))

        right = tk.Frame(wrap, bg=BG)
        right.pack(side="left", fill="both", expand=True)
        stats = tk.Frame(right, bg=BG)
        stats.pack(fill="x")
        self.stat_lbls = {}
        for i, (name, color) in enumerate((("Completed", ACCENT), ("Throughput", GREEN), ("Avg latency", PURPLE),
                                           ("p95 latency", PURPLE), ("Errors", RED), ("Client failovers", AMBER))):
            stats.columnconfigure(i, weight=1, uniform="s")
            c = tk.Frame(stats, bg=PANEL, highlightthickness=1, highlightbackground=BORDER)
            c.grid(row=0, column=i, sticky="nsew", padx=(0 if i == 0 else 6, 0))
            tk.Label(c, text=name.upper(), bg=PANEL, fg=MUTED, font=(FONT, 8, "bold")).pack(anchor="w", padx=10, pady=(8, 0))
            v = tk.Label(c, text="—", bg=PANEL, fg=color, font=(FONT, 17, "bold"))
            v.pack(anchor="w", padx=10, pady=(0, 8))
            self.stat_lbls[name] = v
        self.progress = ttk.Progressbar(right, mode="determinate")
        self.progress.pack(fill="x", pady=10)
        self.tp_chart = LineChart(right, "THROUGHPUT", " ops/s", height=170)
        self.tp_chart.pack(fill="both", expand=True, pady=(0, 8))
        self.lat_chart = LineChart(right, "AVERAGE LATENCY", " ms", height=140)
        self.lat_chart.pack(fill="both", expand=True, pady=(0, 8))
        dist = tk.Frame(right, bg=PANEL, highlightthickness=1, highlightbackground=BORDER)
        dist.pack(fill="x")
        tk.Label(dist, text="REQUESTS SERVED PER NODE", bg=PANEL, fg=MUTED, font=(FONT, 8, "bold")).pack(anchor="w", padx=10, pady=(8, 0))
        self.dist_canvas = tk.Canvas(dist, bg=PANEL, height=34, highlightthickness=0)
        self.dist_canvas.pack(fill="x", padx=10, pady=(4, 6))
        self.load_result = tk.Label(dist, text="", bg=PANEL, fg=TEXT, font=(FONT, 11, "bold"), anchor="w")
        self.load_result.pack(fill="x", padx=10, pady=(0, 8))

    def _build_log(self):
        card = Card(self.log_tab, "CLIENT ACTIVITY")
        card.pack(fill="both", expand=True, pady=12)
        self.log_text = tk.Text(card.body, bg=PANEL, fg=TEXT, relief="flat", font=(MONO, 10),
                                state="disabled", wrap="none")
        sb = ttk.Scrollbar(card.body, command=self.log_text.yview)
        self.log_text.configure(yscrollcommand=sb.set)
        self.log_text.pack(side="left", fill="both", expand=True)
        sb.pack(side="right", fill="y")
        for tag, color in (("ts", MUTED), ("ok", GREEN), ("warn", AMBER), ("err", RED), ("info", ACCENT)):
            self.log_text.tag_configure(tag, foreground=color)

    # ------------------------------------------------------------------ actions
    def log(self, text, tag="info"):
        self.log_text.configure(state="normal")
        self.log_text.insert("end", f"[{now()}] ", "ts")
        self.log_text.insert("end", text + "\n", tag)
        self.log_text.see("end")
        self.log_text.configure(state="disabled")

    def _on_client_event(self, text):
        self.log(text, "warn")
        if "FAILOVER" in text:
            self.failover_pill.set("CLIENT FAILOVER", AMBER)
        self._update_status_pill()

    def _toggle_failover(self):
        self.client.auto_failover = self.failover_var.get()

    def _selected_node(self):
        nid = self.node_var.get().split()[0]
        return next(n for n in self.nodes if n["id"] == nid)

    def connect(self):
        node = self._selected_node()
        self.client.set_preferred(node["id"])
        self.status_pill.set("connecting…", AMBER)
        self.background(lambda: self.client.request({"op": "PING"}), self._connected)

    def _connected(self, reply, err):
        if err:
            self.status_pill.set("DISCONNECTED", RED)
            self.log(f"connect failed: {err}", "err")
        else:
            self.log(f"connected to {reply['via']} (state {reply.get('state')})", "ok")
            self._update_status_pill()

    def _update_status_pill(self):
        cur = self.client.current
        if cur and self.client._conn:
            self.status_pill.set(f"● CONNECTED  {cur['id']}  {cur['host']}:{cur['port']}", GREEN)

    def _random_key(self):
        self.key_var.set(random.choice(["user", "order", "product", "session", "student"]) +
                         f":{random.randint(1000, 9999)}")

    def do(self, op):
        key = self.key_var.get().strip()
        if not key:
            self.result_pill.set("KEY REQUIRED", RED)
            return
        msg = {"op": op, "key": key}
        if op == "PUT":
            msg["value"] = self.value_text.get("1.0", "end").strip()
        if op == "INCR":
            msg["delta"] = 1
        self.result_pill.set("SENDING…", AMBER)
        self.background(lambda: self.client.request(msg), lambda r, e: self._show_result(msg, r, e))

    def _show_result(self, msg, r, err):
        op, key = msg["op"], msg["key"]
        ts = now()
        if err or not r.get("ok"):
            text = str(err) if err else r.get("error")
            self.result_pill.set("ERROR", RED)
            self.value_lbl.configure(text=text, fg=RED)
            self.hist_tree.insert("", 0, values=(ts, op, key, "", "", "", "", "", "ERROR"), tags=("err",))
            self.log(f"{op} {key} failed: {text}", "err")
            self.status_pill.set("DISCONNECTED", RED) if err else None
            return
        self._update_status_pill()
        found = r.get("found", True)
        if op == "GET":
            self.result_pill.set("FOUND" if found else "NOT FOUND", GREEN if found else MUTED)
        elif op == "DELETE":
            self.result_pill.set("DELETED" if found else "NOT FOUND", RED if found else MUTED)
        else:
            self.result_pill.set("STORED", GREEN)
        self.failover_pill.set("⚠ SERVED BY BACKUP (primary down)", AMBER) if r.get("failover") \
            else self.failover_pill.set("", PANEL)
        value = r.get("value")
        self.value_lbl.configure(text=value if value is not None else ("(deleted)" if op == "DELETE" else "(no value)"),
                                 fg=TEXT if value is not None else MUTED)
        ver = r.get("version")
        self.info["Served by"].configure(text=f"{r['served_by']}" + ("  (failover)" if r.get("failover") else "  (primary)"))
        self.info["Version"].configure(text=f"v{ver[0]}  ·  written by {ver[2]}" if ver else "—")
        hr = r.get("home_replicas", [])
        self.info["Home placement"].configure(text=f"primary {hr[0]}  ·  backup {', '.join(hr[1:])}" if hr else "—")
        acks = r.get("acks")
        reps = r.get("replicas", [])
        rep_text = "  ".join(f"{n} ★" if i == 0 else (f"{n} ✓" if acks is None or n in acks else f"{n} ✗")
                             for i, n in enumerate(reps))
        self.info["Current replicas"].configure(text=rep_text)
        self.latency_lbl.configure(text=f"server {r.get('latency_ms', 0):.2f} ms  ·  round-trip {r.get('rtt_ms', 0):.2f} ms")
        self._draw_route(r, op)
        route = " → ".join(r.get("route", []))
        tag = "err" if not found and op != "PUT" else ("fo" if r.get("failover") else "ok")
        tag = "miss" if not found else tag
        self.hist_tree.insert("", 0, values=(ts, op, key, "" if value is None else str(value)[:40], r["served_by"],
                                            route, ", ".join(reps), f"{r.get('rtt_ms', 0):.1f}",
                                            "FAILOVER" if r.get("failover") else ("OK" if found else "NOT FOUND")),
                              tags=(tag,))
        self.log(f"{op} {key} -> {('found' if found else 'not found')} | route {route} | "
                 f"replicas {rep_text}" + (" | FAILOVER" if r.get("failover") else ""), "warn" if r.get("failover") else "ok")

    def _draw_route(self, r, op):
        c = self.route_canvas
        c.delete("all")
        c.update_idletasks()
        idx = {n["id"]: i for i, n in enumerate(self.nodes)}

        def box(x, y, text, color, sub=""):
            c.create_rectangle(x, y, x + 96, y + 40, fill=PANEL2, outline=color, width=2)
            c.create_text(x + 48, y + 15, text=text, fill=color, font=(FONT, 10, "bold"))
            if sub:
                c.create_text(x + 48, y + 30, text=sub, fill=MUTED, font=(FONT, 8))

        hops = [("You", ACCENT, self.name[:14])] + [
            (n, ui.node_color(idx.get(n, 0)), "entry" if i == 0 and len(r["route"]) > 1 else
             ("primary" if not r.get("failover") else "backup→primary"))
            for i, n in enumerate(r["route"])]
        x, y = 4, 6
        for i, (t, col, sub) in enumerate(hops):
            box(x, y, t, col, sub)
            if i < len(hops) - 1:
                c.create_line(x + 96, y + 20, x + 124, y + 20, fill=MUTED, width=2, arrow="last")
            x += 124
        if op != "GET":
            acks = r.get("acks") or []
            px = x - 124 + 48
            for j, n in enumerate(r.get("replicas", [])[1:]):
                bx = x + 30 + j * 120
                c.create_line(px + 48, y + 30, bx, y + 62, fill=GREEN if n in acks else RED, width=2,
                              arrow="last", dash=(4, 3))
                box(bx, y + 44, n, ui.node_color(idx.get(n, 0)), "replica ✓" if n in acks else "no ack")

    def _history_pick(self, _e):
        sel = self.hist_tree.selection()
        if sel:
            vals = self.hist_tree.item(sel[0], "values")
            self.key_var.set(vals[2])

    # ---------------------------------------------------------------- load test
    def start_load(self):
        try:
            params = {k: int(v.get()) for k, v in self.lt.items()}
        except (tk.TclError, ValueError):
            self.load_result.configure(text="Invalid settings", fg=RED)
            return
        nodes = self.nodes if self.spread_var.get() else [self.client.current or self.nodes[0]]
        self.load = LoadTest(nodes, params["threads"], params["ops"], self.write_pct.get(), params["keys"],
                             self.mode_var.get(), self.spread_var.get(), f"bench:{self.name.replace(' ', '')}")
        self.total_ops = params["threads"] * params["ops"]
        self.tp_hist, self.lat_hist = [], []
        self.counter_before = None
        self.start_btn.configure(state="disabled")
        self.stop_btn.configure(state="normal")
        self.load_result.configure(text="Running…", fg=AMBER)
        self.log(f"load test started: {params['threads']} threads x {params['ops']} ops "
                 f"({self.mode_var.get()})", "info")
        if self.load.mode == "counter":
            # read the counter first so the check also works when it already exists
            def before():
                r = KVClient(self.nodes, "probe").get(self.load.counter_key)
                return int(r["value"]) if r.get("found") else 0
            self.background(before, self._counter_ready)
        else:
            self.load.start()
            self.root.after(500, self._tick)

    def _counter_ready(self, value, err):
        self.counter_before = value or 0
        self.load.start()
        self.root.after(500, self._tick)

    def stop_load(self):
        if self.load:
            self.load.stop_event.set()

    def _tick(self):
        lt = self.load
        s = lt.sample()
        elapsed = max(time.perf_counter() - lt.start_time, 1e-6)
        tp = len(s["window"]) / 0.5
        self.tp_hist = (self.tp_hist + [tp])[-120:]
        avg_win = sum(s["window"]) / len(s["window"]) if s["window"] else 0
        self.lat_hist = (self.lat_hist + [avg_win])[-120:]
        lats = sorted(s["all"])
        self.stat_lbls["Completed"].configure(text=f"{s['done']:,}")
        self.stat_lbls["Throughput"].configure(text=f"{s['done'] / elapsed:,.0f}/s")
        self.stat_lbls["Avg latency"].configure(text=f"{sum(lats) / len(lats):.2f} ms" if lats else "—")
        self.stat_lbls["p95 latency"].configure(text=f"{lats[int(len(lats) * 0.95) - 1]:.2f} ms" if lats else "—")
        self.stat_lbls["Errors"].configure(text=str(s["errors"]))
        self.stat_lbls["Client failovers"].configure(text=str(s["failovers"]))
        self.progress.configure(maximum=self.total_ops, value=s["done"])
        self.tp_chart.set_series("ops/s", ui.GREEN, self.tp_hist)
        self.tp_chart.redraw()
        self.lat_chart.set_series("latency", ui.PURPLE, self.lat_hist)
        self.lat_chart.redraw()
        self._draw_dist(s["served"])
        if lt.finished.is_set():
            self._load_done(s)
        else:
            self.root.after(500, self._tick)

    def _draw_dist(self, served):
        c = self.dist_canvas
        c.delete("all")
        w = c.winfo_width()
        total = sum(served.values()) or 1
        x = 0
        idx = {n["id"]: i for i, n in enumerate(self.nodes)}
        for nid in sorted(served):
            wd = w * served[nid] / total
            c.create_rectangle(x, 4, x + wd, 30, fill=ui.node_color(idx.get(nid, 0)), outline=PANEL)
            if wd > 70:
                c.create_text(x + wd / 2, 17, text=f"{nid} {100 * served[nid] / total:.0f}%",
                              fill="#06101f", font=(FONT, 9, "bold"))
            x += wd

    def _load_done(self, s):
        self.start_btn.configure(state="normal")
        self.stop_btn.configure(state="disabled")
        lt = self.load
        summary = (f"Finished {s['done']:,} ops in {lt.elapsed:.2f}s  →  {s['done'] / lt.elapsed:,.0f} ops/s, "
                   f"{s['errors']} errors")
        self.load_result.configure(text=summary, fg=GREEN if not s["errors"] else AMBER)
        self.log(summary, "ok")
        if lt.mode == "counter":
            expected = self.counter_before + (s["done"] - s["errors"])

            def check():
                return KVClient(self.nodes, "probe").get(lt.counter_key)

            def show(r, err):
                got = int(r["value"]) if r and r.get("found") else None
                ok = got == expected
                text = (f"Counter race: expected {expected}, cluster has {got}  →  "
                        + ("✅ no lost updates" if ok else "❌ mismatch"))
                self.load_result.configure(text=summary + "\n" + text, fg=GREEN if ok else RED)
                self.log(text, "ok" if ok else "err")
            self.background(check, show)


def main():
    cfg_default = os.path.join(HERE, "cluster.json")
    ap = argparse.ArgumentParser(description="KV store client GUI")
    ap.add_argument("--config", default=cfg_default)
    ap.add_argument("--node", default=None, help="entry node id (default: random)")
    ap.add_argument("--name", default=None, help="client display name")
    args = ap.parse_args()
    config = load_config(args.config)
    preferred = args.node or random.choice(config["nodes"])["id"]
    name = args.name or f"Client-{random.randint(100, 999)}"
    root = tk.Tk()
    ClientApp(root, config, preferred, name)
    root.mainloop()


if __name__ == "__main__":
    main()
