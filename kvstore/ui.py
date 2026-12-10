"""Shared dark theme and small widgets for the Tkinter GUIs."""
import tkinter as tk
from tkinter import ttk

BG = "#0b1220"
PANEL = "#131c2e"
PANEL2 = "#1b2740"
BORDER = "#263550"
TEXT = "#e2e8f0"
MUTED = "#8b9bb4"
ACCENT = "#38bdf8"
GREEN = "#22c55e"
RED = "#ef4444"
AMBER = "#f59e0b"
PURPLE = "#a78bfa"
NODE_COLORS = ["#38bdf8", "#a78bfa", "#f472b6", "#34d399", "#fbbf24", "#fb923c", "#60a5fa", "#e879f9"]
FONT = "Segoe UI"
MONO = "Consolas"


def node_color(index):
    return NODE_COLORS[index % len(NODE_COLORS)]


def apply_theme(root):
    root.configure(bg=BG)
    s = ttk.Style(root)
    s.theme_use("clam")
    s.configure(".", background=BG, foreground=TEXT, fieldbackground=PANEL2, bordercolor=BORDER,
                lightcolor=BORDER, darkcolor=BORDER, troughcolor=PANEL, font=(FONT, 10))
    s.configure("TFrame", background=BG)
    s.configure("Card.TFrame", background=PANEL)
    s.configure("TLabel", background=BG, foreground=TEXT)
    s.configure("Card.TLabel", background=PANEL, foreground=TEXT)
    s.configure("Muted.TLabel", background=PANEL, foreground=MUTED, font=(FONT, 9))
    s.configure("H1.TLabel", background=BG, foreground=TEXT, font=(FONT, 16, "bold"))
    s.configure("H2.TLabel", background=PANEL, foreground=TEXT, font=(FONT, 11, "bold"))
    s.configure("Big.TLabel", background=PANEL, foreground=ACCENT, font=(FONT, 18, "bold"))

    s.configure("TButton", background=PANEL2, foreground=TEXT, borderwidth=0, padding=(12, 6),
                font=(FONT, 10, "bold"), focuscolor=PANEL2)
    s.map("TButton", background=[("disabled", PANEL), ("active", BORDER)],
          foreground=[("disabled", MUTED)])
    for name, color, hover in (("Accent", ACCENT, "#7dd3fc"), ("Green", GREEN, "#4ade80"),
                               ("Danger", RED, "#f87171"), ("Amber", AMBER, "#fbbf24"),
                               ("Purple", PURPLE, "#c4b5fd")):
        s.configure(f"{name}.TButton", background=color, foreground="#06101f", focuscolor=color)
        s.map(f"{name}.TButton", background=[("disabled", PANEL2), ("active", hover)],
              foreground=[("disabled", MUTED)])

    s.configure("TEntry", fieldbackground=PANEL2, foreground=TEXT, insertcolor=TEXT, padding=6)
    s.configure("TSpinbox", fieldbackground=PANEL2, foreground=TEXT, insertcolor=TEXT,
                arrowcolor=TEXT, padding=4)
    s.configure("TCombobox", fieldbackground=PANEL2, foreground=TEXT, arrowcolor=TEXT, padding=5)
    s.map("TCombobox", fieldbackground=[("readonly", PANEL2)], foreground=[("readonly", TEXT)],
          selectbackground=[("readonly", PANEL2)])
    root.option_add("*TCombobox*Listbox.background", PANEL2)
    root.option_add("*TCombobox*Listbox.foreground", TEXT)
    root.option_add("*TCombobox*Listbox.selectBackground", ACCENT)
    s.configure("TCheckbutton", background=PANEL, foreground=TEXT, indicatorcolor=PANEL2)
    s.map("TCheckbutton", indicatorcolor=[("selected", ACCENT)], background=[("active", PANEL)])
    s.configure("Bg.TCheckbutton", background=BG)
    s.map("Bg.TCheckbutton", background=[("active", BG)])

    s.configure("TNotebook", background=BG, borderwidth=0, tabmargins=(0, 4, 0, 0))
    s.configure("TNotebook.Tab", background=PANEL, foreground=MUTED, padding=(18, 8),
                font=(FONT, 10, "bold"), borderwidth=0)
    s.map("TNotebook.Tab", background=[("selected", PANEL2)], foreground=[("selected", ACCENT)])

    s.configure("Treeview", background=PANEL, fieldbackground=PANEL, foreground=TEXT, rowheight=26,
                borderwidth=0, font=(FONT, 10))
    s.map("Treeview", background=[("selected", "#1e3a5f")], foreground=[("selected", TEXT)])
    s.configure("Treeview.Heading", background=PANEL2, foreground=MUTED, font=(FONT, 9, "bold"),
                borderwidth=0, padding=6)
    s.map("Treeview.Heading", background=[("active", BORDER)])
    s.configure("Vertical.TScrollbar", background=PANEL2, troughcolor=PANEL, arrowcolor=MUTED, borderwidth=0)
    s.configure("Horizontal.TScrollbar", background=PANEL2, troughcolor=PANEL, arrowcolor=MUTED, borderwidth=0)
    s.configure("Horizontal.TProgressbar", background=ACCENT, troughcolor=PANEL2, thickness=10)
    s.configure("Horizontal.TScale", background=PANEL, troughcolor=PANEL2)
    return s


class Card(tk.Frame):
    """A rounded-looking panel with an optional title."""

    def __init__(self, master, title=None, **kw):
        super().__init__(master, bg=PANEL, highlightthickness=1, highlightbackground=BORDER, **kw)
        self.body = tk.Frame(self, bg=PANEL)
        if title:
            tk.Label(self, text=title, bg=PANEL, fg=MUTED, font=(FONT, 9, "bold"),
                     anchor="w").pack(fill="x", padx=14, pady=(10, 0))
        self.body.pack(fill="both", expand=True, padx=14, pady=(6, 12))


class Pill(tk.Label):
    """Small coloured status badge."""

    def __init__(self, master, text="", color=MUTED, **kw):
        super().__init__(master, text=text, bg=color, fg="#06101f", font=(FONT, 9, "bold"),
                         padx=10, pady=2, **kw)

    def set(self, text, color):
        self.configure(text=text, bg=color)


class LineChart(tk.Canvas):
    """Minimal live line chart drawn on a Canvas (no external libraries)."""

    def __init__(self, master, title="", unit="", height=180, **kw):
        super().__init__(master, bg=PANEL, highlightthickness=0, height=height, **kw)
        self.title, self.unit = title, unit
        self.series = {}      # name -> (color, [values])
        self.bind("<Configure>", lambda e: self.redraw())

    def set_series(self, name, color, values):
        self.series[name] = (color, list(values))

    def clear(self):
        self.series.clear()
        self.redraw()

    def redraw(self):
        self.delete("all")
        w, h = self.winfo_width(), self.winfo_height()
        if w < 50 or h < 50:
            return
        left, right, top, bottom = 46, 12, 28, 22
        self.create_text(12, 12, text=self.title, anchor="w", fill=MUTED, font=(FONT, 9, "bold"))
        vals = [v for _, vs in self.series.values() for v in vs]
        vmax = max(vals) if vals else 1
        vmax = max(vmax * 1.15, 1)
        for i in range(5):
            y = top + (h - top - bottom) * i / 4
            self.create_line(left, y, w - right, y, fill=BORDER, dash=(2, 4))
            label = vmax * (1 - i / 4)
            self.create_text(left - 6, y, text=f"{label:.0f}" if vmax >= 10 else f"{label:.1f}",
                             anchor="e", fill=MUTED, font=(FONT, 8))
        lx = w - right
        for name, (color, vs) in reversed(list(self.series.items())):
            if len(vs) >= 2:
                step = (w - left - right) / (len(vs) - 1)
                pts = []
                for i, v in enumerate(vs):
                    pts += [left + i * step, top + (h - top - bottom) * (1 - v / vmax)]
                self.create_line(*pts, fill=color, width=2, smooth=True)
            if vs:
                v = vs[-1]
                label = f"{name}: {v:,.0f}{self.unit}" if v >= 10 or v == int(v) else f"{name}: {v:.2f}{self.unit}"
            else:
                label = name
            tid = self.create_text(lx, 12, text=label, anchor="e", fill=color, font=(FONT, 9, "bold"))
            lx = self.bbox(tid)[0] - 14


def scrolled_tree(master, columns, widths, height=10, anchors=None):
    frame = tk.Frame(master, bg=PANEL)
    tree = ttk.Treeview(frame, columns=columns, show="headings", height=height)
    for col, wd in zip(columns, widths):
        tree.heading(col, text=col)
        tree.column(col, width=wd, minwidth=40, anchor=(anchors or {}).get(col, "w"), stretch=True)
    vs = ttk.Scrollbar(frame, orient="vertical", command=tree.yview)
    tree.configure(yscrollcommand=vs.set)
    tree.pack(side="left", fill="both", expand=True)
    vs.pack(side="right", fill="y")
    return frame, tree
