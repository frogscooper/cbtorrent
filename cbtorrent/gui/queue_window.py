"""Main window: the queue on top, the selected torrent below.

Layout and vocabulary are for someone who just wants files. The queue list
answers "what is happening", the detail pane answers "what about this one",
and one contextual button (Start, Pause, Retry, Check files) carries the next
sensible action. Everything else lives in the menu bar, the More menu, the
right-click menu, and Preferences.

Protocol stays in ``client``; this module paints ``Session`` + snapshots and
never commits pieces.
"""
from __future__ import annotations

import sys
import time
import traceback
from dataclasses import replace
from pathlib import Path

from ..bans import PeerBans, default_ban_path
from ..magnet import Magnet, load_source
from ..metainfo import Torrent
from ..observe import format_bytes, format_eta, format_percent, format_rate
from ..session import Session, default_session_path
from .chrome import POLICIES, Theme
from .controller import BackgroundJob, DownloadController
from .folders import open_folder
from .icons import apply_window_icon
from .scheduler import QueueScheduler
from .settings import Settings, download_options, extra_peer_addresses

_NO_DISPLAY = (
    "Desktop GUI needs a display and tkinter. Install the OS tk package "
    "(e.g. python3-tk) or use `cbtorrent download` instead."
)
MESSAGE_SECONDS = 5.0

# Words people use, keyed by saved status (and live snapshot phase).
STATUS_WORDS = {
    "queued": "Queued",
    "paused": "Paused",
    "complete": "Done",
    "error": "Failed",
    "downloading": "Downloading",
    "starting": "Starting",
    "metadata": "Getting file list",
    "running": "Downloading",
    "cancelled": "Stopping",
}

SHORTCUT = "Command" if sys.platform == "darwin" else "Control"
ACCEL = "Cmd" if sys.platform == "darwin" else "Ctrl"


class QueueWindow:
    """Handle returned by ``create_window``; tests drive the real widgets through it."""

    def __init__(self, root, session, controller):
        self.root, self.session, self.controller = root, session, controller
        self.buttons: dict = {}
        self.add_dialog = None
        self.dialog = None  # the most recent Preferences or Create dialog
        self.closed = False


def create_window(torrent: Path | str | None = None, output: Path | None = None, *, peers=None,
                  resume=False, use_trackers=None, listen_host="0.0.0.0", listen_port=None,
                  timeout=15.0, piece_timeout=120.0, pipeline=8, concurrency=4,
                  max_connections=None, policy_name="flownet",
                  session_path: Path | None = None, use_dht=None, dht_bootstrap=None,
                  metadata_timeout=None, root=None, port_mapping=None, use_lsd=None,
                  use_dht_cache=True):
    """Build the window. ``None`` network arguments mean "use saved preferences".

    A value given here (normally from a command-line flag) overrides the saved
    preference for this run only and is never written back.
    """
    try:
        import tkinter as tk
        from tkinter import messagebox, ttk
    except ImportError as error:
        raise SystemExit(_NO_DISPLAY) from error
    from .dialogs import AddDialog, CreateDialog, PreferencesDialog, describe_source
    from .widgets import DotMeter

    session = Session(
        Path(session_path) if session_path is not None else default_session_path(),
        default_policy=policy_name if policy_name in POLICIES else "flownet",
        download_folder=Path.home() / "Downloads" / "cbtorrent",
    )
    restored = session.load()
    saved = Settings.from_dict(session.settings)
    overrides = {name: value for name, value in dict(
        use_trackers=use_trackers, listen_port=listen_port, max_connections=max_connections,
        use_dht=use_dht, metadata_timeout=metadata_timeout, port_mapping=port_mapping,
        use_lsd=use_lsd).items() if value is not None}
    cli_peers = list(peers or ())
    settings = [saved]

    def effective() -> Settings:
        return replace(settings[0], **overrides)

    from ..metadata_cache import MetadataCache
    metadata_cache = MetadataCache(session.path.parent / "metadata")
    controller = DownloadController()
    metas: dict[str, Torrent | Magnet] = {}
    unreadable: dict[str, str] = {}
    checks: dict[str, tuple[float, dict | None, str | None]] = {}
    jobs: dict[str, BackgroundJob] = {}
    selected_id: list[str | None] = [None]
    pending_start: list[str | None] = [None]
    message: list = ["", 0.0, "info"]

    try:
        root = root if root is not None else tk.Tk()
    except tk.TclError as error:
        raise SystemExit(_NO_DISPLAY) from error
    # Outside the TclError handler: a bad image must not look like "no display".
    apply_window_icon(root)
    window = QueueWindow(root, session, controller)
    root.title("cbtorrent")
    root.geometry("980x700")
    root.minsize(680, 540)
    theme = Theme(root, saved.appearance)
    p = theme.palette

    # ---------------------------------------------------------------- data

    def load_meta(item) -> Torrent | Magnet | None:
        resolved = controller.resolved_torrent
        if isinstance(resolved, Torrent) and item.id == controller.active_id:
            metas[item.id] = resolved
        if item.id in metas:
            return metas[item.id]
        if item.id in unreadable:
            return None  # Do not touch the disk every tick for a known-bad source.
        try:
            meta = load_source(item.magnet_uri or item.torrent_path)
            if isinstance(meta, Magnet):
                meta = metadata_cache.get(meta.info_hash) or meta
        except (OSError, ValueError) as error:
            unreadable[item.id] = str(error)
            return None
        metas[item.id] = meta
        return meta

    def display_name(item):
        meta = load_meta(item)
        if meta is not None and meta.name:
            return meta.name
        return item.torrent_path.name if not item.magnet_uri else f"Magnet {item.id[:12]}…"

    def selected_item():
        sid = selected_id[0]
        return session.get(sid) if sid else None

    def is_active(item):
        return item is not None and controller.busy and controller.active_id == item.id

    def live(item):
        snap = controller.snapshot
        if item is not None and snap is not None and controller.active_id == item.id and (
                controller.busy or item.status == "downloading"):
            return snap
        return None

    def status_word(item):
        snap = live(item)
        if snap is not None and item.status == "downloading":
            return STATUS_WORDS.get(snap.status, "Downloading")
        if item.id == pending_start[0]:
            return "Starting"
        if item.id in jobs:
            return "Checking files"
        return STATUS_WORDS.get(item.status, item.status.capitalize())

    def say(text, kind="info"):
        """Show a transient message in the status bar; live state returns after it."""
        message[:] = [text, time.monotonic() + MESSAGE_SECONDS, kind]
        paint_status()

    # ------------------------------------------------------------- layout

    outer = ttk.Frame(root)
    outer.pack(fill="both", expand=True)
    outer.columnconfigure(0, weight=1)
    outer.rowconfigure(1, weight=2, minsize=150)
    outer.rowconfigure(3, weight=3, minsize=260)

    header = ttk.Frame(outer, padding=(20, 14, 20, 12))
    header.grid(row=0, column=0, sticky="ew")
    brand = ttk.Frame(header)
    brand.pack(side="left")
    try:
        from .icons import _existing_asset
        logo_path = _existing_asset("icon-64.png")
        if logo_path is not None:
            logo = tk.PhotoImage(file=str(logo_path)).subsample(2)
            root._cbtorrent_header_logo = logo
            ttk.Label(brand, image=logo).pack(side="left", padx=(0, 10))
    except Exception:  # noqa: BLE001 - decoration only
        pass
    ttk.Label(brand, text="cbtorrent", style="Title.TLabel").pack(side="left")
    queue_summary = tk.StringVar(root, value="")
    ttk.Label(brand, textvariable=queue_summary, style="Muted.TLabel").pack(side="left", padx=(14, 0))

    add_btn = ttk.Button(header, text="Add torrent", style="Primary.TButton")
    add_btn.pack(side="right")
    queue_btn = ttk.Button(header, text="Start queue")
    queue_btn.pack(side="right", padx=(0, 8))

    # Queue list
    list_frame = ttk.Frame(outer, padding=(20, 0, 20, 0))
    list_frame.grid(row=1, column=0, sticky="nsew")
    list_frame.columnconfigure(0, weight=1)
    list_frame.rowconfigure(0, weight=1)
    qcols = ("name", "size", "progress", "speed", "status")
    queue = ttk.Treeview(list_frame, columns=qcols, show="headings", selectmode="browse", height=6)
    for col, text, width, anchor, stretch in (
            ("name", "Name", 340, "w", True), ("size", "Size", 90, "e", False),
            ("progress", "Progress", 80, "e", False), ("speed", "Speed", 100, "e", False),
            ("status", "Status", 140, "w", False)):
        queue.heading(col, text=text, anchor=anchor)
        queue.column(col, width=width, minwidth=60, anchor=anchor, stretch=stretch)
    qscroll = ttk.Scrollbar(list_frame, orient="vertical", command=queue.yview)
    queue.configure(yscrollcommand=qscroll.set)
    queue.grid(row=0, column=0, sticky="nsew")
    qscroll.grid(row=0, column=1, sticky="ns")

    def tag_colours(palette):
        queue.tag_configure("failed", foreground=palette.brick)
        queue.tag_configure("active", foreground=palette.teal)
        queue.tag_configure("done", foreground=palette.graphite)
    theme.on_change(tag_colours)

    list_rule = ttk.Frame(outer, style="Rule.TFrame", height=1)
    list_rule.grid(row=2, column=0, sticky="ew", pady=(14, 0))

    # Detail pane (or the empty state)
    detail_host = ttk.Frame(outer, padding=(20, 14, 20, 0))
    detail_host.grid(row=3, column=0, sticky="nsew")
    detail_host.columnconfigure(0, weight=1)
    detail_host.rowconfigure(0, weight=1)

    empty = ttk.Frame(detail_host)
    empty.columnconfigure(0, weight=1)
    ttk.Label(empty, text="Nothing to download yet", style="Title.TLabel").grid(
        row=0, column=0, sticky="w", pady=(48, 6))
    ttk.Label(empty, style="Muted.TLabel", wraplength=520, justify="left",
              text=f"Add a .torrent file, or copy a magnet link and press {ACCEL}+V here. "
                   "Downloads run one at a time, in the order of the list.").grid(
        row=1, column=0, sticky="w")
    empty_actions = ttk.Frame(empty)
    empty_actions.grid(row=2, column=0, sticky="w", pady=(16, 0))
    empty_add = ttk.Button(empty_actions, text="Add torrent", style="Primary.TButton")
    empty_add.pack(side="left")
    empty_create = ttk.Button(empty_actions, text="Create a torrent…")
    empty_create.pack(side="left", padx=(8, 0))

    detail = ttk.Frame(detail_host)
    detail.columnconfigure(0, weight=1)
    detail.rowconfigure(3, weight=1)

    title_row = ttk.Frame(detail)
    title_row.grid(row=0, column=0, sticky="ew")
    title_row.columnconfigure(0, weight=1)
    header_var = tk.StringVar(root, value="")
    title_label = ttk.Label(title_row, textvariable=header_var, style="Title.TLabel")
    title_label.grid(row=0, column=0, sticky="w")
    actions = ttk.Frame(title_row)
    actions.grid(row=0, column=1, sticky="e", padx=(12, 0))
    more_btn = ttk.Button(actions, text="More ▾", width=7)
    more_btn.pack(side="right")
    open_btn = ttk.Button(actions, text="Open folder")
    open_btn.pack(side="right", padx=(0, 8))
    primary_btn = ttk.Button(actions, text="Start", style="Primary.TButton", width=11)
    primary_btn.pack(side="right", padx=(0, 8))

    def fit_title(event=None):
        title_label.configure(wraplength=max(200, title_row.winfo_width() - actions.winfo_reqwidth() - 24))
    title_row.bind("<Configure>", fit_title)

    meter_row = ttk.Frame(detail)
    meter_row.grid(row=1, column=0, sticky="ew", pady=(14, 0))
    meter_row.columnconfigure(0, weight=1)
    meter = DotMeter(meter_row, theme)
    meter.grid(row=0, column=0, sticky="ew")
    phase_var = tk.StringVar(root, value="")
    phase_label = ttk.Label(detail, textvariable=phase_var, style="Muted.TLabel", wraplength=760,
                            justify="left")
    phase_label.grid(row=2, column=0, sticky="w", pady=(4, 10))

    tabs = ttk.Notebook(detail)
    tabs.grid(row=3, column=0, sticky="nsew")

    overview = ttk.Frame(tabs, style="Sheet.TFrame", padding=(16, 14))
    overview.columnconfigure(0, weight=1)
    stats = ttk.Frame(overview, style="Sheet.TFrame")
    stats.grid(row=0, column=0, sticky="ew")
    stat_vars = {}
    for index, (key, label) in enumerate((
            ("done", "Downloaded"), ("down", "Download speed"), ("up", "Upload speed"),
            ("peers", "Connected peers"), ("eta", "Time left"), ("uploaded", "Uploaded"))):
        cell = ttk.Frame(stats, style="Sheet.TFrame")
        cell.grid(row=index // 3, column=index % 3, sticky="w", padx=(0, 36), pady=(0, 14))
        ttk.Label(cell, text=label, style="Sheet.Small.TLabel").pack(anchor="w")
        stat_vars[key] = tk.StringVar(root, value="–")
        ttk.Label(cell, textvariable=stat_vars[key], style="Sheet.Heading.TLabel").pack(anchor="w")
    for column in range(3):
        stats.columnconfigure(column, weight=1, uniform="stats")
    where_row = ttk.Frame(overview, style="Sheet.TFrame")
    where_row.grid(row=1, column=0, sticky="ew")
    ttk.Label(where_row, text="Saved to", style="Sheet.Small.TLabel").pack(anchor="w")
    where_var = tk.StringVar(root, value="")
    ttk.Label(where_row, textvariable=where_var, style="Sheet.TLabel", wraplength=700).pack(anchor="w")
    note_var = tk.StringVar(root, value="")
    note_label = ttk.Label(overview, textvariable=note_var, style="Sheet.TLabel", wraplength=700,
                           justify="left")
    note_label.grid(row=2, column=0, sticky="w", pady=(12, 0))
    tabs.add(overview, text="Overview")

    def table(parent, columns):
        frame = ttk.Frame(parent, style="Sheet.TFrame")
        frame.columnconfigure(0, weight=1)
        frame.rowconfigure(0, weight=1)
        view = ttk.Treeview(frame, columns=[c[0] for c in columns], show="headings",
                            selectmode="browse", height=5)
        for key, text, width, anchor, stretch in columns:
            view.heading(key, text=text, anchor=anchor)
            view.column(key, width=width, minwidth=50, anchor=anchor, stretch=stretch)
        bar = ttk.Scrollbar(frame, orient="vertical", command=view.yview)
        view.configure(yscrollcommand=bar.set)
        view.grid(row=0, column=0, sticky="nsew")
        bar.grid(row=0, column=1, sticky="ns")
        return frame, view

    files_frame, files_view = table(tabs, (("path", "File", 460, "w", True),
                                           ("size", "Size", 110, "e", False)))
    tabs.add(files_frame, text="Files")
    peers_frame, peers_view = table(tabs, (("addr", "Peer", 300, "w", True),
                                           ("rate", "Speed", 110, "e", False),
                                           ("got", "Received", 110, "e", False),
                                           ("state", "State", 140, "w", False)))
    tabs.add(peers_frame, text="Peers")

    info = ttk.Frame(tabs, style="Sheet.TFrame", padding=(16, 14))
    info.columnconfigure(1, weight=1)
    info_vars = {}
    for row_index, (key, label) in enumerate((
            ("hash", "Info hash"), ("size", "Total size"), ("pieces", "Pieces"),
            ("access", "Access"), ("trackers", "Trackers"), ("webseeds", "Web seeds"),
            ("source", "Added from"))):
        ttk.Label(info, text=label, style="Sheet.Muted.TLabel").grid(
            row=row_index, column=0, sticky="nw", padx=(0, 16), pady=2)
        info_vars[key] = tk.StringVar(root, value="")
        ttk.Label(info, textvariable=info_vars[key], style="Sheet.TLabel", wraplength=620,
                  justify="left").grid(row=row_index, column=1, sticky="w", pady=2)
    info_actions = ttk.Frame(info, style="Sheet.TFrame")
    info_actions.grid(row=8, column=0, columnspan=2, sticky="w", pady=(12, 0))
    copy_magnet_btn = ttk.Button(info_actions, text="Copy magnet link")
    copy_magnet_btn.pack(side="left")
    copy_hash_btn = ttk.Button(info_actions, text="Copy info hash")
    copy_hash_btn.pack(side="left", padx=(8, 0))
    tabs.add(info, text="Details")

    status_bar = ttk.Frame(outer, padding=(20, 8, 20, 10))
    status_bar.grid(row=4, column=0, sticky="ew")
    status_bar.columnconfigure(0, weight=1)
    status_var = tk.StringVar(root, value="")
    status_label = ttk.Label(status_bar, textvariable=status_var, style="Muted.TLabel")
    status_label.grid(row=0, column=0, sticky="w")
    rates_var = tk.StringVar(root, value="")
    ttk.Label(status_bar, textvariable=rates_var, style="Muted.TLabel").grid(row=0, column=1, sticky="e")

    # --------------------------------------------------------------- paint

    def paint_queue():
        existing = set(queue.get_children())
        seen = set()
        items = session.items()
        for index, item in enumerate(items):
            seen.add(item.id)
            meta = load_meta(item)
            snap = live(item)
            size = format_bytes(meta.length) if meta is not None and meta.length else "–"
            if snap is not None:
                progress = format_percent(snap.done_bytes, snap.length) if snap.length else "–"
                speed = format_rate(snap.down_rate)
            else:
                progress = "100%" if item.status == "complete" else ""
                speed = ""
            tags = ()
            if item.status == "error":
                tags = ("failed",)
            elif snap is not None:
                tags = ("active",)
            elif item.status == "complete":
                tags = ("done",)
            values = (display_name(item), size, progress, speed, status_word(item))
            if item.id in existing:
                if queue.item(item.id, "values") != values:
                    queue.item(item.id, values=values)
                queue.item(item.id, tags=tags)
            else:
                queue.insert("", "end", iid=item.id, values=values, tags=tags)
            if queue.index(item.id) != index:
                queue.move(item.id, "", index)
        for iid in existing - seen:
            queue.delete(iid)
        if selected_id[0] and selected_id[0] not in seen:
            selected_id[0] = None
        if selected_id[0] is None and items:
            selected_id[0] = items[0].id
        if selected_id[0] and queue.selection() != (selected_id[0],):
            queue.selection_set(selected_id[0])
            queue.focus(selected_id[0])
        done = sum(1 for item in items if item.status == "complete")
        queue_summary.set("" if not items else
                          f"{len(items)} in the list, {done} done" if done else f"{len(items)} in the list")

    def fill_table(view, rows):
        existing = set(view.get_children())
        seen = set()
        for iid, values in rows:
            seen.add(iid)
            if iid in existing:
                if view.item(iid, "values") != tuple(values):
                    view.item(iid, values=values)
            else:
                view.insert("", "end", iid=iid, values=values)
        for iid in existing - seen:
            view.delete(iid)

    shown_meta: list = [None, None]

    def paint_static_detail(item, meta):
        """Files and Details change only when the item or its metadata changes."""
        if shown_meta == [item.id, meta]:
            return
        shown_meta[:] = [item.id, meta]
        if isinstance(meta, Torrent):
            if meta.multi_file:
                rows = [(f"f{i}", ("/".join(f.path), format_bytes(f.length)))
                        for i, f in enumerate(meta.files[:5000])]
            else:
                rows = [("f0", (meta.name, format_bytes(meta.length)))]
            info_vars["size"].set(f"{format_bytes(meta.length)} ({meta.length:,} bytes)")
            info_vars["pieces"].set(f"{len(meta.hashes):,} of {format_bytes(meta.piece_length)}")
            info_vars["access"].set("Private: trackers only, no DHT or peer exchange" if meta.private
                                    else "Public")
            info_vars["trackers"].set("\n".join(meta.trackers[:12]) or "None")
            info_vars["webseeds"].set("\n".join(meta.webseeds) or "None")
        else:
            rows = []
            for key in ("size", "pieces", "access", "webseeds"):
                info_vars[key].set("Known once a peer sends the file list")
            info_vars["trackers"].set("\n".join(meta.trackers[:12]) if meta is not None and meta.trackers
                                      else "None in the magnet link")
        fill_table(files_view, rows)
        info_vars["hash"].set(item.id)
        info_vars["source"].set("Magnet link" if item.magnet_uri else str(item.torrent_path))

    def paint_detail():
        item = selected_item()
        if not session.items():
            # One invitation, not an empty table above an empty pane.
            for widget in (list_frame, list_rule, detail, add_btn, queue_btn):
                widget.grid_remove() if widget.winfo_manager() == "grid" else widget.pack_forget()
            outer.rowconfigure(1, weight=0, minsize=0)
            empty.grid(row=0, column=0, sticky="nsew")
            header_var.set("")
            root.title("cbtorrent")
            return
        if list_frame.winfo_manager() != "grid":
            outer.rowconfigure(1, weight=2, minsize=150)
            list_frame.grid()
            list_rule.grid()
            if not add_btn.winfo_manager():
                add_btn.pack(side="right")
                queue_btn.pack(side="right", padx=(0, 8))
        if item is None:
            return
        empty.grid_remove()
        detail.grid(row=0, column=0, sticky="nsew")
        meta = load_meta(item)
        name = display_name(item)
        header_var.set(name)
        snap = live(item)
        if snap is not None and snap.length:
            root.title(f"{format_percent(snap.done_bytes, snap.length)} {name}: cbtorrent")
        else:
            root.title(f"cbtorrent: {name}")
        where_var.set(str(item.output))
        if meta is not None:
            paint_static_detail(item, meta)

        if snap is not None:
            stats.grid()
            fraction = snap.done_bytes / snap.length if snap.length else 0.0
            meter.set(fraction, "running",
                      format_percent(snap.done_bytes, snap.length) if snap.length else "")
            stat_vars["done"].set(f"{format_bytes(snap.done_bytes)} of {format_bytes(snap.length)}"
                                  if snap.length else format_bytes(snap.done_bytes))
            stat_vars["down"].set(format_rate(snap.down_rate))
            stat_vars["up"].set(format_rate(snap.up_rate))
            stat_vars["peers"].set(str(snap.peer_count))
            stat_vars["eta"].set(format_eta(snap.eta_seconds).replace("unknown", "Working it out"))
            stat_vars["uploaded"].set(format_bytes(snap.uploaded_bytes))
            fill_table(peers_view, [(peer.address, (peer.address, format_rate(peer.down_rate),
                                                    format_bytes(peer.verified_bytes), peer.state))
                                    for peer in snap.peers])
            phase = {
                "metadata": "Asking peers for the file list. Magnet links need one peer to answer first.",
                "starting": "Connecting to peers.",
                "cancelled": "Stopping. Verified pieces are kept for later.",
            }.get(snap.status, "")
            if snap.status == "running" and snap.peer_count == 0:
                phase = "Looking for peers."
            phase_var.set(phase)
        else:
            complete = item.status == "complete"
            meter.set(1.0 if complete else 0.0,
                      "complete" if complete else "error" if item.status == "error" else "idle",
                      "100%" if complete else "")
            stats.grid_remove()
            fill_table(peers_view, [])
            size = f" {format_bytes(meta.length)}," if complete and meta is not None and meta.length else ""
            phase_var.set({
                "queued": "Waiting in the queue. Start it now, or start the queue.",
                "paused": "Paused. Verified pieces are kept; Start picks up where it stopped.",
                "complete": f"Downloaded{size} every piece verified.",
                "error": "Stopped before finishing.",
            }.get(item.status, ""))

        note_label.configure(style="Sheet.TLabel")
        if item.status == "error":
            note_label.configure(style="Sheet.Error.TLabel")
            note_var.set(f"{item.error or 'The download stopped.'}\n"
                         "Retry keeps verified pieces and checks them again before use.")
        elif item.id in unreadable:
            note_label.configure(style="Sheet.Error.TLabel")
            note_var.set(f"Cannot read the torrent: {unreadable[item.id]}\n"
                         "Restore the file, then press Retry.")
        elif item.id in jobs:
            note_var.set("Checking every piece against the torrent. Files are only read, never changed.")
        elif item.id in checks:
            checked_at, report, error = checks[item.id]
            when = time.strftime("%H:%M", time.localtime(checked_at))
            if error is not None:
                note_label.configure(style="Sheet.Error.TLabel")
                note_var.set(f"Check at {when} could not finish: {error}")
            elif report["complete"]:
                note_var.set(f"Checked at {when}: all {report['pieces']['total']:,} pieces match.")
            else:
                pieces = report["pieces"]
                note_label.configure(style="Sheet.Error.TLabel")
                note_var.set(f"Checked at {when}: {pieces['bad']:,} damaged and {pieces['missing']:,} "
                             f"missing of {pieces['total']:,} pieces. Remove this item and the files, "
                             "then add the torrent again to repair them.")
        else:
            note_var.set("")

    def paint_status():
        text, until, kind = message
        snap = controller.snapshot if controller.busy else None
        if text and time.monotonic() < until:
            status_var.set(text)
            status_label.configure(style="Error.TLabel" if kind == "error" else "TLabel")
        else:
            message[0] = ""
            status_label.configure(style="Muted.TLabel")
            if controller.busy and controller.active_id and session.get(controller.active_id):
                active = session.get(controller.active_id)
                prefix = "Queue running. " if session.queue_running else ""
                status_var.set(f"{prefix}{status_word(active)} {display_name(active)}")
            elif session.queue_running:
                status_var.set("Queue running.")
            elif any(item.status == "queued" for item in session.items()):
                status_var.set("Queue stopped. Start queue downloads queued torrents in order.")
            elif session.items():
                status_var.set("Nothing downloading.")
            else:
                status_var.set("Ready.")
        if snap is not None and snap.status == "running":
            rates_var.set(f"↓ {format_rate(snap.down_rate)}    ↑ {format_rate(snap.up_rate)}")
        else:
            rates_var.set("")

    def primary_action(item):
        """(label, callback, enabled) for the selected item's next sensible step."""
        if item is None:
            return "Start", None, False
        if is_active(item) or item.status == "downloading":
            return "Pause", pause_selected, True
        if item.id in jobs:
            return "Checking…", None, False
        if item.status == "error" or item.id in unreadable:
            return "Retry", retry_selected, not controller.busy or controller.active_id != item.id
        if item.status == "complete":
            return "Check files", check_selected, isinstance(load_meta(item), Torrent)
        return "Start", start_selected, pending_start[0] is None

    def refresh_actions():
        item = selected_item()
        label, callback, enabled = primary_action(item)
        primary_btn.configure(text=label, command=callback or (lambda: None))
        primary_btn.state(["!disabled"] if enabled else ["disabled"])
        open_btn.state(["!disabled"] if item is not None else ["disabled"])
        more_btn.state(["!disabled"] if item is not None else ["disabled"])
        has_queued = any(i.status == "queued" for i in session.items())
        if session.queue_running:
            queue_btn.configure(text="Stop queue", command=stop_queue)
            queue_btn.state(["!disabled"])
        else:
            queue_btn.configure(text="Start queue", command=start_queue)
            queue_btn.state(["!disabled"] if has_queued else ["disabled"])
        copy_magnet_btn.state(["!disabled"] if item is not None else ["disabled"])
        copy_hash_btn.state(["!disabled"] if item is not None else ["disabled"])

    def refresh_ui():
        paint_queue()
        paint_detail()
        refresh_actions()
        paint_status()

    # ------------------------------------------------------------ actions

    def on_select(_event=None):
        selection = queue.selection()
        new = selection[0] if selection else None
        if new != selected_id[0]:
            selected_id[0] = new
            refresh_ui()

    def start_item(item):
        unreadable.pop(item.id, None)
        meta = load_meta(item)
        if meta is None:
            item.error = (f"Cannot read {item.torrent_path}: {unreadable.get(item.id, 'missing')}. "
                          "Restore the torrent file and press Retry.")
            return False
        output_path = Path(item.output)
        part = output_path.with_name(output_path.name + ".part")
        current = effective()
        try:
            if output_path.exists():
                raise FileExistsError(
                    "Something already exists at the save location, and cbtorrent never overwrites "
                    "files. Open the folder to check it, or remove this item and add it again.")
            output_path.parent.mkdir(parents=True, exist_ok=True)
            options = download_options(current, concurrency=concurrency)
            options.update(timeout=timeout, piece_timeout=piece_timeout, pipeline=pipeline,
                           listen_host=listen_host, dht_bootstrap=dht_bootstrap,
                           resume=resume or part.exists())
            if (use_dht_cache and current.use_dht and isinstance(meta, Torrent)
                    and not meta.private):
                from ..dht_cache import DhtCache
                options["dht_cache"] = DhtCache(session.path.parent / "dht_nodes.json")
            policy = POLICIES.get(item.policy, POLICIES["flownet"])
            if current.network_priors:
                from ..priors import NetworkPriors
                policy = policy(priors=NetworkPriors(session.path.parent / "network_priors.json"))
            else:
                policy = policy()
            peers_to_try = list(dict.fromkeys(cli_peers + extra_peer_addresses(current)))
            controller.start(meta, peers_to_try, output_path, item_id=item.id, policy=policy,
                             bans=PeerBans(default_ban_path()),
                             metadata_timeout=current.metadata_timeout,
                             metadata_cache=metadata_cache, **options)
        except (OSError, ValueError, RuntimeError) as error:
            item.error = str(error)
            return False
        return True

    scheduler = QueueScheduler(session, controller, start_item)

    def guarded(action):
        """Session saves can fail (disk full, permissions); say so instead of crashing."""
        def run(*args):
            try:
                return action(*args)
            except OSError as error:
                say(f"Could not save the list: {error}", "error")
        return run

    def resume_with_feedback(item):
        started = scheduler.resume(item)
        if not started and item.status == "error":
            say(item.error or "Could not start the download.", "error")
        elif started:
            say(f"Starting {display_name(item)}.")
        refresh_ui()

    @guarded
    def start_selected():
        item = selected_item()
        if item is None or item.status == "complete":
            return
        if controller.busy and controller.active_id != item.id:
            # Switch: pause the running one, start this as soon as its worker exits.
            was_running = session.queue_running
            active = session.get(controller.active_id) if controller.active_id else None
            scheduler.stop(paused=True)
            if was_running:
                session.set_queue_running(True)
            pending_start[0] = item.id
            say(f"Pausing {display_name(active) if active else 'the current download'} "
                f"to start {display_name(item)}.")
            refresh_ui()
            return
        resume_with_feedback(item)

    @guarded
    def pause_selected(_event=None):
        item = selected_item()
        if item is None:
            return
        if item.status != "downloading" and not is_active(item):
            return
        scheduler.stop(paused=True)
        session.pause(item.id)
        say("Paused. Verified pieces are kept.")
        refresh_ui()

    @guarded
    def retry_selected():
        item = selected_item()
        if item is None or is_active(item):
            return
        unreadable.pop(item.id, None)
        metas.pop(item.id, None)
        if controller.busy:
            start_selected()
            return
        resume_with_feedback(item)

    def toggle_selected(_event=None):
        _label, callback, enabled = primary_action(selected_item())
        if enabled and callback is not None:
            callback()
        return "break"

    def check_selected():
        from ..verify import verify_payload
        item = selected_item()
        if item is None or item.id in jobs:
            return
        meta = load_meta(item)
        if not isinstance(meta, Torrent):
            say("The file list is not known yet, so there is nothing to check against.", "error")
            return
        if not Path(item.output).exists():
            say("The downloaded files are not at the save location.", "error")
            return
        jobs[item.id] = BackgroundJob(verify_payload, meta, item.output)
        say(f"Checking {display_name(item)}.")
        refresh_ui()

    def poll_jobs():
        for item_id, job in list(jobs.items()):
            if job.done:
                del jobs[item_id]
                checks[item_id] = (time.time(), job.result, None if job.error is None else str(job.error))
                if job.error is None:
                    say("Check finished: all pieces match." if job.result["complete"]
                        else "Check finished: some pieces do not match.",
                        "info" if job.result["complete"] else "error")

    def open_selected_folder(_event=None):
        item = selected_item()
        if item is None:
            return
        folder = item.output if item.output.is_dir() else item.output.parent
        try:
            open_folder(folder)
            say(f"Opened {folder}")
        except (OSError, ValueError) as error:
            say(str(error), "error")

    def copy_text(text, what):
        root.clipboard_clear()
        root.clipboard_append(text)
        say(f"Copied {what}.")

    def copy_magnet():
        item = selected_item()
        if item is None:
            return
        if item.magnet_uri:
            copy_text(item.magnet_uri, "magnet link")
            return
        from urllib.parse import quote
        meta = load_meta(item)
        uri = f"magnet:?xt=urn:btih:{item.id}"
        if meta is not None:
            uri += f"&dn={quote(meta.name)}"
            for tracker in meta.trackers[:8]:
                uri += f"&tr={quote(tracker, safe='')}"
        copy_text(uri, "magnet link")

    def copy_hash():
        item = selected_item()
        if item is not None:
            copy_text(item.id, "info hash")

    @guarded
    def remove_selected(_event=None):
        item = selected_item()
        if item is None:
            return "break" if _event else None
        name = display_name(item)
        if not messagebox.askyesno(
                "Remove from list", f"Remove “{name}” from the list?\n\n"
                "Downloaded and partial files stay on disk.", parent=root, icon="question"):
            return "break" if _event else None
        if is_active(item) or item.status == "downloading":
            scheduler.stop(paused=True)
        if pending_start[0] == item.id:
            pending_start[0] = None
        session.remove(item.id)
        for store in (metas, unreadable, checks, jobs):
            store.pop(item.id, None)
        selected_id[0] = None
        say(f"Removed {name}. Its files are still in {item.output.parent}.")
        refresh_ui()
        return "break" if _event else None

    @guarded
    def start_queue():
        scheduler.start()
        say("Queue started." if session.queue_running or controller.busy
            else "Nothing is queued.")
        refresh_ui()

    @guarded
    def stop_queue():
        scheduler.stop()
        pending_start[0] = None
        say("Queue stopped. The current download goes back to the queue with its pieces kept.")
        refresh_ui()

    @guarded
    def move_selected(direction):
        item = selected_item()
        if item is None:
            return "break"
        ordered = session.items()
        index = ordered.index(item)
        target = index + direction
        if 0 <= target < len(ordered):
            if direction < 0:
                before = ordered[target].id
            else:
                before = ordered[target + 1].id if target + 1 < len(ordered) else None
            session.reorder(item.id, before)
            refresh_ui()
        return "break"

    def show_added(item, start_now=False):
        unreadable.pop(item.id, None)
        load_meta(item)
        selected_id[0] = item.id
        if start_now and not controller.busy:
            resume_with_feedback(item)
        elif start_now:
            say(f"Added {display_name(item)}. It starts after the current download.")
            if not session.queue_running:
                guarded(scheduler.start)()
        else:
            say(f"Added {display_name(item)}. Press Start when you are ready.")
        refresh_ui()

    def add_torrent(path, output_path=None):
        try:
            item = session.add(path, output=output_path, policy=session.default_policy)
        except (OSError, ValueError) as error:
            text = str(error)
            say("That torrent is already in the list." if text.startswith("torrent already")
                else f"Could not add it: {text}", "error")
            return None
        show_added(item)
        return item

    def show_add_dialog(_event=None, initial=""):
        if window.add_dialog is not None and window.add_dialog.window.winfo_exists():
            window.add_dialog.window.lift()
            return "break"
        window.add_dialog = AddDialog(root, session, show_added, theme=theme,
                                      start_now=effective().start_on_add, initial_source=initial)
        return "break"

    def paste_magnet(_event=None):
        try:
            text = root.clipboard_get().strip()
        except tk.TclError:
            text = ""
        if text.lower().startswith("magnet:") or text.lower().endswith(".torrent"):
            show_add_dialog(initial=text)
        else:
            say("The clipboard has no magnet link. Copy one, then press "
                f"{ACCEL}+V again.", "error")
        return "break"

    def show_create_dialog(_event=None):
        window.dialog = CreateDialog(root, theme=theme, open_folder=lambda folder: open_folder(folder))
        return "break"

    def save_preferences(new_settings, folder):
        session.set_settings(new_settings.to_dict(), download_folder=folder)
        settings[0] = new_settings
        theme.set_appearance(new_settings.appearance)
        for menu in all_menus:
            theme.style_menu(menu)
        say("Preferences saved. They apply to the next download you start."
            if controller.busy else "Preferences saved.")

    def show_preferences(_event=None):
        window.dialog = PreferencesDialog(root, settings[0], session.download_folder,
                                          save_preferences, theme=theme)
        return "break"

    # -------------------------------------------------------------- menus

    all_menus = []

    def new_menu(parent):
        menu = tk.Menu(parent, tearoff=0)
        theme.style_menu(menu)
        all_menus.append(menu)
        return menu

    def fill_torrent_menu(menu):
        """Rebuilt on open so labels and enabled states match the selection."""
        menu.delete(0, "end")
        item = selected_item()
        state = "normal" if item is not None else "disabled"
        label, callback, enabled = primary_action(item)
        menu.add_command(label=label, command=callback or (lambda: None),
                         accelerator="Space", state="normal" if enabled else "disabled")
        menu.add_command(label="Open folder", command=open_selected_folder, state=state)
        check_ok = item is not None and item.status == "complete" and item.id not in jobs
        if label != "Check files":
            menu.add_command(label="Check files", command=check_selected,
                             state="normal" if check_ok else "disabled")
        menu.add_separator()
        menu.add_command(label="Copy magnet link", command=copy_magnet, state=state)
        menu.add_separator()
        menu.add_command(label="Move up", command=lambda: move_selected(-1),
                         accelerator="Alt+Up", state=state)
        menu.add_command(label="Move down", command=lambda: move_selected(1),
                         accelerator="Alt+Down", state=state)
        menu.add_separator()
        menu.add_command(label="Remove from list…", command=remove_selected,
                         accelerator="Delete", state=state)

    menubar = new_menu(root)
    file_menu = new_menu(menubar)
    file_menu.add_command(label="Add torrent…", command=show_add_dialog, accelerator=f"{ACCEL}+O")
    file_menu.add_command(label="Add magnet link from clipboard", command=paste_magnet,
                          accelerator=f"{ACCEL}+V")
    file_menu.add_command(label="Create torrent…", command=show_create_dialog,
                          accelerator=f"{ACCEL}+N")
    file_menu.add_separator()
    file_menu.add_command(label="Preferences…", command=show_preferences, accelerator=f"{ACCEL}+,")
    file_menu.add_separator()
    file_menu.add_command(label="Quit", command=lambda: on_close(), accelerator=f"{ACCEL}+Q")
    menubar.add_cascade(label="File", menu=file_menu, underline=0)
    torrent_menu = new_menu(menubar)
    torrent_menu.configure(postcommand=lambda: fill_torrent_menu(torrent_menu))
    menubar.add_cascade(label="Torrent", menu=torrent_menu, underline=0)
    queue_menu = new_menu(menubar)

    def fill_queue_menu():
        queue_menu.delete(0, "end")
        if session.queue_running:
            queue_menu.add_command(label="Stop queue", command=stop_queue)
        else:
            queue_menu.add_command(label="Start queue", command=start_queue)
    queue_menu.configure(postcommand=fill_queue_menu)
    menubar.add_cascade(label="Queue", menu=queue_menu, underline=0)
    root.configure(menu=menubar)

    more_menu = new_menu(more_btn)

    def post_more():
        fill_torrent_menu(more_menu)
        x = more_btn.winfo_rootx() + more_btn.winfo_width() - more_menu.winfo_reqwidth()
        try:
            more_menu.tk_popup(x, more_btn.winfo_rooty() + more_btn.winfo_height() + 2)
        finally:
            more_menu.grab_release()
    more_btn.configure(command=post_more)
    context_menu = new_menu(queue)

    def show_context(event):
        row = queue.identify_row(event.y)
        if row:
            queue.selection_set(row)
            on_select()
        fill_torrent_menu(context_menu)
        try:
            context_menu.tk_popup(event.x_root, event.y_root)
        finally:
            context_menu.grab_release()
        return "break"

    # ------------------------------------------------------------ binding

    add_btn.configure(command=show_add_dialog)
    empty_add.configure(command=show_add_dialog)
    empty_create.configure(command=show_create_dialog)
    open_btn.configure(command=open_selected_folder)
    copy_magnet_btn.configure(command=copy_magnet)
    copy_hash_btn.configure(command=copy_hash)
    queue.bind("<<TreeviewSelect>>", on_select)
    queue.bind("<space>", toggle_selected)
    queue.bind("<Return>", toggle_selected)
    queue.bind("<Delete>", remove_selected)
    queue.bind("<Alt-Up>", lambda _e: move_selected(-1))
    queue.bind("<Alt-Down>", lambda _e: move_selected(1))
    def on_double_click(event):
        if not queue.identify_row(event.y):
            return None
        item = selected_item()
        if item is not None and item.status == "complete":
            return open_selected_folder()  # a finished download opens; it does not re-hash
        return toggle_selected()
    queue.bind("<Double-1>", on_double_click)
    for sequence in (("<Button-2>", "<Control-Button-1>") if sys.platform == "darwin" else ("<Button-3>",)):
        queue.bind(sequence, show_context)
    root.bind(f"<{SHORTCUT}-o>", show_add_dialog)
    root.bind(f"<{SHORTCUT}-v>", paste_magnet)
    root.bind(f"<{SHORTCUT}-n>", show_create_dialog)
    root.bind(f"<{SHORTCUT}-comma>", show_preferences)
    root.bind(f"<{SHORTCUT}-q>", lambda _e: on_close())

    def report_callback_exception(kind, value, tb):
        traceback.print_exception(kind, value, tb, file=sys.stderr)
        try:
            say(f"Something went wrong: {value}. Details were printed to the terminal.", "error")
        except Exception:  # noqa: BLE001 - never recurse from the error handler
            pass
    root.report_callback_exception = report_callback_exception

    # --------------------------------------------------------------- loop

    timer = [None]

    @guarded
    def advance():
        if pending_start[0] is not None and not controller.busy:
            # The user picked this one: start it before the queue picks the next.
            # resume() settles the previous worker itself.
            item = session.get(pending_start[0])
            pending_start[0] = None
            if item is not None and item.status != "complete":
                resume_with_feedback(item)
        scheduler.poll()

    def tick():
        if window.closed:
            return
        previous = scheduler.active_id
        advance()
        poll_jobs()
        if previous and scheduler.active_id is None and not controller.busy:
            finished = session.get(previous)
            if finished is not None and finished.status == "complete":
                say(f"Finished {display_name(finished)}.")
            elif finished is not None and finished.status == "error":
                say(f"{display_name(finished)} failed. Select it to see why.", "error")
        refresh_ui()
        timer[0] = root.after(250, tick)

    def on_close():
        if window.closed:
            return
        window.closed = True
        if timer[0] is not None:
            root.after_cancel(timer[0])
        try:
            scheduler.close()
        except OSError as error:
            print(f"cbtorrent: could not save the list: {error}", file=sys.stderr)
        controller.join(timeout=5)
        # Free Tk images and fonts here, on the UI thread. Left to the garbage
        # collector, their __del__ can run on a worker thread and stall it while
        # tkinter waits for a main loop that no longer exists.
        for attribute in ("_cbtorrent_icon_images", "_cbtorrent_header_logo"):
            if hasattr(root, attribute):
                delattr(root, attribute)
        root.destroy()
        theme.fonts.clear()
        # The window's closures hold its Tk variables in reference cycles. Collect
        # them now: a later GC pass on a download or hashing thread would stall
        # that thread inside tkinter.
        import gc
        gc.collect()

    root.protocol("WM_DELETE_WINDOW", on_close)

    if torrent is not None:
        pre = add_torrent(torrent, output_path=Path(output) if output else None)
        if pre is not None:
            selected_id[0] = pre.id

    refresh_ui()
    if overrides or cli_peers:
        say("Command-line options are overriding some preferences for this session.")
    elif restored:
        say(f"Restored {restored} torrent{'s' if restored != 1 else ''} from last time.")

    # Auto-resume at most one downloading intent (first in session order).
    auto = session.downloading_id()
    if auto and session.get(auto):
        if selected_id[0] is None:
            selected_id[0] = auto
        scheduler.resume(session.get(auto))
        refresh_ui()

    def select_item(item_id):
        selected_id[0] = item_id
        refresh_ui()

    window.buttons = {
        "add": add_btn, "primary": primary_btn, "open_folder": open_btn, "more": more_btn,
        "queue": queue_btn, "copy_magnet": copy_magnet_btn,
    }
    window.queue, window.status, window.theme = queue, status_var, theme
    window.scheduler, window.refresh, window.close = scheduler, refresh_ui, on_close
    window.actions = dict(
        start=start_selected, pause=pause_selected, retry=retry_selected, check=check_selected,
        remove=remove_selected, start_queue=start_queue, stop_queue=stop_queue,
        move=move_selected, copy_magnet=copy_magnet, add=show_add_dialog,
        preferences=show_preferences, create=show_create_dialog, paste=paste_magnet,
        select=select_item,
    )
    window.settings = effective
    window.save_preferences = save_preferences
    window.notes = note_var
    window.menus = dict(torrent=torrent_menu, more=more_menu, context=context_menu,
                        fill=fill_torrent_menu)
    timer[0] = root.after(100, tick)
    return window


def run(*args, **kwargs):
    window = create_window(*args, **kwargs)
    window.root.mainloop()
    window.controller.join(timeout=5)
    try:
        window.session.save()
    except OSError as error:
        print(f"cbtorrent: could not save the list: {error}", file=sys.stderr)
    snap = window.controller.snapshot
    if snap is not None and snap.status == "error":
        return 1
    if snap is not None and snap.status == "cancelled":
        return 130
    return 0
