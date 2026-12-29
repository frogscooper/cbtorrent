"""Modal dialogs: add a torrent, preferences, and create a torrent.

Each dialog validates locally and reports problems inline, in the dialog,
next to the button that failed. None of them write payload files.
"""
from __future__ import annotations

from pathlib import Path

from ..observe import format_bytes
from .settings import (
    ENCRYPTION_LABELS, TRANSPORT_LABELS, Settings,
)

PIECE_SIZES = {
    "Automatic": "auto",
    "256 KiB": 256 * 1024,
    "512 KiB": 512 * 1024,
    "1 MiB": 1024 * 1024,
    "2 MiB": 2 * 1024 * 1024,
    "4 MiB": 4 * 1024 * 1024,
    "8 MiB": 8 * 1024 * 1024,
    "16 MiB": 16 * 1024 * 1024,
}


def _toplevel(parent, theme, title):
    import tkinter as tk
    from tkinter import ttk
    window = tk.Toplevel(parent)
    window.title(title)
    window.transient(parent)
    window.configure(bg=theme.palette.ground)
    body = ttk.Frame(window, padding=(20, 18, 20, 16))
    body.grid(row=0, column=0, sticky="nsew")
    window.columnconfigure(0, weight=1)
    window.rowconfigure(0, weight=1)
    body.columnconfigure(0, weight=1)
    return window, body


def _text(parent, theme, height):
    import tkinter as tk
    p = theme.palette
    widget = tk.Text(parent, height=height, width=24, wrap="none", undo=True,
                     bg=p.sheet, fg=p.ink, insertbackground=p.ink, relief="flat",
                     highlightthickness=1, highlightbackground=p.edge, highlightcolor=p.teal,
                     selectbackground=p.selection, selectforeground=p.ink,
                     padx=6, pady=4, font=theme.fonts["body"])
    return widget


def _modal(window, first_focus):
    window.update_idletasks()
    parent = window.master
    try:
        # Centre over the main window, but never off the top or left of the screen.
        x = parent.winfo_rootx() + (parent.winfo_width() - window.winfo_reqwidth()) // 2
        y = parent.winfo_rooty() + max(40, (parent.winfo_height() - window.winfo_reqheight()) // 3)
        window.geometry(f"+{max(0, x)}+{max(0, y)}")
    except Exception:  # noqa: BLE001 - placement is cosmetic
        pass
    try:
        window.grab_set()
    except Exception:  # noqa: BLE001 - grab fails if the window is not yet viewable
        pass
    first_focus.focus_set()


def describe_source(meta) -> str:
    """One line describing what the user is about to add."""
    from ..magnet import Magnet
    if isinstance(meta, Magnet):
        return (f"Magnet link for “{meta.name}”. Size and files are known once a peer sends them."
                if meta.name and meta.name != meta.info_hash.hex()
                else "Magnet link. Size and files are known once a peer sends them.")
    count = len(meta.files) if meta.multi_file else 1
    files = "1 file" if count == 1 else f"{count} files"
    private = ". Private: trackers only" if meta.private else ""
    return f"{meta.name}, {format_bytes(meta.length)} in {files}{private}."


class AddDialog:
    """Choose a .torrent or paste a magnet link, pick a folder, add to the queue."""

    def __init__(self, parent, session, on_added, *, theme, start_now=False, initial_source=""):
        import tkinter as tk
        from tkinter import filedialog, ttk
        self.session, self.on_added, self.theme = session, on_added, theme
        self.window, body = _toplevel(parent, theme, "Add torrent")
        self.window.resizable(True, False)
        self.window.minsize(460, 0)
        self.source = tk.StringVar(self.window, value=initial_source)
        self.folder = tk.StringVar(self.window, value=str(session.download_folder.absolute()))
        self.start_now = tk.BooleanVar(self.window, value=start_now)
        self.preview = tk.StringVar(self.window)
        self.error = tk.StringVar(self.window)
        self._preview_job = None

        ttk.Label(body, text="Torrent file or magnet link", style="Strong.TLabel").grid(
            row=0, column=0, columnspan=2, sticky="w")
        self.source_entry = ttk.Entry(body, textvariable=self.source, width=60)
        self.source_entry.grid(row=1, column=0, sticky="ew", pady=(4, 0))

        def browse_source():
            chosen = filedialog.askopenfilename(
                parent=self.window, title="Choose a torrent file",
                filetypes=[("Torrent files", "*.torrent"), ("All files", "*.*")])
            if chosen:
                self.source.set(chosen)
        self.browse_button = ttk.Button(body, text="Choose file…", command=browse_source)
        self.browse_button.grid(row=1, column=1, padx=(8, 0), pady=(4, 0), sticky="ew")
        ttk.Label(body, textvariable=self.preview, style="Muted.TLabel", wraplength=480).grid(
            row=2, column=0, columnspan=2, sticky="w", pady=(6, 14))

        ttk.Label(body, text="Save in", style="Strong.TLabel").grid(row=3, column=0, sticky="w")
        self.folder_entry = ttk.Entry(body, textvariable=self.folder)
        self.folder_entry.grid(row=4, column=0, sticky="ew", pady=(4, 0))

        def browse_folder():
            chosen = filedialog.askdirectory(parent=self.window, title="Choose where to save",
                                             initialdir=self.folder.get(), mustexist=False)
            if chosen:
                self.folder.set(chosen)
        self.folder_button = ttk.Button(body, text="Choose…", command=browse_folder)
        self.folder_button.grid(row=4, column=1, padx=(8, 0), pady=(4, 0), sticky="ew")
        ttk.Label(body, text="Remembered for the next torrent you add.", style="Small.TLabel").grid(
            row=5, column=0, columnspan=2, sticky="w", pady=(4, 12))

        self.start_check = ttk.Checkbutton(body, text="Start downloading now",
                                           variable=self.start_now)
        self.start_check.grid(row=6, column=0, columnspan=2, sticky="w")
        ttk.Label(body, textvariable=self.error, style="Error.TLabel", wraplength=480).grid(
            row=7, column=0, columnspan=2, sticky="w", pady=(10, 0))

        actions = ttk.Frame(body)
        actions.grid(row=8, column=0, columnspan=2, sticky="e", pady=(10, 0))
        self.cancel_button = ttk.Button(actions, text="Cancel", command=self.window.destroy)
        self.cancel_button.pack(side="left")
        self.add_button = ttk.Button(actions, text="Add torrent", style="Primary.TButton",
                                     command=self.submit)
        self.add_button.pack(side="left", padx=(8, 0))

        self.window.bind("<Return>", lambda _event: self.submit())
        self.window.bind("<Escape>", lambda _event: self.window.destroy())
        self.source.trace_add("write", lambda *_: self._schedule_preview())
        self._update_preview()
        _modal(self.window, self.source_entry)

    def _schedule_preview(self):
        if self._preview_job is not None:
            self.window.after_cancel(self._preview_job)
        self._preview_job = self.window.after(250, self._update_preview)

    def _update_preview(self):
        from ..magnet import load_source
        self._preview_job = None
        self.error.set("")
        text = self.source.get().strip()
        if not text:
            self.preview.set("Paste a magnet link, or choose a .torrent file.")
            return
        try:
            if not text.lower().startswith("magnet:"):
                path = Path(text).expanduser()
                if not path.is_file():
                    self.preview.set("No file at this path yet.")
                    return
                if path.stat().st_size > 64 * 1024 * 1024:
                    self.preview.set("This file is too large to be a torrent.")
                    return
                text = path
            self.preview.set(describe_source(load_source(text)))
        except (OSError, ValueError) as error:
            self.preview.set(f"Not a usable torrent: {error}")

    def submit(self):
        try:
            source, folder = self.source.get().strip(), self.folder.get().strip()
            if not source:
                raise ValueError("Choose a torrent file or paste a magnet link.")
            if not folder:
                raise ValueError("Choose a folder to save in.")
            if len(folder) > 4096 or "\x00" in folder:
                raise ValueError("That folder path is not valid.")
            folder = Path(folder).expanduser().absolute()
            if folder.exists() and not folder.is_dir():
                raise ValueError("That path is a file. Choose a folder.")
            if not source.lower().startswith("magnet:"):
                source = Path(source).expanduser().absolute()
            item = self.session.add(source, download_folder=folder)
        except (OSError, ValueError) as error:
            message = str(error)
            if message.startswith("torrent already in session"):
                message = "This torrent is already in the list."
            self.error.set(message)
            return
        self.on_added(item, self.start_now.get())
        self.window.destroy()


class PreferencesDialog:
    """Everyday settings on the first page; network details on the next two."""

    def __init__(self, parent, settings: Settings, download_folder: Path, on_save, *, theme):
        import tkinter as tk
        from tkinter import filedialog, ttk
        self.settings, self.on_save, self.theme = settings, on_save, theme
        self.window, body = _toplevel(parent, theme, "Preferences")
        self.window.resizable(True, True)
        self.window.minsize(480, 0)
        s = settings
        v = self.vars = {
            "folder": tk.StringVar(self.window, value=str(Path(download_folder).absolute())),
            "start_on_add": tk.BooleanVar(self.window, value=s.start_on_add),
            "appearance": tk.StringVar(self.window, value=s.appearance),
            "max_connections": tk.StringVar(self.window, value=str(s.max_connections)),
            "listen_port": tk.StringVar(self.window, value=str(s.listen_port)),
            "port_mapping": tk.BooleanVar(self.window, value=s.port_mapping),
            "encryption": tk.StringVar(self.window, value=ENCRYPTION_LABELS[s.encryption]),
            "transport": tk.StringVar(self.window, value=TRANSPORT_LABELS[s.transport]),
            "ipv6": tk.BooleanVar(self.window, value=s.ipv6),
            "use_trackers": tk.BooleanVar(self.window, value=s.use_trackers),
            "use_dht": tk.BooleanVar(self.window, value=s.use_dht),
            "use_lsd": tk.BooleanVar(self.window, value=s.use_lsd),
            "use_pex": tk.BooleanVar(self.window, value=s.use_pex),
            "use_webseeds": tk.BooleanVar(self.window, value=s.use_webseeds),
            "network_priors": tk.BooleanVar(self.window, value=s.network_priors),
            "metadata_timeout": tk.StringVar(self.window, value=f"{s.metadata_timeout:g}"),
            "max_download_rate": tk.StringVar(self.window, value=str(s.max_download_rate)),
            "max_upload_rate": tk.StringVar(self.window, value=str(s.max_upload_rate)),
            "sequential": tk.BooleanVar(self.window, value=s.sequential),
            "bind_host": tk.StringVar(self.window, value=s.bind_host),
        }
        self.error = tk.StringVar(self.window)

        def check(parent, key, text, r, hint=None):
            ttk.Checkbutton(parent, text=text, variable=v[key]).grid(
                row=r, column=0, columnspan=3, sticky="w", pady=(3, 0))
            if hint:
                ttk.Label(parent, text=hint, style="Small.TLabel", wraplength=400).grid(
                    row=r + 1, column=0, columnspan=3, sticky="w", padx=(25, 0), pady=(0, 4))

        def label(parent, text, r, style="TLabel", top=0):
            ttk.Label(parent, text=text, style=style).grid(
                row=r, column=0, columnspan=3, sticky="w", pady=(top, 4))

        # Three short pages instead of one tall form: the first page is what most
        # people ever need; the network pages are there when something is wrong.
        self.tabs = ttk.Notebook(body, style="Page.TNotebook")
        self.tabs.grid(row=0, column=0, sticky="nsew")
        pages = {}
        for key, title in (("general", "General"), ("connection", "Connection"),
                           ("peers", "Finding peers")):
            page = ttk.Frame(self.tabs, padding=(4, 16, 4, 4))
            page.columnconfigure(1, weight=1)
            self.tabs.add(page, text=title)
            pages[key] = page

        g = pages["general"]
        label(g, "Save new torrents in", 0)
        self.folder_entry = ttk.Entry(g, textvariable=v["folder"], width=40)
        self.folder_entry.grid(row=1, column=0, columnspan=2, sticky="ew")

        def browse_folder():
            chosen = filedialog.askdirectory(parent=self.window, title="Choose where to save",
                                             initialdir=v["folder"].get(), mustexist=False)
            if chosen:
                v["folder"].set(chosen)
        ttk.Button(g, text="Choose…", command=browse_folder).grid(row=1, column=2, padx=(8, 0), sticky="ew")
        check(g, "start_on_add", "Start downloading as soon as a torrent is added", 2)
        look = ttk.Frame(g)
        look.grid(row=4, column=0, columnspan=3, sticky="w", pady=(14, 0))
        ttk.Label(look, text="Appearance").pack(side="left", padx=(0, 14))
        for value, text in (("light", "Light"), ("dark", "Dark")):
            ttk.Radiobutton(look, text=text, value=value, variable=v["appearance"]).pack(
                side="left", padx=(0, 14))

        c = pages["connection"]
        ttk.Label(c, text="Maximum connections").grid(row=0, column=0, sticky="w", pady=3)
        self.connections = ttk.Spinbox(c, from_=4, to=128, increment=4, width=6,
                                       textvariable=v["max_connections"])
        self.connections.grid(row=0, column=1, sticky="w", padx=(12, 0), pady=3)
        ttk.Label(c, text="Listening port").grid(row=1, column=0, sticky="w", pady=3)
        ttk.Spinbox(c, from_=0, to=65535, width=6, textvariable=v["listen_port"]).grid(
            row=1, column=1, sticky="w", padx=(12, 0), pady=3)
        ttk.Label(c, text="0 picks a free port each time.", style="Small.TLabel").grid(
            row=2, column=1, columnspan=2, sticky="w", padx=(12, 0))
        check(c, "port_mapping", "Ask the router to forward this port (UPnP / NAT-PMP)", 3)
        ttk.Label(c, text="Encryption").grid(row=4, column=0, sticky="w", pady=(14, 3))
        ttk.Combobox(c, textvariable=v["encryption"], state="readonly", width=30,
                     values=list(ENCRYPTION_LABELS.values())).grid(
            row=4, column=1, columnspan=2, sticky="w", padx=(12, 0), pady=(14, 3))
        ttk.Label(c, text="Connect over").grid(row=5, column=0, sticky="w", pady=3)
        ttk.Combobox(c, textvariable=v["transport"], state="readonly", width=30,
                     values=list(TRANSPORT_LABELS.values())).grid(
            row=5, column=1, columnspan=2, sticky="w", padx=(12, 0), pady=3)
        check(c, "ipv6", "Use IPv6 when available", 6)
        ttk.Label(c, text="Download limit (B/s)").grid(row=7, column=0, sticky="w", pady=(10, 3))
        ttk.Entry(c, width=12, textvariable=v["max_download_rate"]).grid(
            row=7, column=1, sticky="w", padx=(12, 0), pady=(10, 3))
        ttk.Label(c, text="Upload limit (B/s)").grid(row=8, column=0, sticky="w", pady=3)
        ttk.Entry(c, width=12, textvariable=v["max_upload_rate"]).grid(
            row=8, column=1, sticky="w", padx=(12, 0), pady=3)
        ttk.Label(c, text="0 = unlimited", style="Small.TLabel").grid(
            row=8, column=2, sticky="w", padx=(8, 0))
        ttk.Label(c, text="Bind IP (listener)").grid(row=9, column=0, sticky="w", pady=3)
        ttk.Entry(c, width=18, textvariable=v["bind_host"]).grid(
            row=9, column=1, columnspan=2, sticky="w", padx=(12, 0), pady=3)
        check(c, "sequential", "Download pieces sequentially (streaming order)", 10)

        f = pages["peers"]
        label(f, "Private torrents only ever use their trackers.", 0, style="Small.TLabel")
        for r, (key, text) in enumerate((("use_trackers", "Trackers listed in the torrent"),
                                         ("use_dht", "Distributed hash table (DHT)"),
                                         ("use_lsd", "Peers on this local network"),
                                         ("use_pex", "Peer exchange: peers tell each other about peers"),
                                         ("use_webseeds", "Web seeds: HTTP mirrors listed in the torrent")),
                                        start=1):
            check(f, key, text, r)
        label(f, "Extra peers to try, one HOST:PORT per line", 6, top=12)
        self.peers_text = _text(f, theme, 3)
        self.peers_text.insert("1.0", "\n".join(s.extra_peers))
        self.peers_text.grid(row=7, column=0, columnspan=3, sticky="ew")
        wait = ttk.Frame(f)
        wait.grid(row=8, column=0, columnspan=3, sticky="w", pady=(12, 0))
        ttk.Label(wait, text="Wait for a magnet link’s file list for").pack(side="left")
        ttk.Spinbox(wait, from_=5, to=600, increment=5, width=5,
                    textvariable=v["metadata_timeout"]).pack(side="left", padx=8)
        ttk.Label(wait, text="seconds").pack(side="left")
        check(f, "network_priors", "Remember how fast my connection is to tune new downloads", 9,
              hint="Stores only link speed estimates in ~/.cbtorrent, never addresses or names.")

        ttk.Label(body, text="Changes apply to the next download you start.",
                  style="Small.TLabel").grid(row=1, column=0, sticky="w", pady=(14, 0))
        ttk.Label(body, textvariable=self.error, style="Error.TLabel", wraplength=440).grid(
            row=2, column=0, sticky="w", pady=(4, 0))
        actions = ttk.Frame(body)
        actions.grid(row=3, column=0, sticky="ew", pady=(10, 0))
        ttk.Button(actions, text="Restore defaults", style="Link.TButton",
                   command=self.restore_defaults).pack(side="left")
        self.save_button = ttk.Button(actions, text="Save", style="Primary.TButton", command=self.submit)
        self.save_button.pack(side="right")
        ttk.Button(actions, text="Cancel", command=self.window.destroy).pack(side="right", padx=(0, 8))
        self.window.bind("<Escape>", lambda _event: self.window.destroy())
        self.window.bind("<Return>", lambda event: None if event.widget is self.peers_text else self.submit())
        _modal(self.window, self.folder_entry)

    def show_page(self, index):
        self.tabs.select(index)

    def restore_defaults(self):
        d = Settings()
        for key in ("start_on_add", "appearance", "port_mapping", "ipv6", "use_trackers", "use_dht",
                    "use_lsd", "use_pex", "use_webseeds", "network_priors", "sequential"):
            self.vars[key].set(getattr(d, key))
        self.vars["max_connections"].set(str(d.max_connections))
        self.vars["listen_port"].set(str(d.listen_port))
        self.vars["max_download_rate"].set(str(d.max_download_rate))
        self.vars["max_upload_rate"].set(str(d.max_upload_rate))
        self.vars["bind_host"].set(d.bind_host)
        self.vars["metadata_timeout"].set(f"{d.metadata_timeout:g}")
        self.vars["encryption"].set(ENCRYPTION_LABELS[d.encryption])
        self.vars["transport"].set(TRANSPORT_LABELS[d.transport])
        self.peers_text.delete("1.0", "end")
        self.error.set("Defaults restored. Save to keep them.")

    def collect(self) -> tuple[Settings, Path]:
        v = self.vars
        folder = v["folder"].get().strip()
        if not folder or len(folder) > 4096 or "\x00" in folder:
            raise ValueError("Choose a folder to save new torrents in.")
        folder = Path(folder).expanduser().absolute()
        if folder.exists() and not folder.is_dir():
            raise ValueError("The save folder is a file. Choose a folder.")
        by_label = {label: key for key, label in ENCRYPTION_LABELS.items()}
        by_transport = {label: key for key, label in TRANSPORT_LABELS.items()}
        try:
            timeout = float(v["metadata_timeout"].get())
        except ValueError:
            raise ValueError("Magnet wait must be a number of seconds.") from None
        settings = self.settings.with_changes(
            appearance=v["appearance"].get(),
            start_on_add=bool(v["start_on_add"].get()),
            max_connections=v["max_connections"].get(),
            listen_port=v["listen_port"].get(),
            port_mapping=bool(v["port_mapping"].get()),
            encryption=by_label.get(v["encryption"].get(), "auto"),
            transport=by_transport.get(v["transport"].get(), "auto"),
            ipv6=bool(v["ipv6"].get()),
            use_trackers=bool(v["use_trackers"].get()),
            use_dht=bool(v["use_dht"].get()),
            use_lsd=bool(v["use_lsd"].get()),
            use_pex=bool(v["use_pex"].get()),
            use_webseeds=bool(v["use_webseeds"].get()),
            network_priors=bool(v["network_priors"].get()),
            extra_peers=self.peers_text.get("1.0", "end"),
            metadata_timeout=timeout,
            max_download_rate=v["max_download_rate"].get(),
            max_upload_rate=v["max_upload_rate"].get(),
            sequential=bool(v["sequential"].get()),
            bind_host=v["bind_host"].get(),
        )
        return settings, folder

    def submit(self):
        try:
            settings, folder = self.collect()
            self.on_save(settings, folder)
        except (OSError, ValueError, TypeError) as error:
            text = str(error).lower()
            if "peer" in text or "magnet" in text:
                self.show_page(2)
            elif "port" in text or "connection" in text:
                self.show_page(1)
            self.error.set(str(error))
            return
        self.window.destroy()


class CreateDialog:
    """Hash a file or folder into a new .torrent, off the UI thread."""

    def __init__(self, parent, *, theme, on_created=None, open_folder=None):
        import tkinter as tk
        from tkinter import filedialog, ttk
        self.theme, self.on_created, self.open_folder = theme, on_created, open_folder
        self.window, body = _toplevel(parent, theme, "Create torrent")
        self.window.resizable(True, False)
        self.window.minsize(480, 0)
        self.source = tk.StringVar(self.window)
        self.destination = tk.StringVar(self.window)
        self.piece_size = tk.StringVar(self.window, value="Automatic")
        self.message = tk.StringVar(self.window)
        self.job = None
        self.created: Path | None = None

        ttk.Label(body, text="Files to share", style="Strong.TLabel").grid(
            row=0, column=0, columnspan=3, sticky="w")
        self.source_entry = ttk.Entry(body, textvariable=self.source, width=40)
        self.source_entry.grid(row=1, column=0, sticky="ew", pady=(4, 0))

        def chose(path):
            if path:
                self.source.set(path)
                if not self.destination.get().strip():
                    source = Path(path)
                    self.destination.set(str(source.parent / f"{source.name}.torrent"))
        ttk.Button(body, text="File…", command=lambda: chose(filedialog.askopenfilename(
            parent=self.window, title="Choose a file to share"))).grid(row=1, column=1, padx=(8, 0), pady=(4, 0))
        ttk.Button(body, text="Folder…", command=lambda: chose(filedialog.askdirectory(
            parent=self.window, title="Choose a folder to share", mustexist=True))).grid(
            row=1, column=2, padx=(6, 0), pady=(4, 0))

        ttk.Label(body, text="Trackers, one per line (optional)", style="Strong.TLabel").grid(
            row=2, column=0, columnspan=3, sticky="w", pady=(14, 4))
        self.trackers = _text(body, theme, 3)
        self.trackers.grid(row=3, column=0, columnspan=3, sticky="ew")
        ttk.Label(body, text="Without trackers, peers find it through DHT and magnet links.",
                  style="Small.TLabel").grid(row=4, column=0, columnspan=3, sticky="w", pady=(4, 0))

        size_row = ttk.Frame(body)
        size_row.grid(row=5, column=0, columnspan=3, sticky="w", pady=(14, 0))
        ttk.Label(size_row, text="Piece size").pack(side="left")
        ttk.Combobox(size_row, textvariable=self.piece_size, values=list(PIECE_SIZES),
                     state="readonly", width=12).pack(side="left", padx=(12, 0))

        ttk.Label(body, text="Save torrent as", style="Strong.TLabel").grid(
            row=6, column=0, columnspan=3, sticky="w", pady=(14, 4))
        ttk.Entry(body, textvariable=self.destination).grid(row=7, column=0, sticky="ew")

        def choose_destination():
            chosen = filedialog.asksaveasfilename(
                parent=self.window, title="Save torrent as", defaultextension=".torrent",
                filetypes=[("Torrent files", "*.torrent")],
                initialfile=Path(self.destination.get() or "new.torrent").name)
            if chosen:
                self.destination.set(chosen)
        ttk.Button(body, text="Choose…", command=choose_destination).grid(
            row=7, column=1, columnspan=2, padx=(8, 0), sticky="ew")

        self.progress = ttk.Progressbar(body, mode="indeterminate")
        self.status = ttk.Label(body, textvariable=self.message, style="Muted.TLabel", wraplength=460)
        self.status.grid(row=9, column=0, columnspan=3, sticky="w", pady=(12, 0))
        actions = ttk.Frame(body)
        actions.grid(row=10, column=0, columnspan=3, sticky="e", pady=(12, 0))
        self.show_button = ttk.Button(actions, text="Show in folder", command=self.show)
        self.close_button = ttk.Button(actions, text="Cancel", command=self.close)
        self.close_button.pack(side="left")
        self.create_button = ttk.Button(actions, text="Create torrent", style="Primary.TButton",
                                        command=self.submit)
        self.create_button.pack(side="left", padx=(8, 0))
        self.progress_row = 8
        self.window.bind("<Escape>", lambda _event: self.close())
        self.window.protocol("WM_DELETE_WINDOW", self.close)
        _modal(self.window, self.source_entry)

    def collect(self):
        source = self.source.get().strip()
        destination = self.destination.get().strip()
        if not source:
            raise ValueError("Choose a file or folder to share.")
        source = Path(source).expanduser()
        if not source.exists():
            raise ValueError("Nothing exists at that path.")
        if not destination:
            raise ValueError("Choose where to save the torrent.")
        destination = Path(destination).expanduser()
        if destination.suffix.lower() != ".torrent":
            destination = destination.with_name(destination.name + ".torrent")
        if destination.exists():
            raise ValueError(f"{destination.name} already exists. Choose another name.")
        trackers = [line.strip() for line in self.trackers.get("1.0", "end").splitlines() if line.strip()]
        for url in trackers:
            if not url.lower().startswith(("http://", "https://", "udp://")):
                raise ValueError(f"“{url[:60]}” is not a tracker address (http, https, or udp).")
        if len(trackers) > 64:
            raise ValueError("Use at most 64 trackers.")
        return source, destination, trackers, PIECE_SIZES.get(self.piece_size.get(), "auto")

    def submit(self):
        from ..metainfo import create
        from .controller import BackgroundJob
        if self.job is not None:
            return
        try:
            source, destination, trackers, piece = self.collect()
        except (OSError, ValueError) as error:
            self.status.configure(style="Error.TLabel")
            self.message.set(str(error))
            return
        self.status.configure(style="Muted.TLabel")
        self.message.set(f"Hashing {source.name}. Large folders take a while; you can keep this open.")
        self.create_button.state(["disabled"])
        self.progress.grid(row=self.progress_row, column=0, columnspan=3, sticky="ew", pady=(14, 0))
        self.progress.start(12)
        self.job = BackgroundJob(create, source, destination, piece_length=piece, trackers=trackers)
        self.destination_path = destination
        self.window.after(100, self._poll)

    def _poll(self):
        if not self.window.winfo_exists():
            return
        if not self.job.done:
            self.window.after(100, self._poll)
            return
        self.progress.stop()
        self.progress.grid_remove()
        job, self.job = self.job, None
        if job.error is not None:
            self.create_button.state(["!disabled"])
            self.status.configure(style="Error.TLabel")
            self.message.set(f"Could not create the torrent: {job.error}")
            return
        self.created = self.destination_path
        torrent = job.result
        self.message.set(f"Saved {self.created.name}: {format_bytes(torrent.length)}, "
                         f"{len(torrent.hashes)} pieces.")
        self.create_button.pack_forget()
        self.close_button.configure(text="Done", style="Primary.TButton")
        if self.open_folder is not None:
            self.show_button.pack(side="left", before=self.close_button, padx=(0, 8))
        if self.on_created is not None:
            self.on_created(self.created)

    def show(self):
        if self.created is not None and self.open_folder is not None:
            self.open_folder(self.created.parent)

    def close(self):
        # A running hash is a daemon thread; it finishes or dies with the process.
        self.window.destroy()
