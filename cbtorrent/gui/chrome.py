"""Visual system for the desktop GUI: palette, type scale, and ttk styles.

The palette comes from the packaged logo (``assets/logo.svg``): paper ground,
charcoal ink, and the single teal peer dot. Teal marks the one thing that is
moving (the active transfer and focus); everything else is ink on paper.
Brick is reserved for failures.
"""
from __future__ import annotations

from dataclasses import dataclass

from ..policy import FlowNetPolicy

POLICIES = {
    "flownet": FlowNetPolicy,
}


@dataclass(frozen=True)
class Palette:
    ground: str      # window background
    sheet: str       # lists, fields, the selected tab
    ink: str         # primary text and finished progress
    graphite: str    # secondary text
    rule: str        # hairlines and empty dots
    edge: str        # outlines of things you can press or type into
    teal: str        # active transfer, focus, selection edge
    selection: str   # selected row fill
    brick: str       # errors only
    on_ink: str      # text on an ink-filled button


PALETTES = {
    "light": Palette(ground="#F7F4EE", sheet="#FFFDF9", ink="#2C2D2F", graphite="#6C6D70",
                     rule="#DED8CC", edge="#B3AC9F", teal="#3F787F", selection="#E1ECEC", brick="#A8443A",
                     on_ink="#F7F4EE"),
    "dark": Palette(ground="#232426", sheet="#2C2D2F", ink="#EEEAE2", graphite="#A3A4A7",
                    rule="#45474B", edge="#6A6C71", teal="#74AEB5", selection="#33494C", brick="#E07A6E",
                    on_ink="#232426"),
}

# Preferred UI families, first installed wins. All have tabular figures by
# default or close to it, which keeps live rates from jittering.
_FAMILIES = ("Inter", "Adwaita Sans", "Segoe UI", "SF Pro Text", ".AppleSystemUIFont",
             "Helvetica Neue", "Cantarell", "Noto Sans", "DejaVu Sans")

# Points, on a 1.25 ratio from the 10pt body: 8, 10, 12.5, 16, 24.
TYPE_SCALE = {"small": 8, "body": 10, "heading": 12, "title": 16, "figure": 24}


class Theme:
    """Owns named fonts and the active palette; widgets register for repaints."""

    def __init__(self, root, appearance="light"):
        import tkinter.font as tkfont
        self.root = root
        self.palette = PALETTES.get(appearance, PALETTES["light"])
        self.appearance = appearance if appearance in PALETTES else "light"
        available = set(tkfont.families(root))
        family = next((name for name in _FAMILIES if name in available),
                      tkfont.nametofont("TkDefaultFont", root).actual("family"))
        self.family = family
        self.fonts = {}
        for name, size in TYPE_SCALE.items():
            weight = "bold" if name in ("heading", "title", "figure") else "normal"
            self.fonts[name] = tkfont.Font(root, family=family, size=size, weight=weight)
        self.fonts["strong"] = tkfont.Font(root, family=family, size=TYPE_SCALE["body"],
                                           weight="bold")
        self._listeners = []
        self.apply()

    def on_change(self, callback):
        self._listeners.append(callback)
        callback(self.palette)

    def set_appearance(self, appearance):
        if appearance not in PALETTES or appearance == self.appearance:
            return
        self.appearance = appearance
        self.palette = PALETTES[appearance]
        self.apply()
        for callback in list(self._listeners):
            try:
                callback(self.palette)
            except Exception:  # noqa: BLE001 - a destroyed widget must not stop the others
                self._listeners.remove(callback)

    def apply(self):
        from tkinter import ttk
        import tkinter as tk
        p, f, root = self.palette, self.fonts, self.root
        root.configure(bg=p.ground)
        style = ttk.Style(root)
        try:
            style.theme_use("clam")
        except tk.TclError:
            pass

        style.configure(".", background=p.ground, foreground=p.ink, font=f["body"],
                        bordercolor=p.rule, lightcolor=p.ground, darkcolor=p.ground,
                        troughcolor=p.ground, focuscolor=p.teal, selectbackground=p.selection,
                        selectforeground=p.ink, fieldbackground=p.sheet, insertcolor=p.ink)
        style.configure("TFrame", background=p.ground)
        style.configure("Sheet.TFrame", background=p.sheet)
        style.configure("Rule.TFrame", background=p.rule)

        for prefix, bg in (("", p.ground), ("Sheet.", p.sheet)):
            style.configure(f"{prefix}TLabel", background=bg, foreground=p.ink, font=f["body"])
            style.configure(f"{prefix}Muted.TLabel", background=bg, foreground=p.graphite, font=f["body"])
            style.configure(f"{prefix}Small.TLabel", background=bg, foreground=p.graphite, font=f["small"])
            style.configure(f"{prefix}Strong.TLabel", background=bg, foreground=p.ink, font=f["strong"])
            style.configure(f"{prefix}Heading.TLabel", background=bg, foreground=p.ink, font=f["heading"])
            style.configure(f"{prefix}Title.TLabel", background=bg, foreground=p.ink, font=f["title"])
            style.configure(f"{prefix}Figure.TLabel", background=bg, foreground=p.ink, font=f["figure"])
            style.configure(f"{prefix}Error.TLabel", background=bg, foreground=p.brick, font=f["body"])
            style.configure(f"{prefix}Active.TLabel", background=bg, foreground=p.teal, font=f["strong"])

        # Buttons: one ink-filled primary per surface, quiet outlined secondaries.
        style.configure("TButton", background=p.ground, foreground=p.ink, bordercolor=p.edge,
                        lightcolor=p.ground, darkcolor=p.ground, padding=(12, 5), relief="solid",
                        borderwidth=1,
                        focusthickness=1, focuscolor=p.teal, font=f["body"])
        style.map("TButton",
                  background=[("disabled", p.ground), ("pressed", p.rule), ("active", p.sheet)],
                  foreground=[("disabled", p.edge)],
                  bordercolor=[("disabled", p.rule), ("focus", p.teal), ("active", p.ink)])
        style.configure("Primary.TButton", background=p.ink, foreground=p.on_ink, bordercolor=p.ink,
                        lightcolor=p.ink, darkcolor=p.ink, font=f["strong"])
        style.map("Primary.TButton",
                  background=[("disabled", p.rule), ("pressed", p.teal), ("active", p.teal)],
                  foreground=[("disabled", p.ground)],
                  bordercolor=[("focus", p.teal), ("active", p.teal)],
                  lightcolor=[("active", p.teal)], darkcolor=[("active", p.teal)])
        style.configure("Link.TButton", background=p.ground, foreground=p.teal, bordercolor=p.ground,
                        padding=(0, 2), relief="flat", font=f["body"])
        style.map("Link.TButton", background=[("active", p.ground)],
                  foreground=[("disabled", p.rule), ("active", p.ink)],
                  bordercolor=[("focus", p.teal)])
        style.configure("TMenubutton", background=p.ground, foreground=p.ink, bordercolor=p.edge,
                        arrowcolor=p.graphite, padding=(10, 5), relief="flat", font=f["body"])
        style.map("TMenubutton", background=[("active", p.sheet)],
                  bordercolor=[("focus", p.teal), ("active", p.graphite)],
                  foreground=[("disabled", p.rule)])

        for name in ("TCheckbutton", "TRadiobutton"):
            style.configure(name, background=p.ground, foreground=p.ink, indicatorbackground=p.sheet,
                            indicatorforeground=p.ink, upperbordercolor=p.edge,
                            lowerbordercolor=p.edge, focuscolor=p.teal, font=f["body"],
                            indicatorsize=15, indicatormargin=(0, 2, 8, 2), padding=(0, 2))
            style.map(name, background=[("active", p.ground)],
                      indicatorbackground=[("selected", p.ink), ("pressed", p.rule)],
                      indicatorforeground=[("selected", p.on_ink)],
                      foreground=[("disabled", p.graphite)])
        for name in ("TEntry", "TCombobox", "TSpinbox"):
            style.configure(name, fieldbackground=p.sheet, foreground=p.ink, bordercolor=p.edge,
                            lightcolor=p.sheet, darkcolor=p.sheet, arrowcolor=p.graphite,
                            background=p.ground, padding=4, insertcolor=p.ink)
            style.map(name, bordercolor=[("focus", p.teal)], lightcolor=[("focus", p.teal)],
                      fieldbackground=[("readonly", p.sheet), ("disabled", p.ground)],
                      foreground=[("disabled", p.graphite)])
        root.option_add("*TCombobox*Listbox.background", p.sheet)
        root.option_add("*TCombobox*Listbox.foreground", p.ink)
        root.option_add("*TCombobox*Listbox.selectBackground", p.selection)
        root.option_add("*TCombobox*Listbox.selectForeground", p.ink)

        style.configure("Treeview", background=p.sheet, fieldbackground=p.sheet, foreground=p.ink,
                        bordercolor=p.rule, lightcolor=p.sheet, darkcolor=p.sheet,
                        rowheight=max(26, f["body"].metrics("linespace") + 12), font=f["body"])
        style.map("Treeview", background=[("selected", p.selection)],
                  foreground=[("selected", p.ink)])
        style.configure("Treeview.Heading", background=p.ground, foreground=p.graphite,
                        bordercolor=p.rule, lightcolor=p.ground, darkcolor=p.ground,
                        relief="flat", padding=(6, 4), font=f["small"])
        style.map("Treeview.Heading", background=[("active", p.ground)])

        style.configure("TNotebook", background=p.ground, bordercolor=p.rule, tabmargins=(0, 0, 0, 0),
                        lightcolor=p.ground, darkcolor=p.ground)
        style.configure("TNotebook.Tab", background=p.ground, foreground=p.graphite, bordercolor=p.rule,
                        lightcolor=p.ground, darkcolor=p.ground, padding=(14, 6), font=f["body"])
        style.map("TNotebook.Tab", background=[("selected", p.sheet), ("active", p.ground)],
                  foreground=[("selected", p.ink), ("active", p.ink)],
                  lightcolor=[("selected", p.sheet)],
                  expand=[("selected", (0, 0, 0, 0))])

        # Dialog pages sit on the window ground, so their selected tab does too.
        style.configure("Page.TNotebook", background=p.ground, bordercolor=p.rule,
                        lightcolor=p.ground, darkcolor=p.ground, tabmargins=(0, 0, 0, 0))
        style.configure("Page.TNotebook.Tab", background=p.ground, foreground=p.graphite,
                        bordercolor=p.ground, lightcolor=p.ground, darkcolor=p.ground,
                        padding=(0, 6, 22, 6), font=f["body"])
        style.map("Page.TNotebook.Tab", background=[("selected", p.ground)],
                  foreground=[("selected", p.ink), ("active", p.ink)],
                  font=[("selected", f["strong"])],
                  bordercolor=[("selected", p.ground)],
                  expand=[("selected", (0, 0, 0, 0))])

        style.configure("Vertical.TScrollbar", background=p.ground, troughcolor=p.sheet,
                        bordercolor=p.sheet, lightcolor=p.ground, darkcolor=p.ground,
                        arrowcolor=p.graphite, gripcount=0)
        style.map("Vertical.TScrollbar", background=[("active", p.rule)])
        style.configure("Horizontal.TProgressbar", background=p.teal, troughcolor=p.rule,
                        bordercolor=p.rule, lightcolor=p.teal, darkcolor=p.teal, thickness=4)

        for pattern in ("*Menu", "*Toplevel*Menu"):
            root.option_add(f"{pattern}.background", p.sheet)
            root.option_add(f"{pattern}.foreground", p.ink)
            root.option_add(f"{pattern}.activeBackground", p.selection)
            root.option_add(f"{pattern}.activeForeground", p.ink)
            root.option_add(f"{pattern}.disabledForeground", p.rule)
            root.option_add(f"{pattern}.relief", "flat")
        root.option_add("*Menu.font", f["body"])

    def style_menu(self, menu):
        """Menus already built before an appearance change need direct colours."""
        p = self.palette
        menu.configure(bg=p.sheet, fg=p.ink, activebackground=p.selection,
                       activeforeground=p.ink, disabledforeground=p.rule, bd=0,
                       relief="flat", font=self.fonts["body"])
