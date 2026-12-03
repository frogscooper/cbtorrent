"""Small custom widgets drawn on a Canvas."""
from __future__ import annotations

import tkinter as tk

DOT = 8          # finished/empty dot diameter, px
LEAD = 12        # the leading dot, echoing the larger teal dot in the logo
GAP = 6
MAX_DOTS = 40    # about the logo's ring; more reads as texture, not progress
MIN_DOTS = 10


class DotMeter(tk.Canvas):
    """Progress as a row of dots, the way the logo draws its peer ring.

    It shows a fraction only: dots are not pieces. Finished dots are ink, the
    leading dot is teal while a transfer is running, and the remainder is drawn
    as hairline rings. Complete turns every dot teal; failure marks the leading
    dot in brick so the stopping point stays visible. The percentage is drawn
    right after the last dot so the two read as one figure.
    """

    def __init__(self, master, theme, **kwargs):
        figure = theme.fonts["figure"]
        self._height = max(LEAD, figure.metrics("linespace")) + 4
        super().__init__(master, height=self._height, highlightthickness=0, bd=0, **kwargs)
        self.theme = theme
        self._state = (0.0, "idle", "")
        self._drawn = None
        self.bind("<Configure>", lambda _event: self._draw(force=True))
        theme.on_change(lambda palette: (self.configure(bg=palette.ground), self._draw(force=True)))

    def set(self, fraction: float, state: str = "idle", label: str = ""):
        """``state`` is idle, running, complete, or error."""
        fraction = 0.0 if fraction != fraction else max(0.0, min(1.0, float(fraction)))
        self._state = (fraction, state, label)
        self._draw()

    def _draw(self, force=False):
        fraction, state, label = self._state
        figure = self.theme.fonts["figure"]
        width = max(self.winfo_width(), 1)
        label_room = figure.measure("100.0%") + 20
        fit = (width - label_room - (LEAD - DOT) + GAP) // (DOT + GAP)
        count = int(max(MIN_DOTS, min(MAX_DOTS, fit)))
        filled = count if state == "complete" else int(fraction * count + 1e-9)
        key = (width, count, filled, state, label, self.theme.palette)
        if key == self._drawn and not force:
            return
        self._drawn = key
        p = self.theme.palette
        self.delete("all")
        mid = self._height / 2
        x = 0.0
        for index in range(count):
            leading = index == filled and state in ("running", "error") and filled < count
            size = LEAD if leading else DOT
            top = mid - size / 2
            if state == "complete":
                fill, outline = p.teal, p.teal
            elif index < filled:
                fill, outline = p.ink, p.ink
            elif leading:
                colour = p.brick if state == "error" else p.teal
                fill, outline = colour, colour
            else:
                fill, outline = "", p.rule
            self.create_oval(x, top, x + size, top + size, fill=fill, outline=outline, width=1.2)
            x += size + GAP
        if label:
            self.create_text(x + 12, mid, text=label, anchor="w", font=figure, fill=p.ink)
