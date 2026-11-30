"""Packaged window icon for the desktop GUI.

The mark is the approved catboy ``cb`` ligature. Raster sizes are used as
shipped: the 16px and 32px files omit the black peer dots so the letters
still read. A missing or unreadable image must not stop the window from
opening, and must not turn into the no-display ``SystemExit``.
"""
from __future__ import annotations

import sys
from importlib.resources import files
from pathlib import Path

# Smallest first so a window manager that keeps one image still gets a legible
# size. 512 and 1024 are for README/social use, not the live window.
_PNG_NAMES = ("icon-16.png", "icon-32.png", "icon-48.png", "icon-64.png", "icon-256.png")
_ICO_NAME = "logo.ico"

# ``as_file`` contexts for non-filesystem loaders, kept for the process lifetime.
_HELD: list[object] = []


def _existing_asset(name: str) -> Path | None:
    resource = files("cbtorrent").joinpath("assets", name)
    try:
        if not resource.is_file():
            return None
    except OSError:
        return None
    if isinstance(resource, Path):
        return resource
    from importlib.resources import as_file

    context = as_file(resource)
    path = Path(context.__enter__())
    _HELD.append(context)
    return path


def apply_window_icon(root) -> None:
    """Show the packaged mark on ``root`` and as the default for child windows.

    PNG via ``iconphoto`` on every platform. On Windows, also ``iconbitmap``
    with the multi-size ICO, which is the path the taskbar actually uses.
    """
    try:
        pngs = [path for name in _PNG_NAMES if (path := _existing_asset(name)) is not None]
        ico = _existing_asset(_ICO_NAME) if sys.platform == "win32" else None
        if not pngs and ico is None:
            return
        import tkinter as tk

        images = [tk.PhotoImage(file=str(path)) for path in pngs]
        if images:
            # True sets the application default, so later Toplevel dialogs inherit it.
            root.iconphoto(True, *images)
            root._cbtorrent_icon_images = images
        if ico is not None:
            root.iconbitmap(default=str(ico))
    except Exception:
        return
