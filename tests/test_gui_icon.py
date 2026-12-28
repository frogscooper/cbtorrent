"""Window icon and packaged logo assets. No display and no tkinter stay non-fatal."""
import gc
import os
import struct
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from cbtorrent.gui.icons import apply_window_icon
from cbtorrent.gui.queue_window import create_window

ASSET_NAMES = (
    "logo.svg",
    "logo-transparent.svg",
    "logo.ico",
    "icon-16.png",
    "icon-32.png",
    "icon-48.png",
    "icon-64.png",
    "icon-256.png",
    "icon-256-transparent.png",
    "icon-512.png",
    "icon-512-transparent.png",
    "icon-1024.png",
    "social.png",
)

PNG_SIZES = {
    "icon-16.png": (16, 16),
    "icon-32.png": (32, 32),
    "icon-48.png": (48, 48),
    "icon-64.png": (64, 64),
    "icon-256.png": (256, 256),
    "icon-256-transparent.png": (256, 256),
    "icon-512.png": (512, 512),
    "icon-512-transparent.png": (512, 512),
    "icon-1024.png": (1024, 1024),
    "social.png": (1280, 640),
}


def _png_size(data: bytes) -> tuple[int, int]:
    if data[:8] != b"\x89PNG\r\n\x1a\n":
        raise AssertionError("not a png")
    return struct.unpack(">II", data[16:24])


def _gui_unavailable(testcase, reason):
    if os.environ.get("CBTORRENT_REQUIRE_GUI_TESTS") == "1":
        testcase.fail(reason)
    testcase.skipTest(reason)


def _import_tk(testcase):
    try:
        import tkinter as tk
    except ImportError as error:
        _gui_unavailable(testcase, f"tkinter is not installed: {error}")
        return None
    return tk


def _require_display(testcase):
    tk = _import_tk(testcase)
    if tk is None:
        return
    try:
        probe = tk.Tk()
    except tk.TclError as error:
        _gui_unavailable(testcase, f"no display: {error}")
        return
    probe.destroy()


def _tk_root(testcase):
    tk = _import_tk(testcase)
    if tk is None:
        return None
    try:
        root = tk.Tk()
    except tk.TclError as error:
        _gui_unavailable(testcase, f"no display: {error}")
        return None
    root.withdraw()
    testcase.addCleanup(root.destroy)
    return root


class LogoAssetTests(unittest.TestCase):
    def test_packaged_logo_files_resolve_from_the_package(self):
        from importlib.resources import files

        assets = files("cbtorrent").joinpath("assets")
        for name in ASSET_NAMES:
            resource = assets.joinpath(name)
            self.assertTrue(resource.is_file(), name)
            data = resource.read_bytes()
            self.assertGreater(len(data), 32, name)
            if name in PNG_SIZES:
                self.assertEqual(_png_size(data), PNG_SIZES[name], name)
        svg = assets.joinpath("logo.svg").read_text(encoding="utf-8")
        self.assertIn('fill="#F7F4EE"', svg)
        self.assertIn('fill="#2C2D2F"', svg)
        self.assertIn("#3F787F", svg)

    def test_readme_logo_is_a_sized_repo_image(self):
        readme = Path(__file__).resolve().parents[1] / "README.md"
        text = readme.read_text(encoding="utf-8")
        head, _, _rest = text.partition("A from-scratch")
        self.assertTrue(head.startswith("# cbtorrent\n"), head[:80])
        self.assertIn('src="cbtorrent/assets/logo.svg"', head)
        self.assertIn('width="240"', head)
        self.assertNotIn("icon-1024.png", head)
        image = Path(__file__).resolve().parents[1] / "cbtorrent" / "assets" / "logo.svg"
        self.assertTrue(image.is_file())


class WindowIconTests(unittest.TestCase):
    def test_missing_assets_do_not_raise(self):
        class Missing:
            def joinpath(self, *_parts):
                return self

            def is_file(self):
                return False

        with patch("cbtorrent.gui.icons.files", return_value=Missing()):
            apply_window_icon(object())

    def test_png_failure_is_ignored(self):
        root = _tk_root(self)
        import tkinter as tk

        with patch("tkinter.PhotoImage", side_effect=tk.TclError("bad png")):
            apply_window_icon(root)
        self.assertFalse(hasattr(root, "_cbtorrent_icon_images"))

    def test_apply_window_icon_uses_small_pngs_and_default_flag(self):
        root = _tk_root(self)
        import tkinter as tk

        calls = []
        original = tk.Wm.iconphoto

        def spy(self, default=False, *args):
            calls.append((default, args))
            return original(self, default, *args)

        with patch.object(tk.Wm, "iconphoto", spy):
            apply_window_icon(root)
        self.assertEqual(len(calls), 1)
        self.assertIs(calls[0][0], True)
        self.assertGreaterEqual(len(calls[0][1]), 4)
        images = root._cbtorrent_icon_images
        self.assertEqual([image.width() for image in images[:2]], [16, 32])
        self.assertGreaterEqual(len(images), 4)

    def test_windows_iconbitmap_uses_packaged_ico(self):
        root = _tk_root(self)

        class Host:
            def iconphoto(self, default, *images):
                self.default = default
                self.images = images

            def iconbitmap(self, bitmap=None, default=None):
                self.bitmap = bitmap
                self.ico_default = default

        host = Host()
        with patch("cbtorrent.gui.icons.sys.platform", "win32"):
            apply_window_icon(host)
        self.assertIs(host.default, True)
        self.assertEqual(host.images[0].width(), 16)
        self.assertTrue(str(host.ico_default).endswith("logo.ico"))
        self.assertTrue(Path(host.ico_default).is_file())

    def test_other_platforms_do_not_pass_ico_to_iconbitmap(self):
        root = _tk_root(self)

        class Host:
            def __init__(self):
                self.bitmaps = []

            def iconphoto(self, default, *images):
                self.default = default
                self.images = images

            def iconbitmap(self, bitmap=None, default=None):
                self.bitmaps.append((bitmap, default))

        host = Host()
        with patch("cbtorrent.gui.icons.sys.platform", "linux"):
            apply_window_icon(host)
        self.assertEqual(host.bitmaps, [])
        self.assertIs(host.default, True)
        root.update_idletasks()


class CreateWindowIconTests(unittest.TestCase):
    def test_missing_tkinter_is_still_a_clean_exit(self):
        real_import = __import__

        def guarded(name, globals=None, locals=None, fromlist=(), level=0):
            if name == "tkinter" or name.startswith("tkinter."):
                raise ImportError("simulated missing tkinter")
            return real_import(name, globals, locals, fromlist, level)

        with patch("builtins.__import__", guarded):
            with self.assertRaises(SystemExit) as caught:
                create_window()
        self.assertIn("tkinter", str(caught.exception))

    def test_display_failure_is_still_a_clean_exit(self):
        tk = _import_tk(self)

        with patch.object(tk, "Tk", side_effect=tk.TclError("no display")):
            with self.assertRaises(SystemExit) as caught:
                create_window()
        message = str(caught.exception).lower()
        self.assertIn("display", message)
        self.assertIn("tkinter", message)

    def test_broken_icon_does_not_report_no_display(self):
        _require_display(self)
        import tkinter as tk

        with tempfile.TemporaryDirectory() as tmp:
            with patch("tkinter.PhotoImage", side_effect=tk.TclError("bad png")):
                window = create_window(
                    session_path=Path(tmp) / "session.json",
                    use_dht=False,
                    use_trackers=False,
                    port_mapping=False,
                )
            # Runs after close: frees the window's Tk interpreter on this thread.
            # Python 3.11 aborts if a later GC pass frees it on a worker thread.
            self.addCleanup(gc.collect)
            self.addCleanup(window.close)
            self.assertEqual(window.root.title(), "cbtorrent")
            self.assertFalse(hasattr(window.root, "_cbtorrent_icon_images"))

    def test_create_window_shows_packaged_icon(self):
        _require_display(self)
        with tempfile.TemporaryDirectory() as tmp:
            window = create_window(
                session_path=Path(tmp) / "session.json",
                use_dht=False,
                use_trackers=False,
                port_mapping=False,
            )
            # Runs after close: frees the window's Tk interpreter on this thread.
            # Python 3.11 aborts if a later GC pass frees it on a worker thread.
            self.addCleanup(gc.collect)
            self.addCleanup(window.close)
            images = window.root._cbtorrent_icon_images
            self.assertEqual([image.width() for image in images[:2]], [16, 32])
            self.assertEqual(window.root.title(), "cbtorrent")
