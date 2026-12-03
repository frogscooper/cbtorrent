"""Desktop GUI workflows through real Tk widgets, with local loopback fixtures only.

Skipped without tkinter or a display unless CBTORRENT_REQUIRE_GUI_TESTS=1.
"""
import asyncio
import gc
import json
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import PropertyMock, patch

from cbtorrent.metainfo import Torrent, create


def _require_display(testcase):
    def unavailable(reason):
        if os.environ.get("CBTORRENT_REQUIRE_GUI_TESTS") == "1":
            testcase.fail(reason)
        testcase.skipTest(reason)
    try:
        import tkinter as tk
    except ImportError as error:
        unavailable(f"tkinter is not installed: {error}")
    try:
        probe = tk.Tk()
    except tk.TclError as error:
        unavailable(f"no display: {error}")
    probe.destroy()


QUIET = dict(use_dht=False, use_trackers=False, use_lsd=False, port_mapping=False)


class GuiWorkflowTests(unittest.TestCase):
    def setUp(self):
        _require_display(self)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.session_path = self.root / "state" / "session.json"

    def make_torrent(self, name="payload.bin", size=3 * 16384 + 100):
        data = bytes((i * 31 + 7) % 251 for i in range(size))
        (self.root / name).write_bytes(data)
        torrent = create(self.root / name, self.root / f"{name}.torrent", piece_length=16384)
        return torrent, data

    def open_window(self, settings=None, **kwargs):
        from cbtorrent.gui.queue_window import create_window
        if settings is not None:
            self.session_path.parent.mkdir(parents=True, exist_ok=True)
            self.session_path.write_text(json.dumps({
                "version": 2, "items": [], "settings": settings,
                "download_folder": str(self.root / "downloads")}), encoding="utf-8")
        options = dict(QUIET, **kwargs)
        window = create_window(session_path=self.session_path, **options)
        window.root.withdraw()
        # Collect closed windows' Tk variables here, on the main thread. Left to a
        # GC pass on a worker thread, each one waits ~1 s for a main loop that
        # tests never run (pumping update() instead).
        self.addCleanup(gc.collect)
        self.addCleanup(lambda: window.closed or window.close())
        window.session.download_folder = self.root / "downloads"
        return window

    def pump(self, window, until, timeout=20.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            window.root.update()
            if until():
                return True
            time.sleep(0.02)
        return False

    def capture_starts(self, window):
        calls = []

        def fake_start(torrent, peers, output, **kwargs):
            calls.append(dict(kwargs, torrent=torrent, peers=peers, output=output))
        window.controller.start = fake_start
        return calls

    def test_empty_window_invites_adding_a_torrent(self):
        window = self.open_window()
        window.refresh()
        self.assertEqual(window.root.title(), "cbtorrent")
        self.assertEqual(window.queue.winfo_manager(), "grid")  # the list widget itself
        self.assertNotEqual(window.queue.master.winfo_manager(), "grid")  # but its pane is hidden
        self.assertNotIn(window.buttons["add"].winfo_manager(), ("pack", "grid"))

    def test_saved_preferences_reach_the_engine(self):
        torrent, _ = self.make_torrent()
        window = self.open_window(settings={
            "encryption": "require", "transport": "tcp", "use_webseeds": False,
            "max_connections": 24, "extra_peers": ["10.1.2.3:6881"], "ipv6": False,
            "metadata_timeout": 30})
        calls = self.capture_starts(window)
        item = window.session.add(self.root / "payload.bin.torrent")
        window.actions["select"](item.id)
        window.refresh()
        self.assertEqual(str(window.buttons["primary"].cget("text")), "Start")
        window.buttons["primary"].invoke()
        self.assertEqual(len(calls), 1)
        call = calls[0]
        self.assertEqual(call["encryption"], "require")
        self.assertEqual(call["transport"], "tcp")
        self.assertFalse(call["use_webseeds"])
        self.assertFalse(call["ipv6"])
        self.assertEqual(call["max_connections"], 24)
        self.assertEqual(call["metadata_timeout"], 30.0)
        self.assertIn(("10.1.2.3", 6881), call["peers"])
        # Command-line overrides from open_window() win for this run only.
        self.assertFalse(call["use_trackers"])
        self.assertFalse(call["use_dht"])
        self.assertNotIn("dht_cache", call)
        self.assertEqual(window.session.get(item.id).status, "downloading")

    def test_start_while_another_runs_switches_to_the_chosen_item(self):
        from cbtorrent.gui.controller import DownloadController
        for name in ("a.bin", "b.bin", "c.bin"):
            self.make_torrent(name)
        window = self.open_window()
        calls = self.capture_starts(window)
        a, b, c = (window.session.add(self.root / f"{n}.torrent") for n in ("a.bin", "b.bin", "c.bin"))
        busy = PropertyMock(return_value=False)
        with patch.object(DownloadController, "busy", busy):
            window.actions["start_queue"]()
            self.assertEqual([call["item_id"] for call in calls], [a.id])
            window.controller.active_id = a.id
            busy.return_value = True
            window.actions["select"](c.id)
            window.buttons["primary"].invoke()  # "Start" on c while a runs
            self.assertEqual(window.session.get(a.id).status, "paused")
            self.assertTrue(window.session.queue_running)
            busy.return_value = False  # the old worker has exited
            self.assertTrue(self.pump(window, lambda: len(calls) == 2, timeout=5))
        self.assertEqual(calls[1]["item_id"], c.id)  # not b, the next queued item
        self.assertEqual(window.session.get(b.id).status, "queued")

    def test_command_line_overrides_are_not_saved(self):
        window = self.open_window(settings={"max_connections": 32}, max_connections=8)
        self.assertEqual(window.settings().max_connections, 8)
        new = window.settings().__class__.from_dict(window.session.settings).with_changes(
            appearance="dark")
        window.save_preferences(new, self.root / "downloads")
        saved = json.loads(self.session_path.read_text(encoding="utf-8"))["settings"]
        self.assertEqual(saved["max_connections"], 32)
        self.assertEqual(saved["appearance"], "dark")
        self.assertEqual(window.theme.appearance, "dark")

    def test_preferences_dialog_validates_and_saves(self):
        window = self.open_window()
        window.actions["preferences"]()
        dialog = window.dialog
        dialog.vars["listen_port"].set("99999")
        dialog.submit()
        self.assertTrue(dialog.window.winfo_exists())
        self.assertIn("Port", dialog.error.get())
        self.assertEqual(dialog.tabs.index("current"), 1)  # shows the page with the problem
        dialog.vars["listen_port"].set("51413")
        dialog.vars["encryption"].set("Only encrypted connections")
        dialog.peers_text.insert("1.0", "192.0.2.5:6881\n")
        dialog.submit()
        self.assertFalse(dialog.window.winfo_exists())
        saved = json.loads(self.session_path.read_text(encoding="utf-8"))["settings"]
        self.assertEqual(saved["listen_port"], 51413)
        self.assertEqual(saved["encryption"], "require")
        self.assertEqual(saved["extra_peers"], ["192.0.2.5:6881"])

    def test_remove_asks_first_and_keeps_files(self):
        self.make_torrent()
        window = self.open_window()
        item = window.session.add(self.root / "payload.bin.torrent")
        window.actions["select"](item.id)
        with patch("tkinter.messagebox.askyesno", return_value=False) as ask:
            window.actions["remove"]()
        self.assertTrue(ask.called)
        self.assertIsNotNone(window.session.get(item.id))
        with patch("tkinter.messagebox.askyesno", return_value=True):
            window.actions["remove"]()
        self.assertIsNone(window.session.get(item.id))
        self.assertTrue((self.root / "payload.bin").exists())

    def test_unreadable_torrent_is_not_reread_every_tick(self):
        self.make_torrent()
        window = self.open_window()
        item = window.session.add(self.root / "payload.bin.torrent")
        (self.root / "payload.bin.torrent").unlink()
        window.close()
        gc.collect()
        with patch("cbtorrent.gui.queue_window.load_source", side_effect=OSError("gone")) as load:
            window = self.open_window()
            for _ in range(5):
                window.refresh()
            self.assertEqual(load.call_count, 1)
            window.actions["select"](item.id)
            window.refresh()
            self.assertIn("Cannot read the torrent", window.notes.get())
            self.assertEqual(str(window.buttons["primary"].cget("text")), "Retry")
            window.buttons["primary"].invoke()  # Retry reads the disk again
            self.assertEqual(load.call_count, 2)
        self.assertEqual(window.session.get(item.id).status, "error")

    def test_check_files_reports_damage_without_writing(self):
        torrent, data = self.make_torrent()
        window = self.open_window()
        item = window.session.add(self.root / "payload.bin.torrent", output=self.root / "payload.bin")
        window.session.set_status(item.id, "complete")
        window.actions["select"](item.id)
        window.refresh()
        self.assertEqual(str(window.buttons["primary"].cget("text")), "Check files")
        window.buttons["primary"].invoke()
        self.assertTrue(self.pump(window, lambda: "Checked" in window.notes.get()))
        self.assertIn(f"all {len(torrent.hashes)} pieces match", window.notes.get())
        damaged = bytearray(data)
        damaged[20000] ^= 0xFF
        (self.root / "payload.bin").write_bytes(bytes(damaged))
        window.buttons["primary"].invoke()
        self.assertTrue(self.pump(window, lambda: "damaged" in window.notes.get()))
        self.assertIn("1 damaged", window.notes.get())
        self.assertEqual((self.root / "payload.bin").read_bytes(), bytes(damaged))

    def test_copy_magnet_link(self):
        torrent, _ = self.make_torrent()
        window = self.open_window()
        item = window.session.add(self.root / "payload.bin.torrent")
        window.actions["select"](item.id)
        window.buttons["copy_magnet"].invoke()
        window.root.update()
        copied = window.root.clipboard_get()
        self.assertTrue(copied.startswith(f"magnet:?xt=urn:btih:{torrent.info_hash.hex()}"))
        self.assertIn("dn=payload.bin", copied)

    def test_menus_match_the_selection(self):
        self.make_torrent()
        window = self.open_window()
        item = window.session.add(self.root / "payload.bin.torrent")
        window.actions["select"](item.id)
        menu = window.menus["more"]
        window.menus["fill"](menu)
        labels = [menu.entrycget(i, "label") for i in range(menu.index("end") + 1)
                  if menu.type(i) == "command"]
        self.assertEqual(labels[0], "Start")
        self.assertIn("Remove from list…", labels)
        self.assertEqual(menu.entrycget(labels.index("Check files"), "state"), "disabled")

    def test_create_torrent_dialog_hashes_off_the_ui_thread(self):
        (self.root / "share").mkdir()
        (self.root / "share" / "a.txt").write_bytes(b"a" * 70000)
        window = self.open_window()
        window.actions["create"]()
        dialog = window.dialog
        dialog.source.set(str(self.root / "share"))
        dialog.destination.set(str(self.root / "share.torrent"))
        dialog.trackers.insert("1.0", "ftp://bad.example\n")
        dialog.submit()
        self.assertIn("not a tracker", dialog.message.get())
        dialog.trackers.delete("1.0", "end")
        dialog.trackers.insert("1.0", "udp://tracker.example:6969/announce\n")
        dialog.submit()
        self.assertTrue(self.pump(window, lambda: dialog.created is not None), dialog.message.get())
        made = Torrent.load(self.root / "share.torrent")
        self.assertEqual(made.trackers, ("udp://tracker.example:6969/announce",))
        dialog.close()
        window.actions["create"]()
        window.dialog.source.set(str(self.root / "share"))
        window.dialog.destination.set(str(self.root / "share.torrent"))
        window.dialog.submit()
        self.assertIn("already exists", window.dialog.message.get())

    def test_download_from_a_local_seeder_through_the_window(self):
        from cbtorrent.seeder import FileSource, SeedServer
        gc.collect()
        torrent, data = self.make_torrent(size=6 * 16384 + 1234)
        loop = asyncio.new_event_loop()
        ready = threading.Event()
        state = {}

        async def serve():
            source = FileSource(torrent, self.root / "payload.bin")
            server = SeedServer(torrent, source)
            state["port"] = await server.start("127.0.0.1", 0)
            state["server"], state["source"] = server, source
            ready.set()

        thread = threading.Thread(target=lambda: (loop.run_until_complete(serve()), loop.run_forever()),
                                  daemon=True)
        thread.start()
        self.assertTrue(ready.wait(10))

        def stop_seeder():
            async def close():
                await state["server"].close()
                state["source"].close()
            asyncio.run_coroutine_threadsafe(close(), loop).result(10)
            loop.call_soon_threadsafe(loop.stop)
            thread.join(10)
        self.addCleanup(stop_seeder)

        window = self.open_window(peers=[("127.0.0.1", state["port"])], listen_port=0)
        item = window.session.add(self.root / "payload.bin.torrent", download_folder=self.root / "dl")
        window.actions["select"](item.id)
        window.buttons["primary"].invoke()
        done = self.pump(window, lambda: window.session.get(item.id).status == "complete", timeout=60)
        self.assertTrue(done, (window.session.get(item.id).status, window.session.get(item.id).error,
                               window.controller.snapshot))
        self.assertEqual((self.root / "dl" / "payload.bin").read_bytes(), data)
        window.refresh()
        self.assertEqual(str(window.buttons["primary"].cget("text")), "Check files")


if __name__ == "__main__":
    unittest.main()
