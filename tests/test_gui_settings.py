"""Headless GUI plumbing: saved preferences, session persistence, controller pass-through.

No display or tkinter needed; these run everywhere the core suite runs.
"""
import gc
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from cbtorrent.gui.controller import BackgroundJob, DownloadController
from cbtorrent.gui.settings import (
    MAX_EXTRA_PEERS, Settings, download_options, extra_peer_addresses, parse_peer,
)
from cbtorrent.metainfo import create
from cbtorrent.session import Session


class SettingsTests(unittest.TestCase):
    def test_defaults_match_the_headless_download_command(self):
        # The GUI used to fall back to the engine's library defaults (no
        # encryption, TCP only, no web seeds). It must behave like `download`.
        options = download_options(Settings())
        self.assertEqual(options["encryption"], "auto")
        self.assertEqual(options["transport"], "auto")
        self.assertTrue(options["use_webseeds"])
        self.assertTrue(options["use_pex"])
        self.assertTrue(options["use_dht"])
        self.assertTrue(options["ipv6"])
        self.assertEqual(options["max_connections"], 64)
        self.assertLessEqual(options["concurrency"], options["max_connections"])

    def test_concurrency_never_exceeds_connection_cap(self):
        options = download_options(Settings(max_connections=4), concurrency=16)
        self.assertEqual(options["concurrency"], 4)

    def test_round_trip(self):
        original = Settings(appearance="dark", encryption="require", transport="tcp",
                            use_dht=False, extra_peers=("10.0.0.2:6881", "[::1]:7000"),
                            metadata_timeout=90.0, listen_port=51413)
        self.assertEqual(Settings.from_dict(json.loads(json.dumps(original.to_dict()))), original)

    def test_corrupt_values_fall_back_to_defaults_individually(self):
        loaded = Settings.from_dict({
            "appearance": "neon", "max_connections": True, "listen_port": 70000,
            "encryption": "require", "use_dht": "yes", "extra_peers": ["not a peer"],
            "metadata_timeout": float("nan"), "unknown": 1,
        })
        default = Settings()
        self.assertEqual(loaded.appearance, default.appearance)
        self.assertEqual(loaded.max_connections, default.max_connections)
        self.assertEqual(loaded.listen_port, default.listen_port)
        self.assertEqual(loaded.use_dht, default.use_dht)
        self.assertEqual(loaded.extra_peers, ())
        self.assertEqual(loaded.metadata_timeout, default.metadata_timeout)
        self.assertEqual(loaded.encryption, "require")  # valid values survive
        self.assertEqual(Settings.from_dict(["not", "a", "dict"]), default)

    def test_dialog_edits_explain_what_is_wrong(self):
        with self.assertRaisesRegex(ValueError, "Port"):
            Settings().with_changes(listen_port="80000")
        with self.assertRaisesRegex(ValueError, "HOST:PORT"):
            Settings().with_changes(extra_peers="example.org")
        with self.assertRaisesRegex(ValueError, "at most"):
            Settings().with_changes(extra_peers="\n".join(
                f"10.0.{i // 250}.{i % 250 + 1}:6881" for i in range(MAX_EXTRA_PEERS + 1)))
        changed = Settings().with_changes(max_connections=" 32 ", extra_peers="a:1\n\n a:1 \nb:2")
        self.assertEqual(changed.max_connections, 32)
        self.assertEqual(changed.extra_peers, ("a:1", "b:2"))

    def test_peer_parsing(self):
        self.assertEqual(parse_peer("[2001:db8::1]:6881"), ("2001:db8::1", 6881))
        self.assertEqual(parse_peer(" 127.0.0.1:1 "), ("127.0.0.1", 1))
        for bad in ("2001:db8::1:6881", "host:0", "host:99999", ":80", "[::1:80", "a b:1"):
            with self.assertRaises(ValueError, msg=bad):
                parse_peer(bad)
        self.assertEqual(extra_peer_addresses(Settings(extra_peers=("h:5",))), [("h", 5)])


class SessionSettingsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "session.json"

    def test_settings_persist_and_older_files_load(self):
        session = Session(self.path)
        session.set_settings({"encryption": "require"}, download_folder=Path(self.tmp.name) / "dl")
        reloaded = Session(self.path)
        reloaded.load()
        self.assertEqual(reloaded.settings, {"encryption": "require"})
        self.assertEqual(reloaded.download_folder, Path(self.tmp.name) / "dl")
        # A session file from before preferences existed loads with none.
        self.path.write_text(json.dumps({"version": 2, "items": []}), encoding="utf-8")
        reloaded.load()
        self.assertEqual(reloaded.settings, {})

    def test_malformed_or_oversized_settings_are_ignored(self):
        for value in (["list"], "text", {str(i): i for i in range(100)}):
            self.path.write_text(json.dumps({"version": 2, "settings": value, "items": []}),
                                 encoding="utf-8")
            session = Session(self.path)
            session.load()
            self.assertEqual(session.settings, {})

    def test_failed_save_keeps_previous_settings(self):
        session = Session(self.path)
        session.set_settings({"appearance": "dark"})
        with patch.object(Session, "save", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                session.set_settings({"appearance": "light"}, download_folder=Path("/elsewhere"))
        self.assertEqual(session.settings, {"appearance": "dark"})
        self.assertNotEqual(session.download_folder, Path("/elsewhere"))


class ControllerTests(unittest.TestCase):
    def setUp(self):
        # Earlier GUI tests may leave Tk objects for the GC. Free them here, on
        # the main thread, before starting worker threads that could collect them.
        gc.collect()

    def test_options_reach_the_engine_unchanged(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        (root / "a.bin").write_bytes(b"x" * 40000)
        torrent = create(root / "a.bin", root / "a.torrent", piece_length=16384)
        seen = {}

        async def fake_download(torrent, peers, output, **kwargs):
            seen.update(kwargs, peers=peers, output=output)
            return {}

        controller = DownloadController()
        with patch("cbtorrent.gui.controller.download", fake_download):
            controller.start(torrent, [("127.0.0.1", 1)], root / "out.bin",
                             encryption="require", transport="tcp", use_webseeds=True,
                             max_connections=12, ipv6=False, item_id="x")
            controller.join(timeout=30)
        self.assertFalse(controller.busy)
        self.assertEqual(seen["encryption"], "require")
        self.assertEqual(seen["transport"], "tcp")
        self.assertTrue(seen["use_webseeds"])
        self.assertFalse(seen["ipv6"])
        self.assertEqual(seen["max_connections"], 12)
        self.assertEqual(seen["listen_host"], "0.0.0.0")
        self.assertEqual(seen["peers"], [("127.0.0.1", 1)])
        self.assertIsNotNone(seen["policy"])

    def test_invalid_option_becomes_an_error_snapshot(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        (root / "a.bin").write_bytes(b"y" * 1000)
        torrent = create(root / "a.bin", root / "a.torrent", piece_length=16384)
        controller = DownloadController()
        controller.start(torrent, [], root / "out.bin", encryption="sometimes", use_trackers=False)
        controller.join(timeout=30)
        self.assertFalse(controller.busy)
        self.assertEqual(controller.snapshot.status, "error")
        self.assertIn("encryption", controller.snapshot.error)


class BackgroundJobTests(unittest.TestCase):
    setUp = ControllerTests.setUp

    def test_result_and_error_are_reported_once_done(self):
        gate = threading.Event()
        job = BackgroundJob(lambda: gate.wait(5) and 42)
        self.assertFalse(job.done)
        gate.set()
        deadline = time.monotonic() + 5
        while not job.done and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(job.result, 42)
        failing = BackgroundJob(lambda: 1 / 0)
        failing._thread.join(5)
        self.assertTrue(failing.done)
        self.assertIsInstance(failing.error, ZeroDivisionError)

    def test_rate_caps_sequential_and_bind_host_settings(self):
        s = Settings().with_changes(
            max_download_rate=2_000_000,
            max_upload_rate=500_000,
            sequential=True,
            bind_host="127.0.0.1",
        )
        opts = download_options(s)
        self.assertEqual(opts["max_download_rate"], 2_000_000.0)
        self.assertEqual(opts["max_upload_rate"], 500_000.0)
        self.assertTrue(opts["sequential"])
        self.assertEqual(opts["bind_host"], "127.0.0.1")
        with self.assertRaises(ValueError):
            Settings().with_changes(bind_host="not-an-ip")
        with self.assertRaises(ValueError):
            Settings().with_changes(max_download_rate=-1)
        roundtrip = Settings.from_dict(s.to_dict())
        self.assertEqual(roundtrip, s)


if __name__ == "__main__":
    unittest.main()
