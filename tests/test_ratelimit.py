"""Tests for token-bucket RateLimiter, parse_rate, and SeedServer upload capping."""
import argparse
import tempfile
import time
import unittest
from pathlib import Path

from cbtorrent.__main__ import parse_rate
from cbtorrent.client import download
from cbtorrent.metainfo import create
from cbtorrent.ratelimit import RateLimiter
from cbtorrent.seeder import FileSource, SeedServer


class RateParsingTests(unittest.TestCase):
    def test_parse_rate_valid_and_invalid(self):
        self.assertEqual(parse_rate("0"), 0.0)
        self.assertEqual(parse_rate("512K"), 512 * 1024)
        self.assertEqual(parse_rate("2MiB"), 2 * 1024 * 1024)
        self.assertEqual(parse_rate("1.5M"), 1.5 * 1024 * 1024)
        self.assertEqual(parse_rate("500KB"), 500_000)
        for bad in ("", "-10", "abc"):
            with self.assertRaises((ValueError, argparse.ArgumentTypeError)):
                parse_rate(bad)


class RateLimiterTests(unittest.IsolatedAsyncioTestCase):
    async def test_disabled_limiter_returns_immediately(self):
        lim = RateLimiter(0)
        self.assertFalse(lim.enabled)
        t0 = time.perf_counter()
        await lim.acquire(10_000_000)
        self.assertLess(time.perf_counter() - t0, 0.05)

    async def test_rate_limiter_paces_bytes(self):
        lim = RateLimiter(100_000, burst=20_000)
        t0 = time.perf_counter()
        await lim.acquire(20_000)  # consumes burst immediately
        await lim.acquire(20_000)  # sleeps ~0.20s
        elapsed = time.perf_counter() - t0
        self.assertGreaterEqual(elapsed, 0.16)

    async def test_seeder_upload_limiter_throttles_transfer(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src = root / "blob.bin"
            payload = bytes((i * 29 + 7) % 256 for i in range(128 * 1024))
            src.write_bytes(payload)
            torrent = create(src, root / "blob.torrent", piece_length=32 * 1024)
            source = FileSource(torrent, src)
            self.addCleanup(source.close)
            seeder = SeedServer(torrent, source, upload_limiter=RateLimiter(256 * 1024, burst=32 * 1024))
            port = await seeder.start("127.0.0.1", 0)
            self.addAsyncCleanup(seeder.close)
            out = root / "out.bin"
            t0 = time.perf_counter()
            report = await download(
                torrent, [("127.0.0.1", port)], out,
                timeout=5.0, piece_timeout=10.0,
                use_trackers=False, use_dht=False, use_lsd=False,
                port_mapping=False, listen_host="127.0.0.1",
            )
            elapsed = time.perf_counter() - t0
            self.assertTrue(report["complete"])
            self.assertEqual(out.read_bytes(), payload)
            # 128 KiB with 32 KiB burst at 256 KiB/s needs ~0.375s minimum.
            self.assertGreaterEqual(elapsed, 0.25)
