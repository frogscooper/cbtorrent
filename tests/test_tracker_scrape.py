"""Tests for BEP 48 tracker scrape URL conversion and response parsing."""
import unittest

from cbtorrent.bencode import encode
from cbtorrent.tracker import parse_scrape_response, scrape_url


class TrackerScrapeTests(unittest.TestCase):
    def test_scrape_url_conversion(self):
        self.assertEqual(
            scrape_url("http://tracker.example/announce"),
            "http://tracker.example/scrape",
        )
        self.assertEqual(
            scrape_url("https://tracker.example:8443/announce.php?passkey=abc"),
            "https://tracker.example:8443/scrape.php",
        )
        with self.assertRaises(ValueError):
            scrape_url("http://tracker.example/status")

    def test_parse_scrape_response(self):
        ih = b"\xab" * 20
        raw = encode({b"files": {ih: {b"complete": 12, b"incomplete": 3, b"downloaded": 45}}})
        self.assertEqual(
            parse_scrape_response(raw, ih),
            {"complete": 12, "incomplete": 3, "downloaded": 45},
        )
        with self.assertRaises(ValueError):
            parse_scrape_response(encode({b"failure reason": b"nope"}), ih)
        with self.assertRaises(ValueError):
            parse_scrape_response(encode({b"files": {}}), ih)
