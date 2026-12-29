"""Tests for BEP 42 CRC32C DHT node-ID generation and validation."""
import unittest

from cbtorrent.dht import bep42_node_id, valid_bep42_node_id


class Bep42Tests(unittest.TestCase):
    def test_bep42_ipv4_roundtrip_and_tamper_rejection(self):
        nid = bep42_node_id("124.31.75.21", rand=1)
        self.assertEqual(len(nid), 20)
        self.assertEqual(nid[19], 1)
        self.assertTrue(valid_bep42_node_id(nid, "124.31.75.21"))
        # Different /24 or tampered top byte fails validation.
        bad = bytes([nid[0] ^ 0xFF]) + nid[1:]
        self.assertFalse(valid_bep42_node_id(bad, "124.31.75.21"))

    def test_bep42_ipv6_and_local_exemption(self):
        nid6 = bep42_node_id("2001:db8::1", rand=7)
        self.assertEqual(len(nid6), 20)
        self.assertTrue(valid_bep42_node_id(nid6, "2001:db8::1"))
        # Loopback and private addresses are exempt per BEP 42.
        self.assertTrue(valid_bep42_node_id(b"\x00" * 20, "127.0.0.1"))
        self.assertTrue(valid_bep42_node_id(b"\x00" * 20, "192.168.1.5"))
