"""Minimal core smoke suite covering protocol, storage, policies, encryption, uTP, and CLI."""
import asyncio
import json
import struct
import sys
import tempfile
import unittest
from pathlib import Path

from cbtorrent.bencode import decode, encode
from cbtorrent.client import DownloadError, download
from cbtorrent.dht import DhtDiscovery, DhtNode
from cbtorrent.dht_cache import DhtCache
from cbtorrent.magnet import Magnet, download_magnet
from cbtorrent.metainfo import Torrent, create
from cbtorrent.metrics import Metrics
from cbtorrent.neural import NeuralPolicy
from cbtorrent.priors import MAX_PRIOR_WEIGHT, NetworkPriors
from cbtorrent.seeder import FileSource, SeedServer
from cbtorrent.storage import Storage
from cbtorrent.utp import INIT_CWND, TARGET_DELAY_US, LedbatController
from cbtorrent.wire import BLOCK_SIZE, PROTOCOL, message


class CoreSmokeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def _make_torrent(self, name="src.bin", size=4 * 32768, piece_length=32768):
        payload = bytes((i * 53 + 11) % 256 for i in range(size))
        src = self.root / name
        src.write_bytes(payload)
        torrent = create(src, self.root / f"{name}.torrent", piece_length=piece_length)
        return src, payload, torrent

    def test_bencode_and_metainfo(self):
        obj = {b"k": [1, -5, b"hello", {b"nested": b"ok"}]}
        self.assertEqual(decode(encode(obj)), obj)
        src, payload, torrent = self._make_torrent()
        loaded = Torrent.load(self.root / "src.bin.torrent")
        self.assertEqual(loaded.info_hash, torrent.info_hash)
        self.assertEqual(loaded.length, len(payload))

    async def test_storage_async_write_corrupt_rejection_and_resume(self):
        _, payload, torrent = self._make_torrent(size=2 * 32768)
        out = self.root / "stored.bin"
        storage = Storage(torrent, out)
        try:
            bad = bytes([payload[0] ^ 1]) + payload[1:32768]
            with self.assertRaises(ValueError):
                await storage.write_async(0, bad)
            self.assertNotIn(0, storage.verified)
            await storage.write_async(0, payload[:32768])
        finally:
            storage.close()

        # Resume must verify piece 0 from disk hash and finish cleanly.
        resumed = Storage(torrent, out, resume=True)
        try:
            self.assertEqual(resumed.verified, {0})
            await resumed.write_async(1, payload[32768:])
            await resumed.publish_async()
        finally:
            resumed.close()
        self.assertEqual(out.read_bytes(), payload)

    async def test_tcp_download_and_outbound_tit_for_tat(self):
        src, payload, torrent = self._make_torrent(size=2 * 32768)
        partial_a = FileSource(torrent, src)
        self.addCleanup(partial_a.close)
        partial_a.verified = {0}
        seed_a = SeedServer(torrent, partial_a)
        seed_a_port = await seed_a.start("127.0.0.1", 0)
        self.addAsyncCleanup(seed_a.close)

        # Strict leecher holds piece 1 and refuses to unchoke until we upload piece 0.
        got = bytearray(32768)
        got_offs = set()

        async def handle_leecher(reader, writer):
            try:
                hs = await reader.readexactly(68)
                if hs[:20] != PROTOCOL or hs[28:48] != torrent.info_hash:
                    return
                writer.write(PROTOCOL + bytes(8) + torrent.info_hash + b"-LT0001-strictleech!")
                writer.write(message(5, bytes([0x40])))  # piece 1 only
                await writer.drain()
                sent_req = unchoked = False
                while True:
                    size = struct.unpack("!I", await reader.readexactly(4))[0]
                    if size == 0:
                        continue
                    body = await reader.readexactly(size)
                    kind, data = body[0], body[1:]
                    if kind == 4 and struct.unpack("!I", data)[0] == 0:
                        writer.write(message(2))
                        await writer.drain()
                    elif kind == 1 and not sent_req:
                        sent_req = True
                        for off in range(0, 32768, BLOCK_SIZE):
                            writer.write(message(6, struct.pack("!III", 0, off, BLOCK_SIZE)))
                        await writer.drain()
                    elif kind == 7:
                        idx, off = struct.unpack("!II", data[:8])
                        if idx == 0:
                            got[off:off + len(data) - 8] = data[8:]
                            got_offs.add(off)
                            if len(got_offs) == 2 and bytes(got) == payload[:32768] and not unchoked:
                                unchoked = True
                                writer.write(message(1))
                                await writer.drain()
                    elif kind == 6 and unchoked:
                        idx, off, length = struct.unpack("!III", data)
                        if idx == 1:
                            writer.write(message(7, struct.pack("!II", 1, off) + payload[32768 + off:32768 + off + length]))
                            await writer.drain()
            except (asyncio.IncompleteReadError, ConnectionError, OSError):
                pass
            finally:
                writer.close()

        srv = await asyncio.start_server(handle_leecher, "127.0.0.1", 0)
        self.addAsyncCleanup(srv.close)
        out = self.root / "tft.bin"
        rep = await download(
            torrent,
            [("127.0.0.1", seed_a_port), ("127.0.0.1", srv.sockets[0].getsockname()[1])],
            out, use_trackers=False, use_dht=False, use_lsd=False, port_mapping=False,
            listen_host="127.0.0.1", timeout=5.0, piece_timeout=10.0,
        )
        self.assertTrue(rep["complete"])
        self.assertGreaterEqual(rep["uploaded_bytes"], 32768)
        self.assertEqual(out.read_bytes(), payload)

    async def test_multifile_download_direct_storage_and_resume(self):
        folder = self.root / "album"
        (folder / "sub").mkdir(parents=True)
        # Boundary falls mid-piece across 3 files including a 0-byte empty file.
        f1 = b"alpha-track-" * 1500
        f2 = b"beta-track-" * 4000
        (folder / "a.bin").write_bytes(f1)
        (folder / "empty.txt").write_bytes(b"")
        (folder / "sub" / "b.bin").write_bytes(f2)
        torrent = create(folder, self.root / "album.torrent", piece_length=32768)

        # Direct sparse multi-file staging directory + hash-verified resume.
        out = self.root / "album_out"
        part_dir = out.with_name(out.name + ".part")
        raw = f1 + f2
        st1 = Storage(torrent, out)
        try:
            self.assertTrue(part_dir.is_dir())
            await st1.write_async(0, raw[:32768])
        finally:
            st1.close()

        source = FileSource(torrent, folder)
        self.addCleanup(source.close)
        seeder = SeedServer(torrent, source)
        port = await seeder.start("127.0.0.1", 0)
        self.addAsyncCleanup(seeder.close)

        rep = await download(
            torrent, [("127.0.0.1", port)], out, resume=True,
            use_trackers=False, use_dht=False, use_lsd=False, port_mapping=False,
            listen_host="127.0.0.1", timeout=5.0, piece_timeout=10.0,
        )
        self.assertTrue(rep["complete"])
        self.assertEqual(rep["resumed_bytes"], 32768)
        self.assertFalse(part_dir.exists())
        self.assertEqual((out / "a.bin").read_bytes(), f1)
        self.assertEqual((out / "empty.txt").read_bytes(), b"")
        self.assertEqual((out / "sub" / "b.bin").read_bytes(), f2)

    async def test_bep6_fast_extension_have_all_allowed_fast_and_reject(self):
        src, payload, torrent = self._make_torrent(size=2 * 32768)
        fast_reserved = b"\x00\x00\x00\x00\x00\x00\x00\x04"

        # Peer 1: stays CHOKED forever, sends HAVE_ALL + ALLOWED_FAST(0), serves piece 0 only.
        async def handle_allowed_fast(reader, writer):
            try:
                hs = await reader.readexactly(68)
                if hs[:20] != PROTOCOL or hs[28:48] != torrent.info_hash:
                    return
                writer.write(PROTOCOL + fast_reserved + torrent.info_hash + b"-FA0001-allowedfast!")
                writer.write(message(14))  # HAVE_ALL
                writer.write(message(17, struct.pack("!I", 0)))  # ALLOWED_FAST(0)
                await writer.drain()
                while True:
                    size = struct.unpack("!I", await reader.readexactly(4))[0]
                    if size == 0:
                        continue
                    body = await reader.readexactly(size)
                    kind, data = body[0], body[1:]
                    if kind == 6:
                        idx, off, length = struct.unpack("!III", data)
                        if idx == 0:
                            writer.write(message(7, struct.pack("!II", 0, off) + payload[off:off + length]))
                        else:
                            writer.write(message(16, data))  # REJECT_REQUEST for non-allowed piece
                        await writer.drain()
            except (asyncio.IncompleteReadError, ConnectionError, OSError):
                pass
            finally:
                writer.close()

        # Peer 2: rejects piece 1 immediately on first connect (tests fast REJECT_REQUEST failover),
        # while Peer 3 (normal SeedServer) serves piece 1 cleanly.
        rejected_once = [False]

        async def handle_rejector(reader, writer):
            try:
                hs = await reader.readexactly(68)
                if hs[:20] != PROTOCOL or hs[28:48] != torrent.info_hash:
                    return
                writer.write(PROTOCOL + fast_reserved + torrent.info_hash + b"-FA0002-rejectorpeer")
                writer.write(message(14))  # HAVE_ALL
                writer.write(message(1))   # UNCHOKE
                await writer.drain()
                while True:
                    size = struct.unpack("!I", await reader.readexactly(4))[0]
                    if size == 0:
                        continue
                    body = await reader.readexactly(size)
                    if body[0] == 6:
                        rejected_once[0] = True
                        writer.write(message(16, body[1:]))  # REJECT_REQUEST immediately!
                        await writer.drain()
            except (asyncio.IncompleteReadError, ConnectionError, OSError):
                pass
            finally:
                writer.close()

        srv_fast = await asyncio.start_server(handle_allowed_fast, "127.0.0.1", 0)
        srv_rej = await asyncio.start_server(handle_rejector, "127.0.0.1", 0)
        self.addAsyncCleanup(srv_fast.close)
        self.addAsyncCleanup(srv_rej.close)

        partial = FileSource(torrent, src)
        self.addCleanup(partial.close)
        partial.verified = {1}
        seed1 = SeedServer(torrent, partial)
        p_seed1 = await seed1.start("127.0.0.1", 0)
        self.addAsyncCleanup(seed1.close)

        out = self.root / "bep6.bin"
        rep = await download(
            torrent,
            [
                ("127.0.0.1", srv_fast.sockets[0].getsockname()[1]),
                ("127.0.0.1", srv_rej.sockets[0].getsockname()[1]),
                ("127.0.0.1", p_seed1),
            ],
            out, use_trackers=False, use_dht=False, use_lsd=False, port_mapping=False,
            listen_host="127.0.0.1", timeout=5.0, piece_timeout=10.0,
        )
        self.assertTrue(rep["complete"])
        self.assertEqual(out.read_bytes(), payload)

    async def test_magnet_metadata_exchange(self):
        src, payload, torrent = self._make_torrent(size=2 * 32768)
        source = FileSource(torrent, src)
        self.addCleanup(source.close)
        seeder = SeedServer(torrent, source)
        port = await seeder.start("127.0.0.1", 0)
        self.addAsyncCleanup(seeder.close)

        magnet = Magnet.parse(f"magnet:?xt=urn:btih:{torrent.info_hash.hex()}&dn=test")
        out = self.root / "mag.bin"
        rep = await download_magnet(
            magnet, [("127.0.0.1", port)], out,
            metadata_timeout=5.0, timeout=5.0, piece_timeout=10.0, use_trackers=False,
            use_dht=False, use_lsd=False, port_mapping=False, listen_host="127.0.0.1",
        )
        self.assertTrue(rep["complete"])
        self.assertEqual(out.read_bytes(), payload)

    async def test_dht_lookup_and_cache(self):
        _, _, torrent = self._make_torrent(size=32768)
        holder = DhtNode(bootstrap=[], bind_host="127.0.0.1", query_timeout=1.0)
        port = await holder.start()
        self.addAsyncCleanup(holder.close)
        holder._peers[torrent.info_hash] = {("127.0.0.1", 51413): holder.clock() + 600}

        cache = DhtCache(self.root / "dht.json", allow_local=True)
        cache.save([(holder.node_id, ("127.0.0.1", port))])
        found = []
        disc = DhtDiscovery(torrent, 6881, Metrics(), bootstrap=[], timeout=3.0,
                            on_peers=found.extend, bind_host="127.0.0.1", cache=cache)
        disc.start()
        try:
            await asyncio.wait_for(disc.first_done.wait(), 4.0)
        finally:
            await disc.close()
        self.assertIn(("127.0.0.1", 51413), found)

    async def test_neural_flownet_bufferbloat_and_priors(self):
        src, payload, torrent = self._make_torrent(size=6 * 32768)
        source = FileSource(torrent, src)
        self.addCleanup(source.close)
        seeder = SeedServer(torrent, source)
        port = await seeder.start("127.0.0.1", 0)
        self.addAsyncCleanup(seeder.close)

        priors = NetworkPriors(self.root / "priors.json")
        policy = NeuralPolicy(priors=priors)
        out = self.root / "neural.bin"
        rep = await download(
            torrent, [("127.0.0.1", port)], out,
            policy=policy, use_trackers=False, use_dht=False, use_lsd=False,
            port_mapping=False, listen_host="127.0.0.1", timeout=5.0, piece_timeout=10.0,
        )
        self.assertTrue(rep["complete"])
        self.assertEqual(out.read_bytes(), payload)

        # Verify true ISP bufferbloat detection (unexplained queuing >> expected pipelined RTT) & priors decay.
        clock = [0.0]
        p = NeuralPolicy(start_slots=8, max_slots=16, epoch_seconds=1.0, clock=lambda: clock[0])
        peers = [("127.0.0.1", 7000 + i) for i in range(4)]
        for peer in peers:
            p.stream_started(peer)
            for b in range(6):
                p.record_telemetry(peer, 0, BLOCK_SIZE, 0.04, 4, clock[0] + b * 0.015)
        p._active_peers_snapshot = tuple(peers)
        p.record_bytes(2 * 1024 * 1024)
        clock[0] += 1.2
        p.record_bytes(2 * 1024 * 1024)  # establish reference goodput
        # Now 3/4 (75% >= 70%) peers maintain 1 MiB/s drain rate while ISP queuing jumps to 300ms.
        for peer in peers[:3]:
            for b in range(16):
                p.record_telemetry(peer, 1, BLOCK_SIZE, 0.30, 4, clock[0] + b * 0.015)
        clock[0] += 1.2
        p.record_bytes(1024 * 1024)
        self.assertGreaterEqual(p.bufferbloat_events, 1)
        self.assertLess(p.congestion_scale, 1.0)

        priors.save(connect_p90_s=0.12, accepted_slots=10, source_yield={("tracker", False): [80, 100]})
        loaded = priors.load()
        self.assertLessEqual(loaded["source_yield"][("tracker", False)][1], MAX_PRIOR_WEIGHT + 1e-6)

        # Verify active slow-peer eviction nominates a persistently slow outlier when unexplored peers wait.
        from cbtorrent.policy import ActiveTransfer, SchedulingContext
        ec = [10.0]
        ep = NeuralPolicy(start_slots=8, max_slots=8, clock=lambda: ec[0])
        active_peers = [("127.0.0.1", 8100 + i) for i in range(8)]
        for i, ap in enumerate(active_peers):
            ep.stream_started(ap)
            rate = 10_000 if i == 0 else 2_000_000  # peer 0 is 10 KiB/s, others 2 MiB/s
            ep.observe(ap, 262144, 262144 / rate)
        ec[0] += 5.0
        ctx = SchedulingContext(
            now=ec[0], unclaimed_count=40, missing={}, available={},
            active={ap: ActiveTransfer(i, 262144, 16384, ec[0]) for i, ap in enumerate(active_peers)},
            concurrency=8, piece_size=262144, total_pieces=60, unexplored_count=20, max_connections=8,
        )
        self.assertEqual(ep.evict_active(active_peers, ctx, 20), active_peers[0])
        self.assertEqual(ep.active_evictions, 1)

    async def test_mse_encryption_auto_and_require(self):
        src, payload, torrent = self._make_torrent(size=4 * 32768)
        source = FileSource(torrent, src)
        self.addCleanup(source.close)
        enc_seed = SeedServer(torrent, source, encryption="require")
        enc_port = await enc_seed.start("127.0.0.1", 0)
        self.addAsyncCleanup(enc_seed.close)

        # Auto falls back cleanly to MSE against an encryption-required peer.
        out_auto = self.root / "mse_auto.bin"
        rep = await download(
            torrent, [("127.0.0.1", enc_port)], out_auto,
            use_trackers=False, use_dht=False, use_lsd=False, port_mapping=False,
            listen_host="127.0.0.1", timeout=5.0, piece_timeout=10.0, encryption="auto",
        )
        self.assertTrue(rep["complete"])
        self.assertEqual(out_auto.read_bytes(), payload)

        # Require must refuse a plaintext-only peer (never silently downgrade).
        plain_seed = SeedServer(torrent, source, encryption="off")
        plain_port = await plain_seed.start("127.0.0.1", 0)
        self.addAsyncCleanup(plain_seed.close)
        with self.assertRaises(DownloadError):
            await download(
                torrent, [("127.0.0.1", plain_port)], self.root / "mse_fail.bin",
                use_trackers=False, use_dht=False, use_lsd=False, port_mapping=False,
                listen_host="127.0.0.1", timeout=1.0, piece_timeout=3.0,
                peer_retries=0, encryption="require",
            )

    async def test_utp_transport_ledbat_and_mse_over_utp(self):
        cc = LedbatController()
        for i in range(6):
            cc.observe_delay(5_000, 1380, i * 0.01)
        grown = cc.cwnd
        self.assertGreater(grown, INIT_CWND)
        for i in range(12):
            cc.observe_delay(180_000, 1380, 0.2 + i * 0.02)
        self.assertGreater(cc.last_queuing_delay_us, TARGET_DELAY_US)
        self.assertLess(cc.cwnd, grown)

        # uTP-only encrypted seeder: TCP refused -> auto falls back to uTP + MSE!
        src, payload, torrent = self._make_torrent(size=4 * 32768)
        source = FileSource(torrent, src)
        self.addCleanup(source.close)
        seeder = SeedServer(torrent, source, encryption="require", enable_tcp=False, enable_utp=True)
        port = await seeder.start("127.0.0.1", 0)
        self.addAsyncCleanup(seeder.close)

        out = self.root / "utp_mse.bin"
        rep = await download(
            torrent, [("127.0.0.1", port)], out,
            use_trackers=False, use_dht=False, use_lsd=False, port_mapping=False,
            listen_host="127.0.0.1", timeout=5.0, piece_timeout=10.0,
            encryption="auto", transport="auto",
        )
        self.assertTrue(rep["complete"])
        self.assertEqual(out.read_bytes(), payload)

    async def test_bep19_webseed_download_ssrf_and_corrupt_rejection(self):
        payload = bytes((i * 71 + 13) % 256 for i in range(4 * 32768))
        src = self.root / "ws.bin"
        src.write_bytes(payload)
        corrupt_mode = [False]

        async def handle_http(reader, writer):
            try:
                while True:
                    raw = await reader.readuntil(b"\r\n\r\n")
                    lines = raw[:-4].decode("iso-8859-1").split("\r\n")
                    rng_hdr = next((l.split(":", 1)[1].strip() for l in lines[1:] if l.lower().startswith("range:")), "")
                    s, e = map(int, rng_hdr.removeprefix("bytes=").split("-"))
                    body = payload[s:e + 1]
                    if corrupt_mode[0]:
                        body = bytes([body[0] ^ 0xFF]) + body[1:]
                    hdr = (
                        f"HTTP/1.1 206 Partial Content\r\n"
                        f"Content-Length: {len(body)}\r\n"
                        f"Content-Range: bytes {s}-{e}/{len(payload)}\r\n"
                        f"Connection: keep-alive\r\n\r\n"
                    ).encode("ascii")
                    writer.write(hdr + body)
                    await writer.drain()
            except (asyncio.IncompleteReadError, ConnectionError, OSError):
                pass
            finally:
                writer.close()

        srv = await asyncio.start_server(handle_http, "127.0.0.1", 0)
        self.addAsyncCleanup(srv.close)
        port = srv.sockets[0].getsockname()[1]
        ws_url = f"http://127.0.0.1:{port}/ws.bin"
        torrent = create(src, self.root / "ws.torrent", piece_length=32768, webseeds=(ws_url,))
        self.assertEqual(torrent.webseeds, (ws_url,))

        # 1) SSRF guard blocks loopback webseeds by default (allow_local_webseeds=False).
        with self.assertRaises(DownloadError):
            await download(torrent, [], self.root / "ssrf.bin",
                           use_trackers=False, use_dht=False, use_lsd=False, port_mapping=False,
                           listen_host="127.0.0.1", use_webseeds=True, allow_local_webseeds=False,
                           timeout=2.0)

        # 2) Valid loopback HTTP/1.1 Range download with 0 BitTorrent peers succeeds!
        out = self.root / "ws_out.bin"
        rep = await download(torrent, [], out,
                             use_trackers=False, use_dht=False, use_lsd=False, port_mapping=False,
                             listen_host="127.0.0.1", use_webseeds=True, allow_local_webseeds=True,
                             timeout=5.0)
        self.assertTrue(rep["complete"])
        self.assertEqual(out.read_bytes(), payload)

        # 3) Corrupt webseed fails SHA-1 verification and never publishes corrupt output!
        corrupt_mode[0] = True
        bad_out = self.root / "ws_bad.bin"
        with self.assertRaises(DownloadError) as ctx:
            await download(torrent, [], bad_out,
                           use_trackers=False, use_dht=False, use_lsd=False, port_mapping=False,
                           listen_host="127.0.0.1", use_webseeds=True, allow_local_webseeds=True,
                           timeout=3.0)
        self.assertGreaterEqual(ctx.exception.report["hash_failures"], 1)
        self.assertFalse(bad_out.exists())

    async def test_cli_create_inspect_seed_download(self):
        src = self.root / "cli_src.bin"
        content = b"cli-smoke-check-" * 4096
        src.write_bytes(content)
        torrent_path = self.root / "cli.torrent"
        out_path = self.root / "cli_out.bin"

        async def run_cli(*args):
            proc = await asyncio.create_subprocess_exec(
                sys.executable, "-m", "cbtorrent", *map(str, args),
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            )
            stdout, stderr = await asyncio.wait_for(proc.communicate(), 15)
            self.assertEqual(proc.returncode, 0, stderr.decode())
            return stdout.decode()

        await run_cli("create", src, "--output", torrent_path, "--piece-length", 32768)
        info = json.loads(await run_cli("inspect", torrent_path))
        self.assertEqual(info["length"], len(content))

        seed = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "cbtorrent", "seed", str(torrent_path), "--file", str(src),
            "--listen-host", "127.0.0.1", "--port", "0", "--no-trackers", "--no-dht",
            "--no-lsd", "--no-port-mapping",
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        try:
            line = await asyncio.wait_for(seed.stdout.readline(), 10)
            port = int(line.strip().rsplit(b":", 1)[1])
            report = json.loads(await run_cli(
                "download", torrent_path, "--peer", f"127.0.0.1:{port}",
                "--no-trackers", "--no-dht", "--no-lsd", "--no-port-mapping",
                "--output", out_path, "--listen-host", "127.0.0.1",
            ))
            self.assertTrue(report["complete"])
            self.assertIn("congestion_scale", report["policy_diagnostics"])
            self.assertEqual(out_path.read_bytes(), content)
        finally:
            if seed.returncode is None:
                seed.terminate()
            await asyncio.wait_for(seed.communicate(), 5)

    async def test_transport_stats_account_wire_bytes_per_transport(self):
        src, payload, torrent = self._make_torrent("transport.bin", size=8 * 32768)
        source = FileSource(torrent, src)
        cases = (
            ("tcp", dict(), dict()),
            ("tcp+mse", dict(encryption="require"), dict(encryption="require")),
            ("utp", dict(enable_utp=True, enable_tcp=False), dict(transport="utp")),
        )
        try:
            for name, server_kwargs, download_kwargs in cases:
                with self.subTest(transport=name):
                    server = SeedServer(torrent, source, **server_kwargs)
                    port = await server.start("127.0.0.1", 0)
                    try:
                        out = self.root / f"transport-{name}.bin"
                        report = await download(torrent, [("127.0.0.1", port)], out, use_trackers=False,
                                                use_dht=False, use_pex=False, use_lsd=False,
                                                port_mapping=False, listen_host="127.0.0.1",
                                                **download_kwargs)
                    finally:
                        await server.close()
                    self.assertTrue(report["complete"])
                    self.assertEqual(out.read_bytes(), payload)
                    stats = report["transport_stats"]
                    self.assertEqual(set(stats), {name})
                    self.assertGreaterEqual(stats[name]["connections"], 1)
                    received = stats[name]["wire_received_bytes"]
                    sent = stats[name]["wire_sent_bytes"]
                    if name == "tcp+mse":  # MSE handshake bytes are counted only in the totals
                        self.assertLess(received, report["wire_received_bytes"])
                        self.assertGreater(received, len(payload))
                    else:
                        self.assertEqual(received, report["wire_received_bytes"])
                        self.assertEqual(sent, report["wire_sent_bytes"])
                    self.assertIsInstance(report["native_core"], bool)
        finally:
            source.close()

    async def test_reqq_bitmask_and_zero_duplicate_subpiece_stealing(self):
        from cbtorrent.extensions import DEFAULT_REQQ, handshake as ext_handshake, negotiate_handshake
        from cbtorrent.wire import _BIT_REVERSE, iter_mask_indices

        # 1) BEP 10 reqq advertisement, parsing, and dynamic FlowNet pipeline ceiling.
        hs = ext_handshake(pex=True)
        _, _, parsed_reqq = negotiate_handshake(hs[6:])
        self.assertEqual(parsed_reqq, DEFAULT_REQQ)
        pol = NeuralPolicy()
        fast_peer = ("10.0.0.1", 6881)
        small_peer = ("10.0.0.2", 6881)
        for peer in (fast_peer, small_peer):
            for i in range(6):
                pol.record_telemetry(peer, 0, BLOCK_SIZE, 0.12, 64, 1.0 + i * 0.0005, 512 * 1024)
            pol.observe(peer, 4 * 1024 * 1024, 0.1)  # 40 MiB/s * 0.12s -> ~300 blocks BDP
        pol.set_peer_reqq(fast_peer, 250)
        pol.set_peer_reqq(small_peer, 16)
        self.assertGreater(pol.pipeline_for(fast_peer), 120)
        self.assertLessEqual(pol.pipeline_for(fast_peer), 250)
        self.assertLessEqual(pol.pipeline_for(small_peer), 16)

        # 2) BEP 3 bitfield big-int decoding matches exact piece indices.
        # 10 pieces: {0, 2, 7, 9} -> byte0 = 0b10100001 (0xA1), byte1 = 0b01000000 (0x40)
        raw_bf = bytes((0xA1, 0x40))
        mask = int.from_bytes(raw_bf.translate(_BIT_REVERSE), "little")
        self.assertEqual(list(iter_mask_indices(mask)), [0, 2, 7, 9])

        # 3) Zero-duplicate sub-piece block stealing on a single 1 MiB piece (endgame=False).
        # At 128 KiB/s, one slow peer alone takes 8.0s; with reverse block stealing, fast
        # steals 48 of 64 blocks (~768 KiB) with zero duplicates so completion drops to ~2s.
        src, payload, torrent = self._make_torrent("steal.bin", size=1024 * 1024, piece_length=1024 * 1024)
        source = FileSource(torrent, src)
        slow = SeedServer(torrent, source, rate=128 * 1024)
        fast = SeedServer(torrent, source)
        p_slow = await slow.start("127.0.0.1", 0)
        p_fast = await fast.start("127.0.0.1", 0)
        try:
            out = self.root / "steal_out.bin"
            report = await download(
                torrent, [("127.0.0.1", p_slow), ("127.0.0.1", p_fast)], out,
                use_trackers=False, use_dht=False, use_lsd=False, port_mapping=False,
                listen_host="127.0.0.1", endgame=False, concurrency=2, max_connections=4,
            )
            self.assertTrue(report["complete"])
            self.assertEqual(out.read_bytes(), payload)
            self.assertEqual(report["endgame_duplicate_bytes"], 0)
            self.assertLess(report["completion_seconds"], 4.5)
        finally:
            await slow.close()
            await fast.close()
            source.close()


if __name__ == "__main__":
    unittest.main()
