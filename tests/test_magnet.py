"""Parallel BEP 9 metadata assembly: splitting, poisoning, rejects, stalls, cancel, limits."""
import asyncio
import sys
import tempfile
import unittest
from unittest import mock
from hashlib import sha1
from pathlib import Path
from time import perf_counter

from cbtorrent.bencode import decode, encode
from cbtorrent.client import DownloadError
from cbtorrent.extensions import BLOCK
from cbtorrent.magnet import Magnet, download_magnet, resolve
from cbtorrent.metainfo import create
from cbtorrent.seeder import FileSource, SeedServer

sys.path.insert(0, str(Path(__file__).resolve().parent))  # also run as tests.test_magnet
from magnet_peers import FakeMetadataPeer, FakeTracker, make_large_info_source


class MagnetMetadataTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.source = make_large_info_source(self.root)
        self.torrent = create(self.source, self.root / "many.torrent", piece_length=16384)
        self.info = self.torrent.info_bytes
        self.blocks = (len(self.info) + BLOCK - 1) // BLOCK
        self.assertGreaterEqual(self.blocks, 3)  # the fixture must span several blocks
        self.magnet = Magnet.parse(f"magnet:?xt=urn:btih:{self.torrent.info_hash.hex()}&dn=many")

    async def peer(self, mode="honest", *, info=None, **options):
        info = self.info if info is None else info
        fake = FakeMetadataPeer(info, sha1(info).digest(), mode,
                                num_pieces=len(self.torrent.hashes), **options)
        await fake.start()
        self.addAsyncCleanup(fake.close)
        return fake

    async def resolve(self, peers, *, magnet=None, **options):
        options = dict(dict(timeout=10.0, peer_timeout=3.0, use_trackers=False, use_dht=False,
                            listen_host="127.0.0.1"), **options)
        return await resolve(magnet or self.magnet, [p.address for p in peers], **options)

    async def test_blocks_are_split_across_peers(self):
        peers = [await self.peer(delay=0.05) for _ in range(3)]
        torrent, addresses, report = await self.resolve(peers)
        self.assertEqual(torrent.info_bytes, self.info)
        self.assertGreaterEqual(report["metadata_contributors"], 2)
        asked = [set(p.requests) for p in peers]
        self.assertGreaterEqual(sum(bool(a) for a in asked), 2)
        self.assertEqual(set().union(*asked), set(range(self.blocks)))
        self.assertEqual(set(addresses), {p.address for p in peers})

    async def test_lying_peer_is_banned_and_cannot_poison_result(self):
        liar = await self.peer("lie")
        honest = [await self.peer(delay=0.02) for _ in range(2)]
        torrent, addresses, report = await self.resolve([liar] + honest)
        self.assertEqual(torrent.info_bytes, self.info)
        self.assertGreaterEqual(report["metadata_hash_failures"], 1)
        self.assertEqual(report["metadata_banned"], 1)
        self.assertNotIn(liar.address, addresses)
        for peer in honest:  # an honest co-contributor is suspected, never banned
            self.assertIn(peer.address, addresses)

    async def test_wrong_size_peer_is_banned(self):
        liar = await self.peer("wrong-size")
        honest = await self.peer(delay=0.3)  # The liar's size wins the first round.
        torrent, addresses, report = await self.resolve([liar, honest])
        self.assertEqual(torrent.info_bytes, self.info)
        self.assertNotIn(liar.address, addresses)
        self.assertEqual(addresses, (honest.address,))

    async def test_only_liars_fail_with_hash_failures(self):
        liars = [await self.peer("lie") for _ in range(3)]
        with self.assertRaises(DownloadError) as caught:
            await self.resolve(liars, timeout=5.0)
        metadata = caught.exception.report["metadata"]
        self.assertGreaterEqual(metadata["metadata_hash_failures"], 1)
        self.assertEqual(metadata["metadata_banned"], 3)  # every liar isolated

    async def test_rejecting_peer_blocks_are_rerequested(self):
        rejecter = await self.peer("reject")
        honest = await self.peer(delay=0.05)
        torrent, addresses, report = await self.resolve([rejecter, honest])
        self.assertEqual(torrent.info_bytes, self.info)
        self.assertGreaterEqual(report["metadata_rejects"], 1)
        self.assertEqual(report["metadata_banned"], 0)
        self.assertEqual(addresses[0], honest.address)
        self.assertIn(rejecter.address, addresses)  # still a possible payload peer

    async def test_dropping_peer_blocks_are_rerequested(self):
        dropper = await self.peer("drop")
        honest = await self.peer(delay=0.05)
        torrent, _, _ = await self.resolve([dropper, honest])
        self.assertEqual(torrent.info_bytes, self.info)
        self.assertTrue(dropper.requests)

    async def test_unresponsive_and_stalled_peers_do_not_serialize(self):
        stuck = [await self.peer("silent") for _ in range(4)] + [await self.peer("mute")]
        honest = await self.peer(delay=0.02)
        started = perf_counter()
        torrent, addresses, report = await self.resolve(stuck + [honest], peer_timeout=5.0)
        elapsed = perf_counter() - started
        self.assertEqual(torrent.info_bytes, self.info)
        self.assertLess(elapsed, 2.5)  # far below one 5 s per-peer timeout
        self.assertEqual(addresses[0], honest.address)
        self.assertEqual(set(addresses[-4:]), {p.address for p in stuck[:4]})

    async def test_stalled_requests_time_out_without_other_peers(self):
        mute = await self.peer("mute")
        started = perf_counter()
        with self.assertRaises(DownloadError) as caught:
            await self.resolve([mute], peer_timeout=0.6, request_timeout=0.3)
        self.assertLess(perf_counter() - started, 3.0)
        self.assertIn("timed out", " ".join(caught.exception.report["metadata"]["errors"]))

    async def test_slow_peer_block_is_duplicated_to_idle_peer(self):
        slow = await self.peer(delay=1.5)
        fast = await self.peer(delay=0.01)
        started = perf_counter()
        torrent, addresses, report = await self.resolve([slow, fast])
        self.assertEqual(torrent.info_bytes, self.info)
        self.assertLess(perf_counter() - started, 1.4)
        self.assertEqual(addresses[0], fast.address)

    async def test_peers_without_bep9_are_ranked_after_metadata_peers(self):
        legacy = await self.peer("no-bep9")
        silent = await self.peer("silent")
        honest = await self.peer()
        _, addresses, report = await self.resolve([silent, legacy, honest])
        self.assertEqual(addresses, (honest.address, legacy.address, silent.address))
        self.assertEqual(report["metadata_peers_ready"], 1)

    async def test_cancellation_closes_every_metadata_connection(self):
        peers = [await self.peer("mute") for _ in range(3)] + [await self.peer("silent")]
        task = asyncio.create_task(self.resolve(peers, peer_timeout=30.0, timeout=30.0))
        for _ in range(100):
            await asyncio.sleep(0.02)
            if sum(p.connections for p in peers) == 4 and all(p.requests for p in peers[:3]):
                break
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        for _ in range(50):
            if not any(p.open for p in peers):
                break
            await asyncio.sleep(0.02)
        self.assertFalse(any(p.open for p in peers))

    async def test_metadata_size_cap_is_enforced(self):
        huge = await self.peer("huge-size")
        with self.assertRaises(DownloadError) as caught:
            await self.resolve([huge], timeout=3.0)
        self.assertFalse(huge.requests)
        self.assertIn("metadata size exceeds limit", " ".join(caught.exception.report["metadata"]["errors"]))

    async def test_concurrency_is_bounded(self):
        with self.assertRaises(ValueError):
            await self.resolve([], concurrency=17)
        with self.assertRaises(ValueError):
            await self.resolve([], request_timeout=float("nan"))

    async def test_download_after_mixed_metadata_swarm(self):
        source = FileSource(self.torrent, self.source)
        self.addCleanup(source.close)
        seeder = SeedServer(self.torrent, source)
        orig_serve = seeder._serve

        async def delayed_serve(reader, writer):
            # Let the lying metadata peer answer round 1 before the native
            # seeder finishes all metadata blocks on its own.
            try:
                await asyncio.sleep(0.15)
            except BaseException:
                writer.close()
                raise
            await orig_serve(reader, writer)

        seeder._serve = delayed_serve
        port = await seeder.start("127.0.0.1", 0)
        self.addAsyncCleanup(seeder.close)
        bad = [await self.peer("lie"), await self.peer("silent"), await self.peer("no-bep9")]
        out = self.root / "out"
        report = await download_magnet(
            self.magnet, [p.address for p in bad] + [("127.0.0.1", port)], out,
            metadata_timeout=10.0, timeout=3.0, piece_timeout=10.0, use_trackers=False,
            use_dht=False, use_lsd=False, port_mapping=False, listen_host="127.0.0.1")
        self.assertTrue(report["complete"])
        self.assertEqual(report["metadata"]["metadata_banned"], 1)
        for path in self.source.iterdir():
            self.assertEqual((out / path.name).read_bytes(), path.read_bytes())

    async def test_protocol_violations_ban_the_peer(self):
        for mode in ("unsolicited", "bad-total"):
            with self.subTest(mode=mode):
                bad = await self.peer(mode)
                honest = await self.peer(delay=0.2)  # the bad peer answers first
                torrent, addresses, report = await self.resolve([bad, honest])
                self.assertEqual(torrent.info_bytes, self.info)
                self.assertEqual(report["metadata_banned"], 1)
                self.assertNotIn(bad.address, addresses)
                self.assertIn(honest.address, addresses)

    async def test_oversized_extended_frame_closes_the_peer(self):
        bad = await self.peer("oversized")
        honest = await self.peer(delay=0.2)
        torrent, _, report = await self.resolve([bad, honest])
        self.assertEqual(torrent.info_bytes, self.info)
        self.assertIn("oversized extended message", " ".join(report["errors"]))
        self.assertEqual(report["metadata_hash_failures"], 0)

    async def test_peer_that_leaves_mid_transfer_is_replaced(self):
        partial = [await self.peer("partial") for _ in range(2)]
        honest = await self.peer(delay=0.1)
        torrent, addresses, report = await self.resolve(partial + [honest])
        self.assertEqual(torrent.info_bytes, self.info)
        self.assertEqual(report["metadata_banned"], 0)
        self.assertTrue(all(p.requests for p in partial))
        self.assertEqual(set(addresses), {p.address for p in partial + [honest]})

    async def test_hash_correct_private_or_invalid_metadata_stops_at_once(self):
        fields = decode(self.info)
        fields[b"private"] = 1
        private = encode(fields)
        invalid = encode({b"name": b"x"})  # hash-correct, but no valid manifest
        for info, needle in ((private, "private"), (invalid, "")):
            with self.subTest(needle=needle or "invalid"):
                magnet = Magnet.parse(f"magnet:?xt=urn:btih:{sha1(info).hexdigest()}")
                peers = [await self.peer(info=info) for _ in range(2)]
                started = perf_counter()
                with self.assertRaises(DownloadError) as caught:
                    await self.resolve(peers, magnet=magnet)
                self.assertLess(perf_counter() - started, 2.0)
                metadata = caught.exception.report["metadata"]
                self.assertEqual(metadata["metadata_hash_failures"], 0)
                self.assertEqual(metadata["metadata_banned"], 0)
                self.assertIn(needle, " ".join(metadata["errors"]))
                self.assertEqual(sum(p.connections for p in peers), 2)  # no retry round

    async def test_tracker_stop_announce_is_deferred_and_bounded(self):
        honest = await self.peer()
        tracker = FakeTracker([honest.address], stop_delay=0.5)
        url = await tracker.start()
        self.addAsyncCleanup(tracker.close)
        magnet = Magnet.parse(f"magnet:?xt=urn:btih:{self.torrent.info_hash.hex()}&tr={url}")
        deferred = []
        started = perf_counter()
        torrent, addresses, _ = await resolve(magnet, timeout=10.0, peer_timeout=3.0, use_dht=False,
                                              listen_host="127.0.0.1", deferred=deferred)
        self.assertLess(perf_counter() - started, 0.45)  # did not wait for the stop reply
        self.assertEqual(torrent.info_bytes, self.info)
        self.assertEqual(addresses, (honest.address,))
        self.assertEqual(len(deferred), 1)
        await asyncio.wait_for(asyncio.gather(*deferred), 2.0)
        self.assertEqual(tracker.events, ["started", "stopped"])
        # Without a deferred list the stop is awaited, and capped at 1 s.
        tracker.stop_delay = 5.0
        started = perf_counter()
        await resolve(magnet, timeout=10.0, peer_timeout=3.0, use_dht=False, listen_host="127.0.0.1")
        self.assertLess(perf_counter() - started, 2.5)
        self.assertEqual(tracker.events[-1], "stopped")

    async def test_cancel_during_deferred_stop_cancels_it(self):
        honest = await self.peer()
        tracker = FakeTracker([honest.address], stop_delay=5.0)
        url = await tracker.start()
        self.addAsyncCleanup(tracker.close)
        magnet = Magnet.parse(f"magnet:?xt=urn:btih:{self.torrent.info_hash.hex()}&tr={url}")
        payload_done = asyncio.Event()

        async def payload(*args, **kwargs):  # isolate the metadata stage's stop
            payload_done.set()
            return dict(complete=True, completion_seconds=0.0)

        with mock.patch("cbtorrent.magnet.download", payload):
            task = asyncio.create_task(download_magnet(
                magnet, [], self.root / "cancelled", metadata_timeout=10.0, timeout=3.0,
                use_dht=False, use_lsd=False, port_mapping=False, listen_host="127.0.0.1"))
            await asyncio.wait_for(payload_done.wait(), 5.0)
            await asyncio.sleep(0.05)
            self.assertFalse(task.done())  # waiting on the deferred stop announce
            self.assertEqual(tracker.events, ["started", "stopped"])
            task.cancel()
            started = perf_counter()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertLess(perf_counter() - started, 0.3)

if __name__ == "__main__":
    unittest.main()
