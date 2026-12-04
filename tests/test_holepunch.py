"""ut_holepunch codec, mediator policy, rendezvous, and a loopback exchange.

The mediator tests inject a recording endpoint and clock, so they pin exactly
which datagrams would leave the uTP socket and how often.  The last test runs
two real `UtpEndpoint`s on 127.0.0.1 and exchanges the extension messages over
a uTP stream: no NAT is involved, only the protocol and the connect attempt.
"""
import asyncio
import struct
import tempfile
import unittest
from pathlib import Path

from cbtorrent.bencode import decode, encode
from cbtorrent.extensions import handshake as extension_handshake
from cbtorrent.holepunch import (
    MAX_MESSAGE, MAX_PEER_ID, MIN_PUNCH_INTERVAL, MSG_CONNECT, MSG_RENDEZVOUS,
    PUNCH_COUNT, PUNCH_DATAGRAM, HolepunchSession, compact_addr, decode_message,
    encode_message, is_punchable, negotiate, normalize_addr, parse_compact_addr,
)
from cbtorrent.utp import UtpEndpoint


class FakeEndpoint:
    def __init__(self):
        self.sent = []
        self.connects = []

    def _send_datagram(self, data, addr):
        self.sent.append((bytes(data), addr))

    async def connect(self, addr, *, timeout=10.0):
        self.connects.append(addr)
        return object(), FakeWriter()


class FakeWriter:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True

    async def wait_closed(self):
        pass


class FakePeer:
    def __init__(self, remote=("127.0.0.1", 40000)):
        self.remote = remote
        self.sent = []

    async def send(self, data):
        self.sent.append(bytes(data))


class StreamPeer(FakePeer):
    """A peer shim that really writes extension frames to a uTP stream."""

    def __init__(self, writer):
        super().__init__(normalize_addr(writer.get_extra_info("peername")))
        self.writer = writer

    async def send(self, data):
        await super().send(data)
        self.writer.write(data)
        await self.writer.drain()


def extended_body(frame):
    """Strip the 4-byte frame length and return (extension id, payload)."""
    size = struct.unpack("!I", frame[:4])[0]
    body = frame[4:]
    assert size == len(body)
    assert body[0] == 20
    return body[1], body[2:]


async def wait_until(predicate, timeout=2.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() > deadline:
            raise AssertionError("condition was not reached in time")
        await asyncio.sleep(0.001)


class CodecTests(unittest.TestCase):
    def test_round_trip(self):
        peer_id = b"-CB0002-abcdefghijkl"
        data = encode_message(MSG_CONNECT, ("192.168.1.5", 6881), port=40000,
                              peer_id=peer_id)
        message = decode_message(data)
        self.assertEqual(message.msg, MSG_CONNECT)
        self.assertEqual(message.addr, ("192.168.1.5", 6881))
        self.assertEqual(message.port, 40000)
        self.assertEqual(message.peer_id, peer_id)
        minimal = decode_message(encode_message(MSG_RENDEZVOUS, ("10.0.0.2", 51413)))
        self.assertEqual(minimal.msg, MSG_RENDEZVOUS)
        self.assertEqual(minimal.addr, ("10.0.0.2", 51413))
        self.assertIsNone(minimal.port)
        self.assertIsNone(minimal.peer_id)

    def test_compact_address_is_ipv4_only(self):
        self.assertEqual(parse_compact_addr(compact_addr(("127.0.0.1", 9))),
                         ("127.0.0.1", 9))
        self.assertEqual(normalize_addr(("::ffff:10.0.0.1", 7)), ("10.0.0.1", 7))
        with self.assertRaises(ValueError):
            compact_addr(("::1", 9))
        with self.assertRaises(ValueError):
            compact_addr(("not-an-ip", 9))
        with self.assertRaises(ValueError):
            parse_compact_addr(b"\x7f\x00\x00\x01")

    def test_malformed_and_oversized_messages(self):
        addr = compact_addr(("127.0.0.1", 1))
        bad = [
            b"",
            b"x" * (MAX_MESSAGE + 1),
            b"not-bencode",
            b"d1:ai1e1:bi2ee",
            encode([b"msg"]),
            encode({b"msg": 2, b"addr": addr}),
            encode({b"msg": 0, b"addr": b"\x7f\x00\x00\x01"}),
            encode({b"msg": 0, b"addr": addr, b"port": 70000}),
            encode({b"msg": 0, b"addr": addr, b"peer_id": b"x" * (MAX_PEER_ID + 1)}),
        ]
        for data in bad:
            with self.subTest(data=data[:24]):
                with self.assertRaises(ValueError):
                    decode_message(data)

    def test_negotiate_handshake(self):
        payload = encode({b"m": {b"ut_holepunch": 7}})
        self.assertEqual(negotiate(payload), 7)
        for value in (0, 256, -1, b"7"):
            self.assertIsNone(negotiate(encode({b"m": {b"ut_holepunch": value}})))
        self.assertIsNone(negotiate(b""))
        self.assertIsNone(negotiate(b"junk"))
        self.assertIsNone(negotiate(encode({b"m": []})))

    def test_handshake_advertises_extension(self):
        body = extension_handshake(holepunch=3)[6:]  # 4-byte length + 20, 0
        fields = decode(body)
        self.assertEqual(fields[b"m"][b"ut_holepunch"], 3)
        self.assertEqual(negotiate(body), 3)
        self.assertNotIn(b"ut_holepunch", decode(extension_handshake()[6:])[b"m"])

    def test_punchable_addresses(self):
        for host in ("127.0.0.1", "10.1.2.3", "192.168.1.2", "172.16.0.1",
                     "169.254.1.1", "8.8.8.8", "1.1.1.1"):
            self.assertTrue(is_punchable(host), host)
        for host in ("0.0.0.0", "224.0.0.1", "255.255.255.255", "not-an-ip"):
            self.assertFalse(is_punchable(host), host)


class MediatorTests(unittest.IsolatedAsyncioTestCase):
    def session(self, endpoint, **kwargs):
        self.now = [0.0]
        return HolepunchSession(endpoint, clock=lambda: self.now[0], **kwargs)

    async def test_punches_observed_address_then_rendezvous(self):
        endpoint = FakeEndpoint()
        session = self.session(endpoint)
        peer = FakePeer(remote=("127.0.0.1", 5000))
        handled = await session.on_message(
            peer, encode_message(MSG_CONNECT, ("127.0.0.1", 1234), port=1234,
                                 peer_id=b"-CB0002-aaaa"),
            peer.remote, 9)
        self.assertTrue(handled)
        self.assertEqual(len(endpoint.sent), PUNCH_COUNT)
        self.assertTrue(all(data == PUNCH_DATAGRAM for data, _ in endpoint.sent))
        self.assertTrue(all(addr == peer.remote for _, addr in endpoint.sent))
        self.assertEqual(len(peer.sent), 1)
        identifier, payload = extended_body(peer.sent[0])
        self.assertEqual(identifier, 9)
        reply = decode_message(payload)
        self.assertEqual(reply.msg, MSG_RENDEZVOUS)
        self.assertEqual(reply.addr, peer.remote)
        self.assertEqual(reply.port, 5000)
        self.assertEqual(reply.peer_id, b"-CB0002-aaaa")
        self.assertEqual(session.stats["punches"], 1)
        self.assertEqual(session.stats["punch_datagrams"], PUNCH_COUNT)

    async def test_never_punches_outside_observed_address(self):
        endpoint = FakeEndpoint()
        session = self.session(endpoint)
        peer = FakePeer(remote=("127.0.0.1", 5000))
        handled = await session.on_message(
            peer, encode_message(MSG_CONNECT, ("10.0.0.9", 5000)),
            peer.remote, 9)
        self.assertTrue(handled)
        self.assertEqual(endpoint.sent, [])
        self.assertEqual(peer.sent, [])
        self.assertEqual(session.stats["rejected"], 1)

    async def test_punches_public_observed_address(self):
        # A NATed peer is observed at its public mapping; that is what to punch.
        endpoint = FakeEndpoint()
        session = self.session(endpoint)
        peer = FakePeer(remote=("8.8.8.8", 5000))
        await session.on_message(
            peer, encode_message(MSG_CONNECT, ("8.8.8.8", 5000)),
            peer.remote, 9)
        self.assertEqual(len(endpoint.sent), PUNCH_COUNT)
        self.assertTrue(all(addr == peer.remote for _, addr in endpoint.sent))
        self.assertEqual(session.stats["punches"], 1)

    async def test_rate_limits_per_address_and_globally(self):
        endpoint = FakeEndpoint()
        session = self.session(endpoint, max_punches=2)
        peer = FakePeer(remote=("127.0.0.1", 5000))
        payload = encode_message(MSG_CONNECT, peer.remote)
        await session.on_message(peer, payload, peer.remote, 9)
        await session.on_message(peer, payload, peer.remote, 9)
        self.assertEqual(len(endpoint.sent), PUNCH_COUNT)  # same address too soon
        self.now[0] += MIN_PUNCH_INTERVAL
        await session.on_message(peer, payload, peer.remote, 9)
        self.assertEqual(len(endpoint.sent), 2 * PUNCH_COUNT)
        other = FakePeer(remote=("127.0.0.2", 5000))
        await session.on_message(other, encode_message(MSG_CONNECT, other.remote),
                                 other.remote, 9)
        self.assertEqual(len(endpoint.sent), 2 * PUNCH_COUNT)  # global budget
        self.now[0] += session.punch_window
        await session.on_message(other, encode_message(MSG_CONNECT, other.remote),
                                 other.remote, 9)
        self.assertEqual(len(endpoint.sent), 3 * PUNCH_COUNT)

    async def test_malformed_messages_are_ignored(self):
        endpoint = FakeEndpoint()
        session = self.session(endpoint)
        peer = FakePeer(remote=("127.0.0.1", 5000))
        for payload in (b"", b"junk", b"x" * (MAX_MESSAGE + 1),
                        encode({b"msg": 0, b"addr": b"\x01\x02"})):
            self.assertFalse(await session.on_message(peer, payload, peer.remote, 9))
        self.assertEqual(endpoint.sent, [])
        self.assertEqual(peer.sent, [])
        self.assertEqual(session.stats["invalid"], 4)


class TargetTests(unittest.IsolatedAsyncioTestCase):
    async def test_rendezvous_triggers_one_connect_attempt(self):
        attempts = []
        connected = asyncio.Event()

        async def connect(addr):
            attempts.append(addr)
            connected.set()
            return object(), FakeWriter()

        session = HolepunchSession(FakeEndpoint(), connect=connect, clock=lambda: 0.0)
        peer = FakePeer()
        peer.holepunch_id = 4
        task = asyncio.create_task(session.holepunch(("127.0.0.1", 6881), peer))
        await wait_until(lambda: bool(peer.sent))
        identifier, payload = extended_body(peer.sent[0])
        self.assertEqual(identifier, 4)
        self.assertEqual(decode_message(payload).msg, MSG_CONNECT)
        observed = ("127.0.0.1", 62000)
        await session.on_message(peer, encode_message(MSG_RENDEZVOUS, observed, port=62000),
                                 peer.remote, 4)
        self.assertEqual(await asyncio.wait_for(task, 1), observed)
        await asyncio.wait_for(connected.wait(), 1)
        self.assertEqual(attempts, [observed])
        self.assertEqual(session.stats["rendezvous"], 1)
        self.assertEqual(session.stats["connects"], 1)

    async def test_timeout_and_peer_close_resolve_to_none(self):
        session = HolepunchSession(FakeEndpoint(), clock=lambda: 0.0)
        peer = FakePeer()
        self.assertIsNone(await session.holepunch(
            ("127.0.0.1", 6881), peer, 4, timeout=0.01))
        task = asyncio.create_task(session.holepunch(("127.0.0.1", 6881), peer, 4))
        await wait_until(lambda: len(peer.sent) == 2)
        session.peer_closed(peer)
        self.assertIsNone(await asyncio.wait_for(task, 1))

    async def test_duplicate_request_for_one_peer_is_rejected(self):
        session = HolepunchSession(FakeEndpoint(), clock=lambda: 0.0)
        peer = FakePeer()
        task = asyncio.create_task(session.holepunch(("127.0.0.1", 6881), peer, 4))
        await wait_until(lambda: bool(peer.sent))
        with self.assertRaises(ValueError):
            await session.holepunch(("127.0.0.1", 6881), peer, 4)
        session.peer_closed(peer)
        self.assertIsNone(await asyncio.wait_for(task, 1))
        await session.close()


class OptionTests(unittest.IsolatedAsyncioTestCase):
    async def test_holepunch_requires_utp(self):
        from cbtorrent.client import download
        from cbtorrent.seeder import SeedServer

        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ValueError):
                await download(None, [], Path(tmp) / "out", transport="tcp",
                               holepunch=True)
        with self.assertRaises(ValueError):
            SeedServer(None, None, enable_utp=False, holepunch=True)


class LoopbackExchangeTests(unittest.IsolatedAsyncioTestCase):
    async def test_connect_and_rendezvous_over_utp(self):
        loop = asyncio.get_running_loop()
        accepted = loop.create_future()

        def on_accept(reader, writer):
            if not accepted.done():
                accepted.set_result((reader, writer))

        mediator = UtpEndpoint(on_accept=on_accept)
        target = UtpEndpoint()
        self.addAsyncCleanup(mediator.close)
        self.addAsyncCleanup(target.close)
        mediator_port = await mediator.start("127.0.0.1", 0)
        target_port = await target.start("127.0.0.1", 0)
        target_reader, target_writer = await target.connect(
            ("127.0.0.1", mediator_port), timeout=5)
        mediator_reader, mediator_writer = await asyncio.wait_for(accepted, 5)

        mediator_peer = StreamPeer(mediator_writer)
        target_peer = StreamPeer(target_writer)
        mediator_session = HolepunchSession(mediator, clock=lambda: 0.0)
        attempts = []

        async def connect(addr):
            attempts.append(addr)
            return object(), FakeWriter()

        target_session = HolepunchSession(target, connect=connect, clock=lambda: 0.0)
        self.addAsyncCleanup(mediator_session.close)
        self.addAsyncCleanup(target_session.close)

        async def mediator_loop():
            while True:
                size = struct.unpack("!I", await mediator_reader.readexactly(4))[0]
                body = await mediator_reader.readexactly(size)
                if body[0] != 20:
                    continue
                await mediator_session.on_message(
                    mediator_peer, body[2:], mediator_peer.remote, body[1])

        async def target_loop():
            while True:
                size = struct.unpack("!I", await target_reader.readexactly(4))[0]
                body = await target_reader.readexactly(size)
                if body[0] != 20:
                    continue
                await target_session.on_message(
                    target_peer, body[2:], target_peer.remote, body[1])

        mediator_task = asyncio.create_task(mediator_loop())
        target_task = asyncio.create_task(target_loop())
        self.addCleanup(mediator_task.cancel)
        self.addCleanup(target_task.cancel)
        observed = await asyncio.wait_for(
            target_session.holepunch(("127.0.0.1", target_port), target_peer, 3), 5)
        self.assertEqual(observed, ("127.0.0.1", target_port))
        await wait_until(lambda: bool(attempts))
        self.assertEqual(attempts, [("127.0.0.1", target_port)])
        self.assertEqual(mediator_session.stats["punch_datagrams"], PUNCH_COUNT)


if __name__ == "__main__":
    unittest.main()
