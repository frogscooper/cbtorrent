"""BEP 29 uTP transport: loss, reordering, window limits, close and cancellation.

Every test runs two `UtpEndpoint`s on 127.0.0.1. Loss and reordering are
injected with the endpoint's `drop_hook`, driven by a seeded RNG, so runs are
deterministic up to event-loop timing.
"""
import asyncio
import errno
import random
import socket
import unittest
from unittest import mock

from cbtorrent import utp
from cbtorrent.utp import (
    HEADER_LEN, INIT_CWND, MAX_RECV_BUF, MIN_CWND, MSS, ST_DATA, ST_FIN, ST_STATE,
    LedbatController, UtpEndpoint, pack_packet, unpack_packet,
)


def _payload(size: int, seed: int = 7) -> bytes:
    return random.Random(seed).randbytes(size)


def _pkt_type(frame) -> int:
    return frame[0] >> 4


class UtpPair:
    """A connected client/server stream over two loopback endpoints."""

    def __init__(self, client_hook=None, server_hook=None):
        self.client_hook = client_hook
        self.server_hook = server_hook

    async def __aenter__(self):
        loop = asyncio.get_running_loop()
        accepted = loop.create_future()

        def on_accept(reader, writer):
            if not accepted.done():
                accepted.set_result((reader, writer))

        self.server = UtpEndpoint(on_accept=on_accept, drop_hook=self.server_hook)
        self.client = UtpEndpoint(drop_hook=self.client_hook)
        for hook, endpoint in ((self.server_hook, self.server), (self.client_hook, self.client)):
            if hasattr(hook, "endpoint"):
                hook.endpoint = endpoint  # hooks that re-inject delayed packets
        port = await self.server.start("127.0.0.1", 0)
        await self.client.start("127.0.0.1", 0)
        self.c_reader, self.c_writer = await self.client.connect(("127.0.0.1", port), timeout=5)
        self.s_reader, self.s_writer = await asyncio.wait_for(accepted, 5)
        return self

    async def __aexit__(self, *exc):
        await self.client.close()
        await self.server.close()


class Reorderer:
    """drop_hook that delays a fraction of data packets so later ones overtake them."""

    def __init__(self, rate: float, seed: int, delay: float = 0.004):
        self.rng = random.Random(seed)
        self.rate = rate
        self.delay = delay
        self.endpoint: UtpEndpoint | None = None
        self.delayed = 0

    def __call__(self, frame: bytes, addr) -> bool:
        if _pkt_type(frame) != ST_DATA or self.rng.random() >= self.rate:
            return False
        self.delayed += 1
        asyncio.get_running_loop().call_later(self.delay, self.endpoint._raw_send, frame, addr)
        return True


class Jitter:
    """drop_hook that delays every packet by `base` plus uniform 0..`jitter` seconds."""

    def __init__(self, base: float, jitter: float, seed: int):
        self.rng = random.Random(seed)
        self.base = base
        self.jitter = jitter
        self.endpoint: UtpEndpoint | None = None

    def __call__(self, frame: bytes, addr) -> bool:
        wait = self.base + self.rng.random() * self.jitter
        asyncio.get_running_loop().call_later(wait, self.endpoint._raw_send, frame, addr)
        return True


class Dropper:
    """drop_hook that drops data packets: by seeded probability and/or an explicit index set."""

    def __init__(self, rate: float = 0.0, seed: int = 1, indices=(), types=(ST_DATA,)):
        self.rng = random.Random(seed)
        self.rate = rate
        self.indices = set(indices)
        self.types = types
        self.seen = 0
        self.dropped = 0

    def __call__(self, frame: bytes, addr) -> bool:
        if _pkt_type(frame) not in self.types:
            return False
        index = self.seen
        self.seen += 1
        if index in self.indices or self.rng.random() < self.rate:
            self.dropped += 1
            return True
        return False


async def _transfer(writer, reader, data: bytes, *, chunk: int = 64 * 1024) -> bytes:
    async def send():
        for i in range(0, len(data), chunk):
            writer.write(data[i:i + chunk])
            await writer.drain()

    sender = asyncio.create_task(send())
    try:
        received = await reader.readexactly(len(data))
        await sender
    finally:
        sender.cancel()
    return received


class UtpCodecTests(unittest.TestCase):
    def test_sack_roundtrip_and_malformed_extensions(self):
        frame = pack_packet(ST_STATE, 7, 1, 2, 3, 4, 5, b"xy", sack=b"\x05\x00\x00\x80")
        self.assertEqual(unpack_packet(frame), (ST_STATE, 7, 1, 2, 3, 4, 5, b"\x05\x00\x00\x80", b"xy"))
        with self.assertRaises(ValueError):
            unpack_packet(frame[:HEADER_LEN + 3])  # truncated extension
        with self.assertRaises(ValueError):
            unpack_packet(b"\x01" * 10)
        with self.assertRaises(ValueError):
            pack_packet(ST_STATE, 1, 0, 0, 0, 0, 0, sack=b"\x01\x02")  # not a 4-byte multiple


class LedbatTests(unittest.TestCase):
    def test_slow_start_then_backoff_above_target(self):
        cc = LedbatController()
        for i in range(6):
            cc.observe_delay(5_000, MSS, i * 0.01)
        self.assertTrue(cc.slow_start)
        grown = cc.cwnd
        self.assertGreater(grown, INIT_CWND)
        for i in range(12):
            cc.observe_delay(180_000, MSS, 0.2 + i * 0.02)
        self.assertFalse(cc.slow_start)
        self.assertLess(cc.cwnd, grown)

    def test_loss_halves_and_timeout_restarts_from_one_packet(self):
        cc = LedbatController(init_cwnd=40 * MSS)
        cc.on_loss()
        self.assertEqual(cc.cwnd, 20 * MSS)
        self.assertEqual(cc.ssthresh, 20 * MSS)
        self.assertFalse(cc.slow_start)
        cc.on_timeout()
        self.assertEqual(cc.cwnd, MIN_CWND)
        self.assertEqual(cc.ssthresh, 10 * MSS)
        self.assertTrue(cc.slow_start)
        # Slow start ends at ssthresh, not at the queuing-delay target.
        for i in range(200):
            cc.observe_delay(1_000, MSS, 1.0 + i * 0.001)
            if not cc.slow_start:
                break
        self.assertFalse(cc.slow_start)
        self.assertGreaterEqual(cc.cwnd, 10 * MSS)
        self.assertLess(cc.cwnd, 12 * MSS)

    def test_base_delay_expires_after_two_minutes(self):
        cc = LedbatController()
        cc.observe_delay(1_000, MSS, 0.0)
        for t in range(5, 130, 5):
            cc.observe_delay(50_000, MSS, float(t))
        self.assertEqual(cc.base_delay_us, 50_000)
        self.assertEqual(cc.last_queuing_delay_us, 0)


class UtpStreamTests(unittest.IsolatedAsyncioTestCase):
    async def _ipv6_pair(self, server_host, client_host, dial_host):
        loop = asyncio.get_running_loop()
        accepted = loop.create_future()

        def on_accept(reader, writer):
            if not accepted.done():
                accepted.set_result((reader, writer))

        problems = []
        previous_handler = loop.get_exception_handler()

        def handler(_loop, context):
            problems.append(context.get("message") or repr(context))

        loop.set_exception_handler(handler)

        def sockinfo(endpoint):
            if endpoint._sock is not None:
                return f"raw {endpoint._sock.getsockname()} family={endpoint._sock.family}"
            sock = endpoint.transport.get_extra_info("socket")
            v6only = None
            if sock.family == socket.AF_INET6:
                try:
                    v6only = sock.getsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY)
                except OSError:
                    v6only = "?"
            return (f"{type(endpoint.transport).__name__} {sock.getsockname()} "
                    f"family={sock.family} v6only={v6only}")

        class Probe(UtpEndpoint):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.received, self.send_errors, self.sent = [], [], []

            def _on_datagram(self, data, addr):
                self.received.append((addr, len(data)))
                return super()._on_datagram(data, addr)

            def _raw_send(self, data, addr):
                self.sent.append((len(data), addr))
                if self.transport is not None and self._sock is None:
                    try:
                        self.transport.sendto(data, self._socket_address(addr))
                    except OSError as error:
                        self.send_errors.append((addr, repr(error)))
                    return
                return super()._raw_send(data, addr)

        server = Probe(on_accept=on_accept)
        client = Probe()
        try:
            port = await server.start(server_host, 0)
            await client.start(client_host, 0)
            try:
                c_reader, c_writer = await client.connect((dial_host, port), timeout=5)
            except TimeoutError:
                raw = "no-transport"
                if client.transport is not None and server.transport is not None:
                    sockname = server.transport.get_extra_info("sockname")
                    mark = len(server.received)
                    client.transport.sendto(b"two-tuple", (sockname[0], sockname[1]))
                    await asyncio.sleep(0.2)
                    two = len(server.received) > mark
                    mark = len(server.received)
                    client.transport.sendto(b"four-tuple", (sockname[0], sockname[1], 0, 0))
                    await asyncio.sleep(0.2)
                    four = len(server.received) > mark
                    raw = f"two_tuple={two} four_tuple={four}"
                raise AssertionError(
                    f"raw={raw} "
                    f"uTP connect timed out: port={port} "
                    f"server=[{sockinfo(server)}] client=[{sockinfo(client)}] "
                    f"server_conns={list(server._conns)} client_conns={list(client._conns)} "
                    f"server_got={server.received[:4]} client_got={client.received[:4]} "
                    f"client_sent={client.sent[:6]} server_sent={server.sent[:6]} "
                    f"server_send_errors={server.send_errors[:4]} "
                    f"client_send_errors={client.send_errors[:4]} "
                    f"loop_problems={problems[:4]}") from None
            s_reader, s_writer = await asyncio.wait_for(accepted, 5)
            return server, client, (c_reader, c_writer), (s_reader, s_writer)
        except BaseException:
            await client.close()
            await server.close()
            raise
        finally:
            loop.set_exception_handler(previous_handler)

    async def test_asyncio_ipv6_datagram_probe(self):
        """Plain asyncio datagrams on ::1: tells a uTP bug from a runner limitation."""
        if not self._has_ipv6_loopback():
            self.skipTest("IPv6 loopback unavailable")
        loop = asyncio.get_running_loop()
        received = loop.create_future()

        class Receiver(asyncio.DatagramProtocol):
            def datagram_received(self, data, addr):
                if not received.done():
                    received.set_result(data)

        server_transport, _ = await loop.create_datagram_endpoint(
            Receiver, local_addr=("::1", 0))
        client_transport, _ = await loop.create_datagram_endpoint(
            Receiver, local_addr=("::1", 0))
        try:
            client_transport.sendto(b"probe", server_transport.get_extra_info("sockname"))
            self.assertEqual(await asyncio.wait_for(received, 3), b"probe")
        finally:
            client_transport.close()
            server_transport.close()

    @staticmethod
    def _has_ipv6_loopback():
        if not socket.has_ipv6:
            return False
        try:
            probe = socket.socket(socket.AF_INET6, socket.SOCK_DGRAM)
            try:
                probe.bind(("::1", 0))
            finally:
                probe.close()
            return True
        except OSError:
            return False

    async def test_ipv6_loopback_transfer(self):
        if not self._has_ipv6_loopback():
            self.skipTest("IPv6 loopback unavailable")
        up, down = _payload(200_000, 5), _payload(150_000, 6)
        server, client, c, s = await self._ipv6_pair("::1", "::1", "::1")
        try:
            got_down, got_up = await asyncio.gather(
                _transfer(c[1], s[0], up), _transfer(s[1], c[0], down))
            self.assertEqual(got_down, up)
            self.assertEqual(got_up, down)
            c[1].close()
            self.assertEqual(await s[0].read(), b"")
        finally:
            await client.close()
            await server.close()

    async def test_ipv4_peer_on_a_dual_stack_socket(self):
        if not self._has_ipv6_loopback():
            self.skipTest("IPv6 loopback unavailable")
        try:
            server, client, c, s = await self._ipv6_pair("::", "127.0.0.1", "127.0.0.1")
        except OSError:
            self.skipTest("dual-stack sockets unavailable")
        try:
            data = _payload(100_000, 7)
            got_c, got_s = await asyncio.gather(
                _transfer(c[1], s[0], data), _transfer(s[1], c[0], data))
            self.assertEqual(got_c, data)
            self.assertEqual(got_s, data)
            # The accepted peer keeps the plain IPv4 identity the rest of the app uses.
            self.assertIn("127.0.0.1", {conn.remote[0] for conn in server._conns.values()})
        finally:
            await client.close()
            await server.close()

    async def test_clean_transfer_both_directions_and_close(self):
        up, down = _payload(600_000, 1), _payload(300_000, 2)
        async with UtpPair() as p:
            got_down, got_up = await asyncio.gather(
                _transfer(p.c_writer, p.s_reader, up), _transfer(p.s_writer, p.c_reader, down))
            self.assertEqual(got_down, up)
            self.assertEqual(got_up, down)
            p.c_writer.close()
            p.s_writer.close()
            self.assertEqual(await p.s_reader.read(), b"")
            self.assertEqual(await p.c_reader.read(), b"")
            await asyncio.wait_for(asyncio.gather(p.c_writer.wait_closed(), p.s_writer.wait_closed()), 2)
            self.assertEqual(p.client._conns, {})
            self.assertEqual(p.server._conns, {})
            with self.assertRaises(ConnectionResetError):
                p.c_writer.write(b"after close")

    async def test_random_loss_is_repaired_with_fast_retransmit(self):
        data = _payload(2_000_000, 3)
        dropper = Dropper(rate=0.03, seed=11)
        async with UtpPair(server_hook=dropper) as p:
            got = await asyncio.wait_for(_transfer(p.s_writer, p.c_reader, data), 30)
            stats = p.s_writer.get_extra_info("utp_stats")
        self.assertEqual(got, data)
        self.assertGreater(dropper.dropped, 10)
        self.assertGreater(stats["fast_retransmits"], 0)
        self.assertGreater(stats["sacked_packets"], 0)
        # Repair cost stays close to what was lost (no go-back-N storm on a clean RTT).
        self.assertLess(stats["fast_retransmits"] + stats["timeout_retransmits"], 4 * dropper.dropped + 20)

    async def test_ack_loss_does_not_stall(self):
        data = _payload(1_000_000, 4)
        ack_dropper = Dropper(rate=0.2, seed=5, types=(ST_STATE,))
        async with UtpPair(client_hook=ack_dropper) as p:
            got = await asyncio.wait_for(_transfer(p.s_writer, p.c_reader, data), 30)
        self.assertEqual(got, data)
        self.assertGreater(ack_dropper.dropped, 0)

    async def test_reordering_is_delivered_in_order_with_sack(self):
        data = _payload(1_500_000, 5)
        reorder = Reorderer(rate=0.1, seed=9)
        async with UtpPair(server_hook=reorder) as p:
            got = await asyncio.wait_for(_transfer(p.s_writer, p.c_reader, data), 30)
            stats = p.s_writer.get_extra_info("utp_stats")
            self.assertEqual(p.client._conns and next(iter(p.client._conns.values()))._reorder, {})
        self.assertEqual(got, data)
        self.assertGreater(reorder.delayed, 50)
        self.assertGreater(stats["sacked_packets"], 0)

    async def test_reordering_within_rtt_is_not_treated_as_loss(self):
        # 5 ms one-way delay with up to 2 ms of jitter on every packet: heavy
        # reordering, but less than an RTT, and nothing is lost.
        data = _payload(1_500_000, 12)
        async with UtpPair(server_hook=Jitter(0.005, 0.002, 1), client_hook=Jitter(0.005, 0.002, 2)) as p:
            got = await asyncio.wait_for(_transfer(p.s_writer, p.c_reader, data), 30)
            stats = p.s_writer.get_extra_info("utp_stats")
        self.assertEqual(got, data)
        self.assertGreater(stats["sacked_packets"], 100)  # reordering really happened
        # Retransmissions here are all spurious; the reordering window keeps them rare
        # (a 3-SACK rule alone resends hundreds of packets and collapses cwnd).
        self.assertLess(stats["fast_retransmits"] + stats["timeout_retransmits"], 20)
        self.assertEqual(stats["timeouts"], 0)

    async def test_tail_loss_is_repaired_without_timeout(self):
        # 80 data packets; the second to last is dropped once. Only one packet
        # follows it, so three SACKs never arrive: the RACK timer resends it.
        data = _payload(80 * MSS, 13)
        dropper = Dropper(indices=(78,))
        async with UtpPair(server_hook=dropper) as p:
            p.s_writer.write(data)
            got = await asyncio.wait_for(p.c_reader.readexactly(len(data)), 10)
            stats = p.s_writer.get_extra_info("utp_stats")
        self.assertEqual(got, data)
        self.assertEqual(dropper.dropped, 1)
        self.assertEqual(stats["timeouts"], 0)
        self.assertEqual(stats["fast_retransmits"], 1)

    async def test_burst_loss_cuts_cwnd_once_per_window(self):
        data = _payload(1_500_000, 6)
        # Four consecutive data packets lost from the same window.
        dropper = Dropper(indices=range(200, 204))
        cuts = []
        original = LedbatController.on_loss

        def counting_on_loss(cc):
            cuts.append(cc.cwnd)
            original(cc)

        with mock.patch.object(LedbatController, "on_loss", counting_on_loss):
            async with UtpPair(server_hook=dropper) as p:
                got = await asyncio.wait_for(_transfer(p.s_writer, p.c_reader, data), 30)
                stats = p.s_writer.get_extra_info("utp_stats")
        self.assertEqual(got, data)
        self.assertEqual(dropper.dropped, 4)
        if stats["timeouts"] == 0:
            self.assertEqual(len(cuts), 1)
            self.assertGreaterEqual(stats["fast_retransmits"], 4)

    async def test_receive_window_bounds_buffers_and_resumes(self):
        data = _payload(MAX_RECV_BUF * 2 + 12345, 7)
        async with UtpPair() as p:
            sconn = p.s_writer._conn
            cconn = p.c_reader._conn

            async def send():
                for i in range(0, len(data), 65536):
                    p.s_writer.write(data[i:i + 65536])
                    await p.s_writer.drain()

            sender = asyncio.create_task(send())
            # Nobody reads: the receiver must stop at its buffer limit and the
            # sender must stop at the advertised window and its own send limit.
            # Windows loopback (15 ms timer ticks) fills the buffer much more
            # slowly than Linux, so wait on the condition, not a fixed time.
            async with asyncio.timeout(20):
                while cconn._advertised_wnd() >= MSS:
                    await asyncio.sleep(0.02)
            await asyncio.sleep(0.2)
            self.assertLessEqual(len(cconn._recv_buf), MAX_RECV_BUF)
            self.assertLess(cconn._advertised_wnd(), MSS)
            self.assertFalse(sender.done())
            self.assertLessEqual(len(sconn._send_buf) + sconn._inflight_bytes, utp.MAX_SEND_BUF + 65536)
            self.assertLessEqual(sconn._inflight_bytes, MSS + 1)  # at most one zero-window probe
            # Draining the reader reopens the window and the stream completes.
            # (readexactly(n) needs n <= MAX_RECV_BUF, so read in pieces.)
            got = bytearray()
            async with asyncio.timeout(30):
                while len(got) < len(data):
                    got += await p.c_reader.read(256 * 1024)
            await asyncio.wait_for(sender, 5)
        self.assertEqual(bytes(got), data)

    async def test_lost_fin_is_retransmitted(self):
        data = _payload(50_000, 8)
        fin_dropper = Dropper(indices=(0,), types=(ST_FIN,))
        async with UtpPair(server_hook=fin_dropper) as p:
            p.s_writer.write(data)
            p.s_writer.close()
            got = await asyncio.wait_for(p.c_reader.read(), 5)
            while len(got) < len(data):
                more = await asyncio.wait_for(p.c_reader.read(), 5)
                self.assertTrue(more)
                got += more
            self.assertEqual(await asyncio.wait_for(p.c_reader.read(), 5), b"")
            self.assertTrue(p.c_reader.at_eof())
        self.assertEqual(got, data)
        self.assertEqual(fin_dropper.dropped, 1)

    async def test_sequence_wraparound_under_loss(self):
        data = _payload(400_000, 9)
        dropper = Dropper(rate=0.02, seed=3)
        # Acceptor's initial seq_nr = 0xFFF1, so its data crosses 0xFFFF -> 0.
        with mock.patch.object(utp.os, "urandom", return_value=b"\xff\xf0"):
            async with UtpPair(server_hook=dropper) as p:
                self.assertEqual(p.s_writer._conn.seq_nr, 0xFFF1)
                got = await asyncio.wait_for(_transfer(p.s_writer, p.c_reader, data), 30)
                self.assertLess(p.s_writer._conn.seq_nr, 0xFFF1)
        self.assertEqual(got, data)

    async def test_peer_reset_fails_reader_and_writer(self):
        async with UtpPair() as p:
            conn = p.s_writer._conn
            conn.send_reset_and_close()
            with self.assertRaises(ConnectionResetError):
                await asyncio.wait_for(p.c_reader.readexactly(10), 2)
            with self.assertRaises(ConnectionResetError):
                p.c_writer.write(b"x")

    async def test_bogus_ack_and_malformed_datagrams_are_ignored(self):
        async with UtpPair() as p:
            cconn = p.c_reader._conn
            sconn = p.s_writer._conn
            addr = p.server.sockname[:2]
            # An ACK for a sequence number the client never sent must not ack anything.
            bogus = pack_packet(ST_STATE, cconn.recv_id, 0, 0, MAX_RECV_BUF,
                                sconn.seq_nr, (cconn.seq_nr + 100) & 0xFFFF)
            p.server._raw_send(bogus, p.client.sockname[:2])
            for junk in (b"", b"\x00" * 5, b"\xff" * 30, bytes([0x51, 1]) + b"\x00" * 18):
                p.server._raw_send(junk, p.client.sockname[:2])
            await asyncio.sleep(0.05)
            data = _payload(100_000, 10)
            got = await asyncio.wait_for(_transfer(p.c_writer, p.s_reader, data), 10)
            self.assertEqual(got, data)
            self.assertEqual(addr[0], "127.0.0.1")

    async def test_dead_peer_times_out_and_unregisters(self):
        blackhole = Dropper(rate=1.0, types=(ST_DATA, ST_FIN, ST_STATE))
        async with UtpPair() as p:
            p.server._drop_hook = blackhole  # server goes silent after the handshake
            p.server.on_accept = None
            with mock.patch.object(utp, "MAX_RTO", 0.2):
                p.c_writer.write(b"x" * 10_000)
                with self.assertRaises(TimeoutError):
                    await asyncio.wait_for(p.c_reader.readexactly(1), 10)
            self.assertEqual(p.client._conns, {})
            with self.assertRaises(TimeoutError):
                await p.c_writer.drain()

    async def test_ephemeral_bind_retries_after_permission_error(self):
        endpoint = UtpEndpoint()
        calls = {"n": 0}
        real_bind = socket.socket.bind

        def deny_first(sock, addr):
            calls["n"] += 1
            if calls["n"] == 1:
                raise PermissionError(errno.EACCES, "denied")
            return real_bind(sock, addr)

        try:
            with mock.patch.object(socket.socket, "bind", deny_first):
                port = await endpoint.start("127.0.0.1", 0)
            self.assertGreater(port, 0)
            self.assertGreaterEqual(calls["n"], 2)
        finally:
            await endpoint.close()

    async def test_connect_timeout_and_cancellation_release_state(self):
        silent = UtpEndpoint()  # no on_accept: SYNs are ignored
        port = await silent.start("127.0.0.1", 0)
        client = UtpEndpoint()
        await client.start("127.0.0.1", 0)
        try:
            with self.assertRaises(TimeoutError):
                await client.connect(("127.0.0.1", port), timeout=0.3)
            self.assertEqual(client._conns, {})
            task = asyncio.create_task(client.connect(("127.0.0.1", port), timeout=10))
            await asyncio.sleep(0.05)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertEqual(client._conns, {})
        finally:
            await client.close()
            await silent.close()
        with self.assertRaises(OSError):
            await client.connect(("127.0.0.1", port))

    async def test_connection_limit_rejects_with_reset(self):
        accepted = []
        server = UtpEndpoint(on_accept=lambda r, w: accepted.append(w), max_connections=1)
        port = await server.start("127.0.0.1", 0)
        a, b = UtpEndpoint(), UtpEndpoint()
        await a.start("127.0.0.1", 0)
        await b.start("127.0.0.1", 0)
        try:
            await a.connect(("127.0.0.1", port), timeout=2)
            with self.assertRaises(ConnectionResetError):
                await b.connect(("127.0.0.1", port), timeout=2)
            self.assertEqual(len(accepted), 1)
        finally:
            for ep in (a, b, server):
                await ep.close()

    async def test_endpoint_close_wakes_blocked_reader(self):
        async with UtpPair() as p:
            pending = asyncio.create_task(p.c_reader.readexactly(100))
            await asyncio.sleep(0.02)
            await p.client.close()
            with self.assertRaises(asyncio.IncompleteReadError):
                await asyncio.wait_for(pending, 2)


if __name__ == "__main__":
    unittest.main()
