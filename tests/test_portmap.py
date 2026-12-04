"""PCP (RFC 6887) port mapping against a local fake gateway."""
import asyncio
import socket
import struct
import unittest

from cbtorrent.portmap import (
    MappingError, PCP_TCP, PortMapper, parse_pcp_reply, pcp_request, pcp_request_bytes,
)


def pcp_reply(request, *, external, lifetime, result=0):
    nonce = request[24:36]
    protocol = request[36]
    internal = struct.unpack("!H", request[40:42])[0]
    return struct.pack("!BBBBII12x12sB3xHH16s", 2, 0x81, 0, result, lifetime, 0,
                       nonce, protocol, internal, external, bytes(16))


class PcpCodecTests(unittest.TestCase):
    def test_request_layout(self):
        nonce = bytes(range(12))
        request = pcp_request_bytes(6881, 6881, 3600, "192.168.1.10", nonce)
        self.assertEqual(len(request), 60)
        self.assertEqual(request[0], 2)              # version
        self.assertEqual(request[1], 1)              # MAP
        self.assertEqual(struct.unpack("!I", request[4:8])[0], 3600)
        self.assertEqual(request[8:18], b"\0" * 10)  # IPv4-mapped client address
        self.assertEqual(request[18:20], b"\xff\xff")
        self.assertEqual(request[20:24], socket.inet_aton("192.168.1.10"))
        self.assertEqual(request[24:36], nonce)
        self.assertEqual(request[36], PCP_TCP)

    def test_reply_matching(self):
        nonce = b"n" * 12
        request = pcp_request_bytes(6881, 6881, 60, "127.0.0.1", nonce)
        self.assertEqual(parse_pcp_reply(pcp_reply(request, external=40000, lifetime=60),
                                         nonce, 6881), (40000, 60))
        self.assertIsNone(parse_pcp_reply(pcp_reply(request, external=1, lifetime=1),
                                         b"x" * 12, 6881))       # other nonce
        self.assertIsNone(parse_pcp_reply(pcp_reply(request, external=1, lifetime=1),
                                         nonce, 6882))           # other port
        self.assertIsNone(parse_pcp_reply(b"short", nonce, 6881))
        with self.assertRaisesRegex(MappingError, "result code 2"):
            parse_pcp_reply(pcp_reply(request, external=0, lifetime=0, result=2), nonce, 6881)

    def test_public_gateway_is_refused(self):
        with self.assertRaises(MappingError):
            asyncio.run(pcp_request("8.8.8.8", 6881, 6881, 60))


class PcpGatewayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.loop = asyncio.get_running_loop()
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.setblocking(False)
        self.addCleanup(self.sock.close)
        self.port = self.sock.getsockname()[1]

    async def _serve(self, count):
        requests = []
        for _ in range(count):
            data, addr = await self.loop.sock_recvfrom(self.sock, 1024)
            requests.append(data)
            lifetime = struct.unpack("!I", data[4:8])[0]
            external = 40000 if lifetime else 0
            await self.loop.sock_sendto(self.sock, pcp_reply(data, external=external,
                                                            lifetime=lifetime), addr)
        return requests

    async def test_map_request_returns_granted_port(self):
        task = asyncio.create_task(self._serve(1))
        external, lifetime = await pcp_request(
            "127.0.0.1", 6881, 6881, 3600, port=self.port)
        self.assertEqual((external, lifetime), (40000, 3600))
        await task

    async def test_port_mapper_uses_pcp_and_deletes_on_close(self):
        mapper = PortMapper(6881, gateway="127.0.0.1", natpmp_port=self.port,
                            use_natpmp=False, use_upnp=False, timeout=2.0, lease=60)
        task = asyncio.create_task(self._serve(1))
        mapper.start()
        await asyncio.wait_for(mapper._settled.wait(), 5)
        await task
        self.assertEqual(mapper.mapping.method, "pcp")
        self.assertEqual(mapper.mapping.external_port, 40000)

        task = asyncio.create_task(self._serve(1))
        await mapper.close()
        requests = await task
        self.assertEqual(struct.unpack("!I", requests[0][4:8])[0], 0)  # delete lifetime
        self.assertEqual(mapper.errors, [])


if __name__ == "__main__":
    unittest.main()
