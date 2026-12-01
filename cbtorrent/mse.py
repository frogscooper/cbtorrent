"""Bounded BitTorrent Message Stream Encryption / Protocol Encryption (MSE/PE).

Implements the standard 768-bit Diffie-Hellman key exchange and RC4 stream
obfuscation (with 1024-byte initial keystream discard) using only the Python
standard library. Both initiator (outbound) and responder (inbound) handshakes
enforce strict padding limits and deadlines so hostile peers cannot hang or
exhaust memory.
"""
import asyncio
from hashlib import sha1
import os
import struct

from . import native

# Standard 768-bit Oakley/MSE prime P and generator G=2.
DH_P = int(
    "FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD1"
    "29024E088A67CC74020BBEA63B139B22514A08798E3404DD"
    "EF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245"
    "E485B576625E7EC6F44C42E9A63A36210000000000090563",
    16,
)
DH_G = 2
DH_KEY_LEN = 96  # 768 bits

VC = b"\x00" * 8
CRYPTO_PLAINTEXT = 0x01
CRYPTO_RC4 = 0x02

MAX_PAD_LEN = 512
MAX_IA_LEN = 4096
RC4_DISCARD = 1024


class MseError(ValueError):
    """Raised when an MSE/PE handshake fails validation or policy checks."""


class RC4:
    """RC4 stream cipher with MSE 1024-byte initial discard.

    With the native core active, RC4(key) returns a native.NativeRC4 (same
    bytes, same `crypt`/`clone` API); this pure-Python class is the fallback
    and the reference the native cipher is tested against.
    """

    __slots__ = ("_s", "_i", "_j")

    def __new__(cls, key: bytes, *, discard: int = RC4_DISCARD):
        if cls is RC4 and native.active():
            return native.NativeRC4(key, discard)
        return object.__new__(cls)

    def __init__(self, key: bytes, *, discard: int = RC4_DISCARD):
        if not key:
            raise ValueError("RC4 key must be non-empty")
        s = list(range(256))
        j = 0
        klen = len(key)
        for i in range(256):
            j = (j + s[i] + key[i % klen]) & 0xFF
            s[i], s[j] = s[j], s[i]
        self._s = s
        self._i = 0
        self._j = 0
        if discard:
            self._keystream(discard)

    def _keystream(self, n: int) -> bytes:
        s = self._s
        i = self._i
        j = self._j
        out = bytearray(n)
        for idx in range(n):
            i = (i + 1) & 0xFF
            si = s[i]
            j = (j + si) & 0xFF
            sj = s[j]
            s[i] = sj
            s[j] = si
            out[idx] = s[(si + sj) & 0xFF]
        self._i = i
        self._j = j
        return bytes(out)

    def crypt(self, data: bytes) -> bytes:
        n = len(data)
        if not n:
            return b""
        ks = self._keystream(n)
        # Single C-speed big-integer XOR avoids per-byte Python XOR overhead.
        x = int.from_bytes(data, "big") ^ int.from_bytes(ks, "big")
        return x.to_bytes(n, "big")

    def clone(self) -> "RC4":
        copy = object.__new__(RC4)
        copy._s = self._s.copy()
        copy._i = self._i
        copy._j = self._j
        return copy


class _BufferedStreamReader:
    """StreamReader wrapper supporting prepended bytes and optional RC4 decryption."""

    def __init__(self, reader, *, cipher: RC4 | None = None, prefix: bytes = b""):
        self._reader = reader
        self._cipher = cipher
        self._buf = bytearray(prefix)

    async def readexactly(self, n: int) -> bytes:
        if n < 0:
            raise ValueError("readexactly size must be non-negative")
        if n == 0:
            return b""
        if len(self._buf) >= n:
            chunk = bytes(self._buf[:n])
            del self._buf[:n]
            return self._cipher.crypt(chunk) if self._cipher is not None else chunk
        need = n - len(self._buf)
        prefix = bytes(self._buf)
        self._buf.clear()
        try:
            tail = await self._reader.readexactly(need)
        except asyncio.IncompleteReadError as err:
            partial = prefix + err.partial
            if self._cipher is not None and partial:
                partial = self._cipher.crypt(partial)
            raise asyncio.IncompleteReadError(partial, n) from err
        raw = prefix + tail
        return self._cipher.crypt(raw) if self._cipher is not None else raw

    async def read(self, n: int = -1) -> bytes:
        if self._buf:
            if n < 0 or n >= len(self._buf):
                raw = bytes(self._buf)
                self._buf.clear()
            else:
                raw = bytes(self._buf[:n])
                del self._buf[:n]
            return self._cipher.crypt(raw) if self._cipher is not None else raw
        raw = await self._reader.read(n)
        return self._cipher.crypt(raw) if self._cipher is not None else raw

    def at_eof(self) -> bool:
        return not self._buf and self._reader.at_eof()


class _EncryptedStreamWriter:
    """StreamWriter wrapper encrypting outgoing writes with RC4."""

    def __init__(self, writer, cipher: RC4):
        self._writer = writer
        self._cipher = cipher

    def write(self, data: bytes) -> None:
        if data:
            self._writer.write(self._cipher.crypt(data))

    async def drain(self) -> None:
        await self._writer.drain()

    def close(self) -> None:
        self._writer.close()

    async def wait_closed(self) -> None:
        await self._writer.wait_closed()

    def is_closing(self) -> bool:
        return self._writer.is_closing()

    def get_extra_info(self, name, default=None):
        return self._writer.get_extra_info(name, default)


def _native_stream(reader, writer) -> bool:
    """True when the stream is one native connection the core can cipher in place."""
    return native.active() and isinstance(reader, native.NativeConnection) and writer is reader


def _native_finish(conn, dec, enc, plain_prefix: bytes, cipher_tail: bytes) -> bool:
    """Hand the post-handshake stream to the native core.

    `plain_prefix` is already-decrypted data, `cipher_tail` the ciphertext the
    handshake read ahead after it; the bytes still buffered in the core follow
    both. With RC4 (dec/enc set) the tail is decrypted here, advancing `dec`,
    the cipher states are copied into the connection (which decrypts what it
    has buffered), and the plaintext read-ahead is put back in front.
    Returns False when the ciphers are not native (pure-Python fallback).
    """
    if dec is None:
        conn.unread(plain_prefix + cipher_tail)
        return True
    if not (isinstance(dec, native.NativeRC4) and isinstance(enc, native.NativeRC4)):
        return False
    plain = plain_prefix + dec.crypt(cipher_tail)
    conn.set_ciphers(dec, enc)
    conn.unread(plain)
    return True


def _dh_keypair() -> tuple[int, bytes]:
    priv = int.from_bytes(os.urandom(20), "big") | (1 << 159)
    pub = pow(DH_G, priv, DH_P).to_bytes(DH_KEY_LEN, "big")
    return priv, pub


def _dh_secret(priv: int, peer_pub_bytes: bytes) -> bytes:
    if len(peer_pub_bytes) != DH_KEY_LEN:
        raise MseError("invalid DH public key length")
    peer_pub = int.from_bytes(peer_pub_bytes, "big")
    if peer_pub <= 1 or peer_pub >= DH_P - 1:
        raise MseError("trivial or out-of-range DH public key")
    return pow(peer_pub, priv, DH_P).to_bytes(DH_KEY_LEN, "big")


def _xor20(a: bytes, b: bytes) -> bytes:
    return (int.from_bytes(a, "big") ^ int.from_bytes(b, "big")).to_bytes(20, "big")


async def _sync_on_marker(reader, buf: bytearray, marker: bytes, max_pad: int) -> int:
    """Scan up to `max_pad` bytes before `marker`, leaving post-marker bytes in `buf`.

    Returns the total number of bytes consumed up to and including `marker`.
    """
    mlen = len(marker)
    max_total = max_pad + mlen
    while True:
        pos = buf.find(marker)
        if pos != -1:
            if pos > max_pad:
                raise MseError("MSE synchronization padding exceeded limit")
            consumed = pos + mlen
            del buf[:consumed]
            return consumed
        if len(buf) >= max_total:
            raise MseError("MSE synchronization marker not found within padding bound")
        chunk = await reader.read(min(256, max_total - len(buf)))
        if not chunk:
            raise asyncio.IncompleteReadError(bytes(buf), mlen)
        buf.extend(chunk)


async def _read_exact_buf(reader, buf: bytearray, n: int) -> bytes:
    if len(buf) >= n:
        out = bytes(buf[:n])
        del buf[:n]
        return out
    need = n - len(buf)
    head = bytes(buf)
    buf.clear()
    tail = await reader.readexactly(need)
    return head + tail


async def handshake_initiator(
    reader,
    writer,
    info_hash: bytes,
    *,
    crypto_provide: int = CRYPTO_PLAINTEXT | CRYPTO_RC4,
    timeout: float = 10.0,
) -> tuple[object, object, int, int, int]:
    """Perform the outbound (initiator) MSE/PE handshake.

    Returns `(wrapped_reader, wrapped_writer, crypto_select, sent_bytes, recv_bytes)`.
    """
    if len(info_hash) != 20:
        raise MseError("info_hash must be 20 bytes")
    if not (crypto_provide & (CRYPTO_PLAINTEXT | CRYPTO_RC4)):
        raise MseError("crypto_provide must allow plaintext and/or RC4")

    sent = 0
    recv = 0
    async with asyncio.timeout(timeout):
        # Step 1: A -> B: Ya + PadA
        priv, pub_a = _dh_keypair()
        pad_a = os.urandom(os.urandom(1)[0] % 64)
        step1 = pub_a + pad_a
        writer.write(step1)
        sent += len(step1)
        await writer.drain()

        # Step 2: B -> A: Yb (+ PadB scanned during step 4)
        pub_b = await reader.readexactly(DH_KEY_LEN)
        recv += len(pub_b)
        secret = _dh_secret(priv, pub_b)

        # Derive stream ciphers
        enc = RC4(sha1(b"keyA" + secret + info_hash).digest())
        dec = RC4(sha1(b"keyB" + secret + info_hash).digest())

        # Step 3: A -> B: HASH('req1'+S) + (HASH('req2'+SKEY)^HASH('req3'+S))
        #         + ENCRYPT(VC + crypto_provide + len(PadC) + PadC + len(IA) + IA)
        req1 = sha1(b"req1" + secret).digest()
        req23 = _xor20(sha1(b"req2" + info_hash).digest(), sha1(b"req3" + secret).digest())
        pad_c = b"\x00" * (os.urandom(1)[0] % 32)
        inner = VC + struct.pack("!IH", crypto_provide, len(pad_c)) + pad_c + struct.pack("!H", 0)
        step3 = req1 + req23 + enc.crypt(inner)
        writer.write(step3)
        sent += len(step3)
        await writer.drain()

        # Step 4: B -> A: PadB + ENCRYPT(VC + crypto_select + len(PadD) + PadD)
        expected_vc = dec.clone().crypt(VC)
        buf = bytearray()
        synced = await _sync_on_marker(reader, buf, expected_vc, MAX_PAD_LEN)
        recv += synced
        # Advance `dec` past VC.
        dec.crypt(VC)

        raw_hdr = await _read_exact_buf(reader, buf, 6)
        recv += 6
        hdr = dec.crypt(raw_hdr)
        crypto_select, pad_d_len = struct.unpack("!IH", hdr)
        if pad_d_len > MAX_PAD_LEN:
            raise MseError("responder PadD exceeds 512-byte limit")
        if crypto_select not in (CRYPTO_PLAINTEXT, CRYPTO_RC4) or not (crypto_select & crypto_provide):
            raise MseError(f"unsupported or disallowed crypto_select: {crypto_select:#x}")
        if pad_d_len:
            raw_pad_d = await _read_exact_buf(reader, buf, pad_d_len)
            recv += pad_d_len
            dec.crypt(raw_pad_d)

        leftover = bytes(buf)
        if _native_stream(reader, writer) and _native_finish(
                reader, dec if crypto_select == CRYPTO_RC4 else None, enc, b"", leftover):
            return reader, writer, crypto_select, sent, recv
        if crypto_select == CRYPTO_RC4:
            return (
                _BufferedStreamReader(reader, cipher=dec, prefix=leftover),
                _EncryptedStreamWriter(writer, enc),
                crypto_select,
                sent,
                recv,
            )
        if leftover:
            return (_BufferedStreamReader(reader, cipher=None, prefix=leftover), writer,
                    crypto_select, sent, recv)
        return reader, writer, crypto_select, sent, recv


async def handshake_responder(
    reader,
    writer,
    info_hash: bytes,
    *,
    initial_bytes: bytes = b"",
    allowed_crypto: int = CRYPTO_PLAINTEXT | CRYPTO_RC4,
    prefer_rc4: bool = True,
    timeout: float = 10.0,
) -> tuple[object, object, int, int, int]:
    """Perform the inbound (responder) MSE/PE handshake.

    `initial_bytes` may hold bytes already peeked from the socket (e.g. when
    auto-detecting plaintext vs MSE on an inbound listener).
    Returns `(wrapped_reader, wrapped_writer, crypto_select, sent_bytes, recv_bytes)`.
    """
    if len(info_hash) != 20:
        raise MseError("info_hash must be 20 bytes")
    if not (allowed_crypto & (CRYPTO_PLAINTEXT | CRYPTO_RC4)):
        raise MseError("allowed_crypto must allow plaintext and/or RC4")

    sent = 0
    recv = 0
    buf = bytearray(initial_bytes)
    async with asyncio.timeout(timeout):
        # Step 1: receive Ya (96 bytes)
        pub_a = await _read_exact_buf(reader, buf, DH_KEY_LEN)
        recv += len(pub_a)
        priv, pub_b = _dh_keypair()
        secret = _dh_secret(priv, pub_a)

        # Step 2: send Yb + PadB
        pad_b = os.urandom(os.urandom(1)[0] % 64)
        step2 = pub_b + pad_b
        writer.write(step2)
        sent += len(step2)
        await writer.drain()

        # Step 3: synchronize on HASH('req1' + S) after <= 512 bytes of PadA
        req1 = sha1(b"req1" + secret).digest()
        synced = await _sync_on_marker(reader, buf, req1, MAX_PAD_LEN)
        recv += synced

        req23 = await _read_exact_buf(reader, buf, 20)
        recv += 20
        expected_req23 = _xor20(sha1(b"req2" + info_hash).digest(), sha1(b"req3" + secret).digest())
        if req23 != expected_req23:
            raise MseError("MSE info_hash mismatch")

        dec = RC4(sha1(b"keyA" + secret + info_hash).digest())
        enc = RC4(sha1(b"keyB" + secret + info_hash).digest())

        raw_hdr = await _read_exact_buf(reader, buf, 14)
        recv += 14
        hdr = dec.crypt(raw_hdr)
        if hdr[:8] != VC:
            raise MseError("MSE verification constant mismatch")
        crypto_provide, pad_c_len = struct.unpack("!IH", hdr[8:14])
        if pad_c_len > MAX_PAD_LEN:
            raise MseError("initiator PadC exceeds 512-byte limit")
        if pad_c_len:
            raw_pad_c = await _read_exact_buf(reader, buf, pad_c_len)
            recv += pad_c_len
            dec.crypt(raw_pad_c)

        raw_ia_len = await _read_exact_buf(reader, buf, 2)
        recv += 2
        ia_len = struct.unpack("!H", dec.crypt(raw_ia_len))[0]
        if ia_len > MAX_IA_LEN:
            raise MseError("initiator initial payload exceeds bound")
        ia_plain = b""
        if ia_len:
            raw_ia = await _read_exact_buf(reader, buf, ia_len)
            recv += ia_len
            ia_plain = dec.crypt(raw_ia)

        common = crypto_provide & allowed_crypto
        if not common:
            raise MseError("no mutually supported MSE cipher")
        if prefer_rc4 and (common & CRYPTO_RC4):
            crypto_select = CRYPTO_RC4
        elif common & CRYPTO_PLAINTEXT:
            crypto_select = CRYPTO_PLAINTEXT
        else:
            crypto_select = CRYPTO_RC4

        # Step 4: send ENCRYPT(VC + crypto_select + len(PadD) + PadD)
        pad_d = b"\x00" * (os.urandom(1)[0] % 32)
        step4 = enc.crypt(VC + struct.pack("!IH", crypto_select, len(pad_d)) + pad_d)
        writer.write(step4)
        sent += len(step4)
        await writer.drain()

        leftover = bytes(buf)
        if crypto_select == CRYPTO_RC4:
            if _native_stream(reader, writer) and _native_finish(reader, dec, enc, ia_plain, leftover):
                return reader, writer, crypto_select, sent, recv
            # ia_plain is already decrypted! Prepend plaintext IA before RC4-decrypted stream.
            wrapped_reader = _SplitStreamReader(ia_plain, _BufferedStreamReader(reader, cipher=dec, prefix=leftover))
            return wrapped_reader, _EncryptedStreamWriter(writer, enc), crypto_select, sent, recv

        combined = ia_plain + leftover
        if _native_stream(reader, writer):
            reader.unread(combined)
            return reader, writer, crypto_select, sent, recv
        if combined:
            return (_BufferedStreamReader(reader, cipher=None, prefix=combined), writer,
                    crypto_select, sent, recv)
        return reader, writer, crypto_select, sent, recv


class _SplitStreamReader:
    """Serves already-decrypted initial payload (IA) before reading from the cipher stream."""

    def __init__(self, plain_prefix: bytes, inner):
        self._plain = bytearray(plain_prefix)
        self._inner = inner

    async def readexactly(self, n: int) -> bytes:
        if not self._plain:
            return await self._inner.readexactly(n)
        if len(self._plain) >= n:
            out = bytes(self._plain[:n])
            del self._plain[:n]
            return out
        head = bytes(self._plain)
        self._plain.clear()
        try:
            tail = await self._inner.readexactly(n - len(head))
        except asyncio.IncompleteReadError as err:
            raise asyncio.IncompleteReadError(head + err.partial, n) from err
        return head + tail

    async def read(self, n: int = -1) -> bytes:
        if self._plain:
            if n < 0 or n >= len(self._plain):
                out = bytes(self._plain)
                self._plain.clear()
                return out
            out = bytes(self._plain[:n])
            del self._plain[:n]
            return out
        return await self._inner.read(n)

    def at_eof(self) -> bool:
        return not self._plain and self._inner.at_eof()


PROTOCOL_PREFIX = b"\x13BitTorrent protocol"


async def accept_stream(
    reader,
    writer,
    info_hash: bytes,
    *,
    encryption: str = "auto",
    timeout: float = 10.0,
) -> tuple[object, object, bool, int, int]:
    """Accept an inbound BitTorrent stream with optional MSE/PE auto-detection.

    `encryption`:
      - "off": plaintext only (no peek, zero overhead).
      - "auto": detect plaintext (`\\x13BitTorrent protocol`) vs MSE responder.
      - "require": require MSE with RC4 encryption (reject plaintext peers).

    Returns `(wrapped_reader, wrapped_writer, encrypted, sent_bytes, recv_bytes)`.
    """
    if encryption == "off":
        return reader, writer, False, 0, 0
    if encryption not in ("auto", "require"):
        raise ValueError(f"unknown encryption mode: {encryption!r}")
    async with asyncio.timeout(timeout):
        head = await reader.readexactly(len(PROTOCOL_PREFIX))
    if head == PROTOCOL_PREFIX:
        if encryption == "require":
            raise MseError("plaintext BitTorrent handshake rejected by require encryption policy")
        if _native_stream(reader, writer):
            reader.unread(head)
            return reader, writer, False, 0, 0
        return _BufferedStreamReader(reader, cipher=None, prefix=head), writer, False, 0, 0
    allowed = CRYPTO_RC4 if encryption == "require" else (CRYPTO_PLAINTEXT | CRYPTO_RC4)
    r, w, sel, sent, recv = await handshake_responder(
        reader, writer, info_hash, initial_bytes=head, allowed_crypto=allowed, timeout=timeout,
    )
    return r, w, sel == CRYPTO_RC4, sent, recv
