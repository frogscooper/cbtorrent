"""Optional Zig data plane (libcbcore) bound through ctypes.

The native core moves bytes: socket reads and writes, BEP 3 framing, the
outstanding-request table, block assembly into piece buffers, SHA-1, and
positional disk I/O. Python keeps every scheduling and policy decision, so the
FlowNet policy sees the same calls and arguments on either path.

Environment:
    CBTORRENT_NATIVE      auto (default) | off | require
    CBTORRENT_NATIVE_LIB  explicit path to libcbcore

Build with ``python -m cbtorrent.native build`` (needs Zig 0.15), which runs
``zig build -Doptimize=ReleaseFast`` and copies the library into
``cbtorrent/_native/``. Without the library everything runs in pure Python.
"""
import asyncio
import contextlib
import ctypes
import errno as errno_mod
import math
import os
import select
import shutil
import socket
import struct
import subprocess
import sys
import threading
import weakref
from pathlib import Path

ABI_VERSION = 17
BLOCK = 16 * 1024
READ_LOW_WATER = 1024 * 1024
WRITE_HIGH_WATER = 1024 * 1024
WRITE_LOW_WATER = 256 * 1024
MAX_EVENTS = 256
DEFAULT_FRAME_LIMIT = 1 << 20
MAX_OPEN_FILES = 64

EV_ACCEPTED, EV_NO_ENTRY, EV_COMPLETE, EV_RACED = 1, 2, 4, 8
EV_SUMMARIZED = 16
DRAIN_NEED_DATA, DRAIN_NON_PIECE, DRAIN_COMPLETE, DRAIN_BUDGET = 0, 1, 2, 3
NO_MISMATCH = 0xFFFF_FFFF
SERVE_NEED_DATA, SERVE_STOP, SERVE_FULL, SERVE_BUDGET, SERVE_UNKNOWN_PIECE = 0, 1, 2, 3, 4
SERVE_ALL = 0xFFFF_FFFF
SERVE_BUDGET_FRAMES = 256

UTP_EV_ACCEPT = 1 << 0
UTP_EV_CONNECTED = 1 << 1
UTP_EV_READABLE = 1 << 2
UTP_EV_WRITABLE = 1 << 3
UTP_EV_EOF = 1 << 4
UTP_EV_ERROR = 1 << 5
UTP_EV_CLOSED = 1 << 6

UTP_ERR_NONE, UTP_ERR_RESET, UTP_ERR_TIMEOUT, UTP_ERR_CLOSED = 0, 1, 2, 3
UTP_STATE_SYN_SENT, UTP_STATE_CONNECTED, UTP_STATE_CLOSING, UTP_STATE_CLOSED = 0, 1, 2, 3

_PACKAGE_DIR = Path(__file__).resolve().parent
_LIB_NAMES = ("cbcore.dll",) if os.name == "nt" else ("libcbcore.so", "libcbcore.dylib")

_c = ctypes
_u32, _u64, _i32, _i64, _f64 = _c.c_uint32, _c.c_uint64, _c.c_int32, _c.c_int64, _c.c_double
_vp, _sz = _c.c_void_p, _c.c_size_t


class PieceState(_c.Structure):
    """Mirror of conn.zig PieceState; one per piece buffer, owned by Python."""
    _fields_ = [
        ("data", _vp), ("recv_bits", _vp), ("inflight_bits", _vp),
        ("received_bytes", _u64), ("last_progress", _f64), ("size", _u32), ("nblocks", _u32),
        ("recv_count", _u32), ("inflight_count", _u32), ("raced", _u32),
        ("hashed_blocks", _u32), ("sha_done", _u32),
        ("sha_state", _u32 * 5), ("digest", _c.c_uint8 * 20), ("_pad", _u32),
    ]


class Event(_c.Structure):
    _fields_ = [("index", _u32), ("offset", _u32), ("length", _u32), ("flags", _u32), ("sent", _f64)]


class ServeResult(_c.Structure):
    """Mirror of conn.zig ServeResult."""
    _fields_ = [("consumed", _u64), ("blocks", _u64), ("payload", _u64), ("queued", _i64),
                ("index", _u32), ("_pad", _u32)]


class ReactorEvent(_c.Structure):
    """Mirror of reactor.zig Event: a ready connection and its pump result."""
    _fields_ = [("id", _u64), ("result", _i64)]


class LinkStats(_c.Structure):
    """Mirror of conn.zig LinkStats: one per-drain aggregate of real link data.

    All fields are 8 bytes wide (u64/f64), then six u32 counters, so the
    layout has no hidden padding; cb_link_stats_size() checks the total.
    """
    _fields_ = [
        ("blocks", _u64), ("bytes", _u64), ("rtt_min", _f64), ("rtt_last", _f64),
        ("raced_bytes", _u64), ("no_entry_bytes", _u64),
        ("requests", _u64), ("payload", _u64),
        ("min_rtt", _f64), ("ewma_rtt", _f64), ("drain_rate", _f64), ("short_rate", _f64),
        ("jitter", _f64), ("oldest_ms", _f64), ("blocks_seen", _u64),
        ("pending", _u32), ("snubbed", _u32), ("choke_events", _u32),
        ("unchoke_events", _u32), ("max_pending", _u32), ("arrivals", _u32),
    ]


class StepResult(_c.Structure):
    """Mirror of conn.zig StepResult: fused drain -> refill -> flush outcome."""
    _fields_ = [
        ("stats", LinkStats),
        ("consumed_bytes", _u64), ("sent_bytes", _u64),
        ("queued_bytes", _i64), ("need_bytes", _u64),
        ("drain_status", _i32), ("refill_status", _i32),
        ("n_events", _u32), ("_pad", _u32),
    ]


class WriteCompletion(_c.Structure):
    """Mirror of store.zig WriteCompletion: one async verify-and-write result."""
    _fields_ = [("tag", _u64), ("index", _u32), ("rc", _i32)]


class UtpEvent(_c.Structure):
    """Mirror of utp.zig UtpEvent: coalesced stream readiness/lifecycle event."""
    _fields_ = [
        ("stream_id", _u64), ("flags", _u32), ("err", _i32),
        ("remote_port", _c.c_uint16), ("is_v6", _c.c_uint8), ("_pad", _c.c_uint8),
        ("remote_ip", _c.c_uint8 * 16),
    ]


class UtpStreamInfo(_c.Structure):
    """Mirror of utp.zig UtpStreamInfo: buffer depths, cwnd, and stats."""
    _fields_ = [
        ("recv_buffered", _u64), ("send_buffered", _u64), ("inflight_bytes", _u64),
        ("advertised_wnd", _u32), ("state", _u32),
        ("cwnd", _f64), ("srtt", _f64),
        ("fast_retransmits", _u32), ("timeout_retransmits", _u32),
        ("timeouts", _u32), ("sacked_packets", _u32),
        ("seq_nr", _c.c_uint16), ("recv_id", _c.c_uint16), ("send_id", _c.c_uint16),
        ("err", _c.c_int16), ("reorder_count", _u32), ("_pad", _u32),
    ]


_EVENT = struct.Struct("=IIIId")

_SIGNATURES = {
    "cb_abi_version": (_u32, []),
    "cb_sha1_accelerated": (_i32, []),
    "cb_sha1_force_portable": (None, [_i32]),
    "cb_sha1": (None, [_vp, _sz, _vp]),
    "cb_v2_piece_root": (_i32, [_vp, _sz, _u64, _i32, _vp]),
    "cb_v2_piece_verify": (_i32, [_vp, _sz, _u64, _i32, _vp]),
    "cb_rc4_new": (_vp, [_vp, _sz, _sz]),
    "cb_rc4_clone": (_vp, [_vp]),
    "cb_rc4_free": (None, [_vp]),
    "cb_rc4_crypt": (None, [_vp, _vp, _vp, _sz]),
    "cb_create_hash": (_i64, [_c.c_char_p, _u32, _c.POINTER(_c.c_char_p), _c.POINTER(_u64),
                              _u64, _u32, _vp]),
    "cb_store_open": (_vp, [_c.c_char_p, _u32, _c.POINTER(_c.c_char_p), _c.POINTER(_u64),
                            _u64, _u32, _c.c_char_p, _i32, _i32, _u32, _i32, _c.POINTER(_i32)]),
    "cb_store_free": (None, [_vp]),
    "cb_store_verify": (_i32, [_vp, _u32, _vp, _sz]),
    "cb_store_verify_write": (_i32, [_vp, _u32, _vp, _sz]),
    "cb_store_read": (_i32, [_vp, _u64, _vp, _sz]),
    "cb_store_rehash": (_i64, [_vp, _u32, _vp, _i32, _c.POINTER(_u32)]),
    "cb_store_close": (_i32, [_vp, _i32]),
    "cb_store_async_start": (_i64, [_vp, _u32]),
    "cb_store_submit_write": (_i32, [_vp, _u32, _vp, _sz, _u64, _vp]),
    "cb_store_poll_writes": (_u32, [_vp, _c.POINTER(WriteCompletion), _u32]),
    "cb_write_completion_size": (_u32, []),
    "cb_file_preallocate": (_i32, [_i64, _u64]),
    "cb_conn_new": (_vp, [_i64, _u32]),
    "cb_conn_free": (None, [_vp]),
    "cb_conn_mark_closed": (None, [_vp]),
    "cb_conn_set_frame_limit": (None, [_vp, _u32]),
    "cb_conn_pump": (_i64, [_vp]),
    "cb_conn_buffered": (_u64, [_vp]),
    "cb_conn_need": (_u64, [_vp]),
    "cb_conn_frame_len": (_i64, [_vp]),
    "cb_conn_rptr": (_vp, [_vp]),
    "cb_conn_consume": (None, [_vp, _u64]),
    "cb_conn_take": (_u64, [_vp, _vp, _sz]),
    "cb_conn_set_ciphers": (_i64, [_vp, _vp, _vp]),
    "cb_conn_unread": (_i32, [_vp, _vp, _sz]),
    "cb_conn_write": (_i64, [_vp, _vp, _sz]),
    "cb_conn_flush": (_i64, [_vp]),
    "cb_conn_queued": (_u64, [_vp]),
    "cb_conn_send_block": (_i64, [_vp, _vp, _u32, _u32, _u32, _u64]),
    "cb_conn_serve_allow": (_i32, [_vp, _vp, _u32]),
    "cb_conn_serve": (_i64, [_vp, _vp, _u32, _u64, _c.POINTER(ServeResult)]),
    "cb_conn_set_serve_auto": (None, [_vp, _i32, _vp, _u64]),
    "cb_conn_drain_serve_auto": (_i64, [_vp, _c.POINTER(ServeResult)]),
    "cb_conn_pending_len": (_u32, [_vp]),
    "cb_conn_pending_get": (_i64, [_vp, _u32, _u32]),
    "cb_conn_pending_put": (_i32, [_vp, _u32, _u32, _u32, _f64]),
    "cb_conn_pending_del": (_i32, [_vp, _u32, _u32]),
    "cb_conn_pending_clear": (None, [_vp]),
    "cb_conn_pending_count_for": (_u32, [_vp, _u32]),
    "cb_conn_pending_keys": (_u32, [_vp, _c.POINTER(_u64), _u32]),
    "cb_conn_cancel": (_i64, [_vp, _u32, _u32]),
    "cb_conn_cancel_piece": (_i64, [_vp, _u32]),
    "cb_conn_cancel_all": (_i64, [_vp]),
    "cb_conn_slot_add": (_i64, [_vp, _u32, _vp, _i32]),
    "cb_conn_slot_remove": (None, [_vp, _u32]),
    "cb_conn_slot_clear_all": (None, [_vp]),
    "cb_conn_slot_pos": (_u32, [_vp, _u32]),
    "cb_conn_slot_set_pos": (None, [_vp, _u32, _u32]),
    "cb_conn_slot_set_allowed": (None, [_vp, _u32, _i32]),
    "cb_conn_refill": (_i64, [_vp, _u32, _i32, _f64, _i32]),
    "cb_conn_drain": (_i64, [_vp, _u32, _vp, _u32, _f64, _c.POINTER(LinkStats), _i32]),
    "cb_conn_step": (_i64, [_vp, _u32, _i32, _f64, _i32, _u32, _vp, _u32, _c.POINTER(StepResult)]),
    "cb_conn_link_start": (None, [_vp]),
    "cb_conn_set_auto_step": (None, [_vp, _i32, _u32, _i32, _i32, _f64]),
    "cb_link_stats_size": (_u32, []),
    "cb_piece_state_size": (_u32, []),
    "cb_step_result_size": (_u32, []),
    "cb_piece_accept": (_i32, [_vp, _u32, _vp, _u32]),
    "cb_flownet_new": (_vp, [_vp, _f64, _f64, _f64, _f64, _f64]),
    "cb_flownet_free": (None, [_vp]),
    "cb_flownet_encode": (None, [_vp, _vp, _vp]),
    "cb_flownet_predict_fast": (_f64, [_vp, _vp, _vp]),
    "cb_flownet_predict_full": (_f64, [_vp, _vp, _vp, _c.POINTER(_f64)]),
    "cb_flownet_predict_window": (_f64, [_vp, _vp]),
    "cb_flownet_predict_hazard": (_f64, [_vp, _vp]),
    "cb_flownet_update_rate": (_f64, [_vp, _vp, _f64, _f64]),
    "cb_flownet_update_window": (_i32, [_vp, _vp, _f64, _f64, _f64]),
    "cb_flownet_update_hazard": (_f64, [_vp, _vp, _i32]),
    "cb_flownet_get_linear_priors": (None, [_vp, _vp, _vp]),
    "cb_flownet_set_linear_priors": (None, [_vp, _vp, _vp]),
    "cb_reactor_new": (_vp, []),
    "cb_reactor_free": (None, [_vp]),
    "cb_reactor_fd": (_i64, [_vp]),
    "cb_reactor_drain_wake": (None, [_vp]),
    "cb_reactor_add": (_i64, [_vp, _vp, _u64]),
    "cb_reactor_del": (None, [_vp, _vp]),
    "cb_reactor_set_want": (None, [_vp, _vp, _u64]),
    "cb_reactor_poll": (_u32, [_vp, _c.POINTER(ReactorEvent), _u32]),
    "cb_utp_create": (_vp, [_i64, _i32, _u32, _i32]),
    "cb_utp_destroy": (None, [_vp]),
    "cb_utp_wake_fd": (_i64, [_vp]),
    "cb_utp_poll_events": (_u32, [_vp, _c.POINTER(UtpEvent), _u32]),
    "cb_utp_connect": (_u64, [_vp, _vp, _c.c_uint8, _c.c_uint16, _c.c_uint16]),
    "cb_utp_write": (_i64, [_vp, _u64, _vp, _sz]),
    "cb_utp_read": (_i64, [_vp, _u64, _vp, _sz]),
    "cb_utp_close_stream": (None, [_vp, _u64, _i32]),
    "cb_utp_drop_stream": (None, [_vp, _u64]),
    "cb_utp_stream_info": (_i32, [_vp, _u64, _c.POINTER(UtpStreamInfo)]),
    "cb_utp_set_config": (None, [_vp, _u32, _i32, _i32]),
    "cb_utp_raw_send": (_i32, [_vp, _vp, _c.c_uint8, _c.c_uint16, _vp, _sz]),
    "cb_utp_event_size": (_u32, []),
    "cb_utp_stream_info_size": (_u32, []),
}


def _candidates():
    explicit = os.environ.get("CBTORRENT_NATIVE_LIB")
    if explicit:
        yield Path(explicit)
        return
    for name in _LIB_NAMES:
        yield _PACKAGE_DIR / "_native" / name
    out_sub = "bin" if os.name == "nt" else "lib"
    for name in _LIB_NAMES:
        yield _PACKAGE_DIR.parent / "zig-out" / out_sub / name


def _load():
    tried = []
    for path in _candidates():
        if not path.is_file():
            tried.append(str(path))
            continue
        lib = ctypes.CDLL(str(path))
        version = lib.cb_abi_version()
        if version != ABI_VERSION:
            raise OSError(f"{path} has ABI {version}, expected {ABI_VERSION}; rebuild it")
        for name, (restype, argtypes) in _SIGNATURES.items():
            try:
                fn = getattr(lib, name)
            except AttributeError as error:
                raise OSError(f"{path} lacks {name}; rebuild it") from error
            fn.restype = restype
            fn.argtypes = argtypes
        if lib.cb_link_stats_size() != _c.sizeof(LinkStats):
            raise OSError(f"{path} has LinkStats size {lib.cb_link_stats_size()}, "
                          f"expected {_c.sizeof(LinkStats)}; rebuild it")
        if lib.cb_piece_state_size() != _c.sizeof(PieceState):
            raise OSError(f"{path} has PieceState size {lib.cb_piece_state_size()}, "
                          f"expected {_c.sizeof(PieceState)}; rebuild it")
        if lib.cb_step_result_size() != _c.sizeof(StepResult):
            raise OSError(f"{path} has StepResult size {lib.cb_step_result_size()}, "
                          f"expected {_c.sizeof(StepResult)}; rebuild it")
        if lib.cb_write_completion_size() != _c.sizeof(WriteCompletion):
            raise OSError(f"{path} has WriteCompletion size {lib.cb_write_completion_size()}, "
                          f"expected {_c.sizeof(WriteCompletion)}; rebuild it")
        if lib.cb_utp_event_size() != _c.sizeof(UtpEvent):
            raise OSError(f"{path} has UtpEvent size {lib.cb_utp_event_size()}, "
                          f"expected {_c.sizeof(UtpEvent)}; rebuild it")
        if lib.cb_utp_stream_info_size() != _c.sizeof(UtpStreamInfo):
            raise OSError(f"{path} has UtpStreamInfo size {lib.cb_utp_stream_info_size()}, "
                          f"expected {_c.sizeof(UtpStreamInfo)}; rebuild it")
        return lib, path
    raise OSError("libcbcore not found (tried " + ", ".join(tried) + ")")


_MODE = os.environ.get("CBTORRENT_NATIVE", "auto").strip().lower()
lib = None
LIB_PATH = None
LOAD_ERROR = None
if _MODE not in ("0", "off", "false", "no"):
    try:
        lib, LIB_PATH = _load()
    except OSError as error:
        LOAD_ERROR = str(error)
        if _MODE in ("1", "on", "require", "required"):
            raise ImportError(f"CBTORRENT_NATIVE={_MODE} but the native core is unavailable: {error}") from error

_enabled = lib is not None
# Dedicated Zig I/O reactor thread: CBTORRENT_REACTOR=off keeps the old
# per-connection asyncio reader (useful for A/B measurements and fallback).
_REACTOR_MODE = os.environ.get("CBTORRENT_REACTOR", "auto").strip().lower() not in (
    "0", "off", "false", "no")
_reactors = weakref.WeakKeyDictionary()  # event loop -> _Reactor


def active() -> bool:
    """True when new connections, stores, and piece buffers use the native core."""
    return _enabled


@contextlib.contextmanager
def disabled():
    """Temporarily use the pure-Python path (tests and A/B measurements)."""
    global _enabled
    previous = _enabled
    _enabled = False
    try:
        yield
    finally:
        _enabled = previous


def status() -> dict:
    return dict(
        active=active(), library=str(LIB_PATH) if LIB_PATH else None, error=LOAD_ERROR,
        sha1_accelerated=bool(lib.cb_sha1_accelerated()) if lib is not None else False,
    )


# ------------------------------------------------------------------ errors

SHORT_ERROR = "payload changed or is shorter than the torrent"
_STORE_ERRORS = {
    -100_000: (OSError, SHORT_ERROR),
    -100_001: (OSError, "storage is closed"),
    -100_002: (OSError, "write exceeded manifest bounds"),
    -100_003: (ValueError, "payload must be a regular file"),
    -100_004: (ValueError, "partial payload file must have no hard links"),
}
_CONN_ERRORS = {
    -200_000: (ValueError, "oversized peer message"),
    -200_001: (ValueError, "truncated piece message"),
    -200_002: (ValueError, "unsolicited or incorrectly sized block"),
    -200_003: (ConnectionResetError, "connection already closed"),
    -200_004: (ValueError, "too many pieces in flight on one connection"),
}


def error_for(code: int, filename=None) -> Exception:
    known = _STORE_ERRORS.get(code) or _CONN_ERRORS.get(code)
    if known is not None:
        kind, text = known
        return kind(text)
    number = -code
    if os.name == "nt":
        if filename is None:
            return ctypes.WinError(number)
        return OSError(0, ctypes.FormatError(number), str(filename), number)
    error = OSError(number, os.strerror(number))  # maps to ConnectionResetError etc.
    if filename is not None:
        error.filename = str(filename)
    return error


def _address(buffer):
    """(argument, keepalive) for a bytes-like object passed by pointer."""
    if type(buffer) is bytes:
        return buffer, None
    if isinstance(buffer, (bytearray, memoryview)) and len(buffer):
        try:
            view = (_c.c_char * len(buffer)).from_buffer(buffer)
            return view, view
        except (TypeError, ValueError, BufferError):
            pass
    data = bytes(buffer)
    return data, None


def sha1(data) -> bytes:
    arg, _keep = _address(data)
    out = _c.create_string_buffer(20)
    lib.cb_sha1(arg, len(data), out)
    return out.raw


def v2_piece_root(data, piece_length: int, *, single_piece_file: bool = False) -> bytes:
    """Compute the 32-byte BEP 52 SHA-256 Merkle root of a piece."""
    arg, _keep = _address(data)
    out = _c.create_string_buffer(32)
    rc = lib.cb_v2_piece_root(arg, len(data), piece_length, int(bool(single_piece_file)), out)
    if rc < 0:
        raise ValueError("invalid v2 piece length or data size")
    return out.raw


def v2_piece_verify(data, piece_length: int, expected: bytes, *, single_piece_file: bool = False) -> bool:
    """True when `data` matches its 32-byte BEP 52 SHA-256 Merkle root."""
    if len(expected) != 32:
        raise ValueError("expected v2 piece root must be 32 bytes")
    arg, _keep = _address(data)
    exp_arg, _exp_keep = _address(expected)
    rc = lib.cb_v2_piece_verify(arg, len(data), piece_length, int(bool(single_piece_file)), exp_arg)
    if rc < 0:
        return False
    return rc == 0


def piece_accept(state_address: int, offset: int, block) -> bool:
    """Copy a block into a native PieceState and advance incremental SHA-1."""
    arg, _keep = _address(block)
    rc = lib.cb_piece_accept(state_address, offset, arg, len(block))
    if rc < 0:
        raise ValueError("block outside piece layout")
    return bool(rc)


# --------------------------------------------------------------------- rc4

_RC4_SCRATCH_MAX = 4 * 1024 * 1024
_rc4_local = threading.local()  # the native call releases the GIL: one scratch per thread


class NativeRC4:
    """RC4 keystream state in Zig; same API and bytes as mse.RC4."""
    __slots__ = ("_h",)

    def __init__(self, key: bytes, discard: int):
        if not key:
            raise ValueError("RC4 key must be non-empty")
        handle = lib.cb_rc4_new(bytes(key), len(key), discard)
        if not handle:
            raise MemoryError("cannot allocate RC4 state")
        self._h = handle

    def crypt(self, data) -> bytes:
        n = len(data)
        if not n:
            return b""
        arg, _keep = _address(data)
        if n > _RC4_SCRATCH_MAX:
            out = _c.create_string_buffer(n)
            lib.cb_rc4_crypt(self._h, arg, out, n)
            return out.raw
        # Encrypt into a reused per-thread buffer, then make one copy out:
        # no zero-fill of a fresh buffer and no second copy through `.raw`.
        scratch = getattr(_rc4_local, "buf", None)
        if scratch is None or len(scratch) < n:
            scratch = _rc4_local.buf = _c.create_string_buffer(max(n, 64 * 1024))
        lib.cb_rc4_crypt(self._h, arg, scratch, n)
        return _c.string_at(scratch, n)

    def clone(self) -> "NativeRC4":
        copy = object.__new__(NativeRC4)
        handle = lib.cb_rc4_clone(self._h)
        if not handle:
            raise MemoryError("cannot allocate RC4 state")
        copy._h = handle
        return copy

    def __del__(self):
        handle = getattr(self, "_h", None)
        if handle and lib is not None:
            self._h = None
            lib.cb_rc4_free(handle)


# ------------------------------------------------------------------ create

def create_hashes(root, rels, lengths, piece_length, threads) -> bytes:
    """Concatenated piece SHA-1s of files `rels` (laid end to end) below `root`.

    Runs on `threads` native workers without the GIL. Paths are opened with
    O_NOFOLLOW from `root`, files must be regular and still `lengths[i]` bytes.
    """
    total = sum(lengths)
    npieces = -(-total // piece_length)
    if not npieces:
        return b""
    encoded = [os.fsencode(rel) for rel in rels]
    rel_array = (_c.c_char_p * len(encoded))(*encoded)
    len_array = (_u64 * len(lengths))(*lengths)
    out = _c.create_string_buffer(npieces * 20)
    rc = lib.cb_create_hash(os.fsencode(str(root)), len(encoded), rel_array, len_array,
                            piece_length, max(1, threads), out)
    if rc < 0:
        raise error_for(rc, root)
    if rc != npieces:
        raise OSError("native create hashed an unexpected piece count")
    return out.raw


_FLOWNET_PACK12 = struct.Struct("=12d").pack_into
_FLOWNET_PACK21 = struct.Struct("=21d").pack_into
_FLOWNET_UNPACK21 = struct.Struct("=21d").unpack_from
_FLOWNET_DOT = math.sumprod if hasattr(math, "sumprod") else lambda a, b: sum(x * y for x, y in zip(a, b))
_FLOWNET_EXP = math.exp


def _fn_clamp(value: float, lo: float, hi: float) -> float:
    return lo if value < lo else (hi if value > hi else value)


class NativeFlowNet:
    """SIMD-accelerated OnlineFlowNet backed by native/src/flownet.zig.

    Mirrors the 21-float linear heads ``w_win`` and ``w_hazard`` in Python so
    ``predict_window_multiplier`` and ``predict_hazard`` avoid ctypes FFI calls
    entirely while remaining bit-exact with Zig.
    """
    __slots__ = (
        "_h", "_x", "_phi", "_x_mv", "_phi_mv", "_lin_w", "_lin_h",
        "_sigma", "_sigma_ref", "_w_win", "_w_hazard",
        "_cb_encode", "_cb_predict_fast", "_cb_predict_full",
        "_cb_update_rate", "_cb_update_win", "_cb_update_hazard",
    )

    def __init__(self, w1_flat, prior_lambda, noise_var, forgetting, lr, weight_decay):
        arr = (_f64 * len(w1_flat))(*w1_flat)
        handle = lib.cb_flownet_new(arr, prior_lambda, noise_var, forgetting, lr, weight_decay)
        if not handle:
            raise MemoryError("cannot allocate native FlowNet")
        self._h = handle
        self._x = (_f64 * 12)()
        self._phi = (_f64 * 21)()
        self._x_mv = memoryview(self._x).cast("B")
        self._phi_mv = memoryview(self._phi).cast("B")
        self._lin_w = (_f64 * 13)()
        self._lin_h = (_f64 * 13)()
        self._sigma = _f64(0.0)
        self._sigma_ref = _c.byref(self._sigma)
        self._w_win = [0.0] * 21
        self._w_hazard = [0.0] * 21
        self._cb_encode = lib.cb_flownet_encode
        self._cb_predict_fast = lib.cb_flownet_predict_fast
        self._cb_predict_full = lib.cb_flownet_predict_full
        self._cb_update_rate = lib.cb_flownet_update_rate
        self._cb_update_win = lib.cb_flownet_update_window
        self._cb_update_hazard = lib.cb_flownet_update_hazard

    def _load_x(self, x):
        _FLOWNET_PACK12(self._x_mv, 0, *x)
        return self._x

    def _load_phi(self, phi):
        _FLOWNET_PACK21(self._phi_mv, 0, *phi)
        return self._phi

    def encode(self, x):
        _FLOWNET_PACK12(self._x_mv, 0, *x)
        self._cb_encode(self._h, self._x, self._phi)
        phi = list(_FLOWNET_UNPACK21(self._phi_mv, 0))
        return phi, phi[13:]

    def predict_rate_fast(self, x):
        _FLOWNET_PACK12(self._x_mv, 0, *x)
        delta = self._cb_predict_fast(self._h, self._x, self._phi)
        return delta, list(_FLOWNET_UNPACK21(self._phi_mv, 0))

    def predict_rate_residual(self, x):
        _FLOWNET_PACK12(self._x_mv, 0, *x)
        delta = self._cb_predict_full(self._h, self._x, self._phi, self._sigma_ref)
        return delta, self._sigma.value, list(_FLOWNET_UNPACK21(self._phi_mv, 0))

    def predict_window_multiplier(self, phi):
        v = 0.45 + _FLOWNET_DOT(self._w_win, phi)
        return _FLOWNET_EXP(0.15 if v < 0.15 else (1.6 if v > 1.6 else v))

    def predict_hazard(self, phi):
        z = -2.2 + _FLOWNET_DOT(self._w_hazard, phi)
        if z < -6.0:
            z = -6.0
        elif z > 6.0:
            z = 6.0
        return 1.0 / (1.0 + _FLOWNET_EXP(-z))

    def update_rate(self, x, residual_target, sample_weight=1.0):
        _FLOWNET_PACK12(self._x_mv, 0, *x)
        return self._cb_update_rate(self._h, self._x, residual_target, sample_weight)

    def update_window(self, phi, queue_inflation, utilization, rate_gain):
        _FLOWNET_PACK21(self._phi_mv, 0, *phi)
        updated = bool(self._cb_update_win(
            self._h, self._phi, queue_inflation, utilization, rate_gain))
        if updated:
            if queue_inflation > 0.45 and rate_gain <= 0.02:
                signal = -min(1.0, queue_inflation - 0.35)
            elif utilization >= 0.70 and queue_inflation < 0.25:
                signal = 0.5
            else:
                signal = 0.25
            w_win = self._w_win
            for i in range(21):
                decay = 1.0 if i == 0 else 0.995
                w_win[i] = _fn_clamp(decay * w_win[i] + 0.04 * signal * phi[i], -1.0, 1.0)
        return updated

    def update_hazard(self, phi, stalled):
        _FLOWNET_PACK21(self._phi_mv, 0, *phi)
        p = self._cb_update_hazard(self._h, self._phi, int(bool(stalled)))
        err = (1.0 if stalled else 0.0) - p
        w_hazard = self._w_hazard
        for i in range(21):
            decay = 1.0 if i == 0 else 0.992
            w_hazard[i] = _fn_clamp(decay * w_hazard[i] + 0.12 * err * phi[i], -2.5, 2.5)
        return p

    def get_linear_priors(self):
        lib.cb_flownet_get_linear_priors(self._h, self._lin_w, self._lin_h)
        return list(self._lin_w), list(self._lin_h)

    def set_linear_priors(self, win_linear=None, hazard_linear=None):
        w_ptr = None
        if win_linear is not None:
            self._lin_w[:] = win_linear
            w_ptr = self._lin_w
            if len(win_linear) == 13:
                for i, v in enumerate(win_linear):
                    if math.isfinite(v):
                        self._w_win[i] = _fn_clamp(float(v), -0.4, 0.4)
        h_ptr = None
        if hazard_linear is not None:
            self._lin_h[:] = hazard_linear
            h_ptr = self._lin_h
            if len(hazard_linear) == 13:
                for i, v in enumerate(hazard_linear):
                    if math.isfinite(v):
                        self._w_hazard[i] = _fn_clamp(float(v), -0.4, 0.4)
        lib.cb_flownet_set_linear_priors(self._h, w_ptr, h_ptr)

    def __del__(self):
        handle = getattr(self, "_h", None)
        if handle and lib is not None:
            self._h = None
            lib.cb_flownet_free(handle)


# ------------------------------------------------------------------- store

class NativeStore:
    """Hash-verified positional I/O over files Python already prepared."""

    def __init__(self, root, rels, lengths, piece_length, hashes, *, writable, check_size,
                 max_open=MAX_OPEN_FILES, v2=False):
        if not rels or len(rels) != len(lengths):
            raise ValueError("store needs one length per file")
        v2 = bool(v2)
        expected_hash_size = 32 if v2 else 20
        joined = b"".join(hashes)
        if len(joined) != len(hashes) * expected_hash_size:
            raise ValueError(f"store hashes must be {expected_hash_size} bytes each")
        encoded = [os.fsencode(rel) for rel in rels]
        rel_array = (_c.c_char_p * len(encoded))(*encoded)
        len_array = (_u64 * len(lengths))(*lengths)
        err = _i32(0)
        handle = lib.cb_store_open(os.fsencode(str(root)), len(encoded), rel_array, len_array,
                                   piece_length, len(hashes), joined, int(writable),
                                   int(check_size), max_open, int(v2), _c.byref(err))
        if not handle:
            raise error_for(err.value, root)
        self._h = handle
        self.v2 = v2
        self.npieces = len(hashes)
        self.piece_length = piece_length
        self.total = sum(lengths)
        self._async_loop = None
        self._async_io = None
        self._async_fd = -1
        self._async_tag = 0
        self._async_inflight = {}
        self._async_buf = (WriteCompletion * 64)()
        self._serve_conns = weakref.WeakSet()

    def _start_async(self, loop):
        if self._async_fd >= 0:
            return
        if not self._h:
            raise OSError("storage is closed")
        threads = min(8, max(2, os.cpu_count() or 2))
        fd = lib.cb_store_async_start(self._h, threads)
        if fd < 0:
            raise error_for(fd)
        self._async_fd = fd
        self._async_loop = loop
        self._async_io = _io_watcher(loop)
        self._async_io.add_reader(fd, self._on_async_ready)

    def _on_async_ready(self):
        handle = self._h
        if not handle:
            return
        buf = self._async_buf
        inflight = self._async_inflight
        while True:
            n = lib.cb_store_poll_writes(handle, buf, 64)
            if not n:
                break
            for i in range(n):
                c = buf[i]
                entry = inflight.pop(c.tag, None)
                if entry is not None:
                    entry[2](c.index, c.rc)

    def submit_write(self, index, data, callback, *, prehashed_digest=None):
        """Queue a GIL-free SHA-1 verify + positional write on the Zig worker pool.

        When `prehashed_digest` (20 bytes from PieceState streaming SHA-1) is given,
        the worker checks the precomputed digest directly instead of re-reading
        the piece from RAM.
        """
        if not self._h:
            raise OSError("storage is closed")
        if self._async_fd < 0:
            self._start_async(asyncio.get_running_loop())
        arg, keep = _address(data)
        d_arg = None
        d_keep = None
        if prehashed_digest is not None and not self.v2:
            if len(prehashed_digest) != 20:
                raise ValueError("prehashed_digest must be 20 bytes")
            d_arg, d_keep = _address(prehashed_digest)
        self._async_tag += 1
        tag = self._async_tag
        self._async_inflight[tag] = (data, keep, callback, d_keep)
        rc = lib.cb_store_submit_write(self._h, index, arg, len(data), tag, d_arg)
        if rc < 0:
            self._async_inflight.pop(tag, None)
            raise error_for(rc)

    def verify(self, index, data) -> bool:
        arg, _keep = _address(data)
        return lib.cb_store_verify(self._h, index, arg, len(data)) == 0

    def verify_write(self, index, data) -> bool:
        """True when written; False on a hash/size mismatch (nothing written)."""
        arg, _keep = _address(data)
        rc = lib.cb_store_verify_write(self._h, index, arg, len(data))
        if rc < 0:
            raise error_for(rc)
        return rc == 0

    def read(self, start, length) -> bytes:
        out = _c.create_string_buffer(length)
        rc = lib.cb_store_read(self._h, start, out, length)
        if rc < 0:
            raise error_for(rc)
        return out.raw

    def rehash(self, *, threads=None, stop_on_mismatch=False):
        """(verified indices, lowest mismatching index or None)."""
        if threads is None:
            # Each worker holds one piece in memory; keep the total near 256 MiB.
            threads = max(1, min(8, os.cpu_count() or 1, (256 << 20) // max(1, self.piece_length)))
        out = (_c.c_uint8 * max(1, self.npieces))()
        first_bad = _u32(NO_MISMATCH)
        count = lib.cb_store_rehash(self._h, threads, out, int(stop_on_mismatch), _c.byref(first_bad))
        if count < 0:
            raise error_for(count)
        verified = {i for i, ok in enumerate(bytes(out)[:self.npieces]) if ok}
        bad = None if first_bad.value == NO_MISMATCH else first_bad.value
        return verified, bad

    @property
    def handle(self):
        return self._h

    def close(self, *, sync=False):
        for conn in list(self._serve_conns):
            try:
                conn.set_serve_auto(False)
            except Exception:
                pass
        self._serve_conns.clear()
        if self._async_fd >= 0 and self._async_io is not None:
            try:
                self._async_io.remove_reader(self._async_fd)
            except Exception:
                pass
            self._async_fd = -1
            self._async_io = None
            self._async_loop = None
        handle, self._h = self._h, None
        if handle:
            rc = lib.cb_store_close(handle, int(sync))
            lib.cb_store_free(handle)
            self._async_inflight.clear()
            if rc < 0:
                raise error_for(rc)

    def __del__(self):
        handle = getattr(self, "_h", None)
        if handle and lib is not None:
            self._h = None
            lib.cb_store_free(handle)


# ----------------------------------------------------------------- reactor

class _Reactor:
    """Python side of one Zig reactor thread, owned by an asyncio loop.

    The reactor pumps sockets on its own thread. This object registers the
    single self-pipe fd with the loop and wakes each connection's reader
    future when its buffered bytes (or EOF/error) are ready.
    """

    def __init__(self, loop):
        handle = lib.cb_reactor_new()
        if not handle:
            raise OSError("cannot start native I/O reactor")
        self._h = handle
        self._loop = loop
        self._fd = lib.cb_reactor_fd(handle)
        self._conns = {}
        self._events = (ReactorEvent * MAX_EVENTS)()
        self._in_callback = False
        self._close_pending = False
        self._closed = False
        self._io = _io_watcher(loop)
        self._io.add_reader(self._fd, self._on_readable)

    def add(self, conn):
        rid = lib.cb_reactor_add(self._h, conn._h, conn._read_want)
        if rid < 0:
            raise OSError("cannot register connection with native I/O reactor")
        conn._reactor_id = rid
        self._conns[rid] = conn

    def remove(self, conn):
        rid = conn._reactor_id
        conn._reactor_id = None
        if rid is None or self._conns.pop(rid, None) is None:
            return
        lib.cb_reactor_del(self._h, conn._h)
        if not self._conns:
            self.close()

    def set_want(self, conn, want):
        if not self._closed:
            lib.cb_reactor_set_want(self._h, conn._h, want)

    def _on_readable(self):
        if self._closed:
            return
        lib.cb_reactor_drain_wake(self._h)
        self._in_callback = True
        try:
            while self._h is not None:
                n = lib.cb_reactor_poll(self._h, self._events, MAX_EVENTS)
                if not n:
                    break
                for i in range(n):
                    event = self._events[i]
                    conn = self._conns.get(event.id)
                    if conn is not None:
                        conn._on_reactor_event(event.result)
                if self._closed:
                    break
        finally:
            self._in_callback = False
            if self._close_pending:
                self._close_now()

    def close(self):
        if self._closed:
            return
        if self._in_callback:
            self._close_pending = True
            return
        self._close_now()

    def _close_now(self):
        if self._closed:
            return
        self._closed = True
        self._close_pending = False
        try:
            self._io.remove_reader(self._fd)
        except (ValueError, OSError, RuntimeError):
            pass
        handle, self._h = self._h, None
        if handle:
            lib.cb_reactor_free(handle)
        _reactors.pop(self._loop, None)


def _reactor_for(loop):
    reactor = _reactors.get(loop)
    if reactor is None or reactor._closed:
        reactor = _Reactor(loop)
        _reactors[loop] = reactor
    return reactor


# -------------------------------------------------------------- connection

_POLLERS: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, _SocketPoller]" = weakref.WeakKeyDictionary()


class _SocketPoller:
    """Readiness bridge for event loops without add_reader/add_writer (Windows ProactorEventLoop).

    Watches registered socket handles on one background thread with select()
    and schedules callbacks onto the owning loop via call_soon_threadsafe().
    Each ready handle is disarmed while its callback is pending so select()
    never busy-spins, and the thread exits once no handles remain.
    """

    def __init__(self, loop):
        self._loop = loop
        self._lock = threading.Lock()
        self._readers = {}
        self._writers = {}
        self._pending_r = set()
        self._pending_w = set()
        self._gen = 0
        self._wake_r = None
        self._wake_w = None
        self._thread = None

    def _ensure_started_locked(self):
        if self._thread is not None and self._thread.is_alive():
            return
        r_sock, w_sock = socket.socketpair()
        r_sock.setblocking(False)
        w_sock.setblocking(False)
        self._wake_r, self._wake_w = r_sock, w_sock
        thread = threading.Thread(target=self._run, name="cbcore-poller", daemon=True)
        self._thread = thread
        thread.start()

    def _teardown_locked(self):
        for sock in (self._wake_r, self._wake_w):
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass
        self._wake_r = None
        self._wake_w = None
        self._thread = None

    def _poke_locked(self):
        sock = self._wake_w
        if sock is not None:
            try:
                sock.send(b"\x00")
            except OSError:
                pass

    def add_reader(self, fd, callback):
        with self._lock:
            self._gen += 1
            self._readers[fd] = (callback, self._gen)
            self._pending_r.discard(fd)
            self._ensure_started_locked()
            self._poke_locked()

    def remove_reader(self, fd):
        with self._lock:
            removed = self._readers.pop(fd, None) is not None
            self._pending_r.discard(fd)
            if removed:
                self._poke_locked()
            return removed

    def add_writer(self, fd, callback):
        with self._lock:
            self._gen += 1
            self._writers[fd] = (callback, self._gen)
            self._pending_w.discard(fd)
            self._ensure_started_locked()
            self._poke_locked()

    def remove_writer(self, fd):
        with self._lock:
            removed = self._writers.pop(fd, None) is not None
            self._pending_w.discard(fd)
            if removed:
                self._poke_locked()
            return removed

    def _dispatch_read(self, fd, callback, gen):
        with self._lock:
            entry = self._readers.get(fd)
            if entry is None or entry[1] != gen:
                self._pending_r.discard(fd)
                return
        try:
            callback()
        finally:
            with self._lock:
                self._pending_r.discard(fd)
                if fd in self._readers:
                    self._poke_locked()

    def _dispatch_write(self, fd, callback, gen):
        with self._lock:
            entry = self._writers.get(fd)
            if entry is None or entry[1] != gen:
                self._pending_w.discard(fd)
                return
        try:
            callback()
        finally:
            with self._lock:
                self._pending_w.discard(fd)
                if fd in self._writers:
                    self._poke_locked()

    def _probe_bad_fds(self):
        with self._lock:
            r_items = list(self._readers.items())
            w_items = list(self._writers.items())
        for fd, (cb, gen) in r_items:
            try:
                select.select([fd], [], [], 0)
            except OSError:
                with self._lock:
                    if self._readers.get(fd) == (cb, gen):
                        self._pending_r.add(fd)
                        self._readers.pop(fd, None)
                try:
                    self._loop.call_soon_threadsafe(cb)
                except RuntimeError:
                    return
        for fd, (cb, gen) in w_items:
            try:
                select.select([], [fd], [], 0)
            except OSError:
                with self._lock:
                    if self._writers.get(fd) == (cb, gen):
                        self._pending_w.add(fd)
                        self._writers.pop(fd, None)
                try:
                    self._loop.call_soon_threadsafe(cb)
                except RuntimeError:
                    return

    def _run(self):
        idle_rounds = 0
        while True:
            with self._lock:
                if self._loop.is_closed() or self._wake_r is None:
                    self._teardown_locked()
                    return
                wake_r = self._wake_r
                wake_fd = wake_r.fileno()
                rlist = [wake_fd] + [fd for fd in self._readers if fd not in self._pending_r]
                wlist = [fd for fd in self._writers if fd not in self._pending_w]
                xlist = wlist
                idle = not self._readers and not self._writers
            try:
                readable, writable, exceptional = select.select(rlist, wlist, xlist, 0.1 if idle else 0.5)
            except OSError:
                self._probe_bad_fds()
                continue
            if wake_fd in readable:
                try:
                    while wake_r.recv(4096):
                        pass
                except OSError:
                    pass
            if not readable and not writable and not exceptional:
                with self._lock:
                    if self._loop.is_closed() or (not self._readers and not self._writers and idle_rounds >= 1):
                        self._teardown_locked()
                        return
                    if not self._readers and not self._writers:
                        idle_rounds += 1
                continue
            idle_rounds = 0
            to_fire_r = []
            to_fire_w = []
            with self._lock:
                if self._loop.is_closed():
                    self._teardown_locked()
                    return
                for fd in readable:
                    if fd == wake_fd:
                        continue
                    entry = self._readers.get(fd)
                    if entry is not None and fd not in self._pending_r:
                        self._pending_r.add(fd)
                        to_fire_r.append((fd, entry[0], entry[1]))
                for fd in set(writable) | set(exceptional):
                    entry = self._writers.get(fd)
                    if entry is not None and fd not in self._pending_w:
                        self._pending_w.add(fd)
                        to_fire_w.append((fd, entry[0], entry[1]))
            for fd, cb, gen in to_fire_r:
                try:
                    self._loop.call_soon_threadsafe(self._dispatch_read, fd, cb, gen)
                except RuntimeError:
                    with self._lock:
                        self._teardown_locked()
                    return
            for fd, cb, gen in to_fire_w:
                try:
                    self._loop.call_soon_threadsafe(self._dispatch_write, fd, cb, gen)
                except RuntimeError:
                    with self._lock:
                        self._teardown_locked()
                    return


def _io_watcher(loop):
    if isinstance(loop, asyncio.SelectorEventLoop) or (os.name == "posix" and hasattr(loop, "add_reader")):
        return loop
    poller = _POLLERS.get(loop)
    if poller is None:
        poller = _SocketPoller(loop)
        _POLLERS[loop] = poller
    return poller


class NativeConnection:
    """A TCP connection whose bytes live in the Zig core.

    Implements the StreamReader/StreamWriter subset that Peer, MSE, and the
    seed server use, plus the native piece pipeline used by Peer.
    """

    def __init__(self, loop, sock):
        handle = lib.cb_conn_new(sock.fileno(), DEFAULT_FRAME_LIMIT)
        if not handle:
            raise MemoryError("cannot allocate native connection")
        self._h = handle
        self._loop = loop
        self._io = _io_watcher(loop)
        self._sock = sock
        self._fd = sock.fileno()
        self._eof = False
        self._exc = None
        self._closing = False
        self._finalized = False
        self._reading = False
        self._writing = False
        self._reactor = None
        self._reactor_id = None
        self._reactor_ok = _REACTOR_MODE and lib is not None
        self._take_buf = None
        self.write_paused = False
        self._read_waiter = None
        self._read_want = 1  # wake the reader only once this much is buffered
        self._drain_waiter = None
        self._closed_future = loop.create_future()
        self._close_timer = None
        try:
            peername = sock.getpeername()
        except OSError:
            peername = None
        try:
            sockname = sock.getsockname()
        except OSError:
            sockname = None
        self._extra = {"peername": peername, "sockname": sockname, "socket": sock}
        self._events = (Event * MAX_EVENTS)()
        self._event_view = memoryview(self._events).cast("B")
        self._keys = (_u64 * 4096)()
        # Called after each read that added bytes, before waking the reader
        # (Peer answers REQUESTs here); returns True when it consumed frames.
        # An exception disables it.
        self.on_data = None
        self.served_epoch = 0
        self._auto_stepping = False  # bumped whenever on_data consumed frames
        self._serve_auto_store = None
        self.encrypted = False  # set once set_ciphers() installs a tx cipher
        self._serve = ServeResult()
        self._serve_ref = _c.byref(self._serve)
        self._cb_write = lib.cb_conn_write
        self._cb_flush = lib.cb_conn_flush
        self._cb_step = lib.cb_conn_step
        self._stats = LinkStats()
        self._stats_ref = _c.byref(self._stats)
        self._step = StepResult()
        self._step_ref = _c.byref(self._step)
        self._start_reading()

    # -- event-loop plumbing ------------------------------------------------

    def _start_reading(self):
        if not self._reading and not self._closing and not self._eof:
            if self._reactor_ok:
                reactor = None
                try:
                    reactor = _reactor_for(self._loop)
                    reactor.add(self)
                except OSError:
                    self._reactor_ok = False
                    if reactor is not None and not reactor._conns:
                        reactor.close()
                else:
                    self._reactor = reactor
                    self._reading = True
                    return
            self._io.add_reader(self._fd, self._on_readable)
            self._reading = True

    def _stop_reading(self):
        if self._reading:
            reactor, self._reactor = self._reactor, None
            self._reading = False
            if reactor is not None:
                reactor.remove(self)
            else:
                self._io.remove_reader(self._fd)

    def _wake_reader(self):
        waiter = self._read_waiter
        if waiter is not None and not waiter.done():
            waiter.set_result(None)

    def _wake_drain(self):
        waiter = self._drain_waiter
        if waiter is not None and not waiter.done():
            waiter.set_result(None)

    def _on_readable(self):
        result = lib.cb_conn_pump(self._h)
        if result < 0:
            self._abort(error_for(result))
            return
        if result >> 2 and self.on_data is not None:
            try:
                if self.on_data():
                    self.served_epoch += 1
                    if self._read_waiter is not None:
                        # The head frame changed: wait for the new one instead.
                        self._read_want = lib.cb_conn_need(self._h)
            except Exception:
                # Stop the shortcut; the woken reader hits the same error in
                # its own task (receive()), where it is reported normally.
                self.on_data = None
        if self._serve_auto_store is not None and not self._finalized:
            queued = lib.cb_conn_queued(self._h)
            if queued > 0:
                self._after_queue(queued)
        if result & 1:
            self._eof = True
            self._stop_reading()
        elif result & 2:
            self._stop_reading()  # back-pressure until the parser catches up
        if result & 1 or (result >> 2 and self._read_waiter is not None
                          and lib.cb_conn_buffered(self._h) >= self._read_want):
            self._wake_reader()
        elif result & 2:
            self._wake_reader()  # paused while full: let the consumer drain

    def _on_reactor_event(self, result):
        """The Zig reactor already pumped; act on its accumulated result."""
        if result < 0:
            self._abort(error_for(result))
            return
        if result >> 2 and self.on_data is not None:
            try:
                if self.on_data():
                    self.served_epoch += 1
                    if self._read_waiter is not None:
                        # The head frame changed: wait for the new one instead.
                        self._read_want = lib.cb_conn_need(self._h)
                        if self._reactor is not None:
                            self._reactor.set_want(self, self._read_want)
            except Exception:
                # Stop the shortcut; the woken reader hits the same error in
                # its own task (receive()), where it is reported normally.
                self.on_data = None
        if self._serve_auto_store is not None and not self._finalized:
            queued = lib.cb_conn_queued(self._h)
            if queued > 0:
                self._after_queue(queued)
        if result & 1:
            self._eof = True
            self._stop_reading()
        elif result & 2:
            self._stop_reading()  # back-pressure until the parser catches up
        if (result & 1 or result & 2
                or (self._read_waiter is not None
                    and (self._auto_stepping
                         or lib.cb_conn_buffered(self._h) >= self._read_want))):
            self._wake_reader()

    def _maybe_resume_reading(self):
        if (not self._reading and not self._eof and not self._closing
                and lib.cb_conn_buffered(self._h) <= READ_LOW_WATER):
            self._start_reading()

    def _on_writable(self):
        self._after_queue(self._cb_flush(self._h))

    def _after_queue(self, queued):
        """React to the queued-byte count (or error) returned by a write op."""
        if queued < 0:
            if queued != -200_003:
                self._abort(error_for(queued))
            return
        if queued > 0:
            if not self._writing and not self._finalized:
                self._io.add_writer(self._fd, self._on_writable)
                self._writing = True
            if queued > WRITE_HIGH_WATER:
                self.write_paused = True
        else:
            if self._writing:
                self._io.remove_writer(self._fd)
                self._writing = False
            if self._closing:
                self._finalize()
        if self.write_paused and queued <= WRITE_LOW_WATER:
            self.write_paused = False
            self._wake_drain()

    def _abort(self, exc):
        if self._exc is None:
            self._exc = exc
        self._eof = True
        self._closing = True
        self._finalize()

    def _finalize(self):
        if self._finalized:
            return
        self._finalized = True
        self.on_data = None
        self._stop_reading()
        if self._writing:
            self._io.remove_writer(self._fd)
            self._writing = False
        if self._close_timer is not None:
            self._close_timer.cancel()
            self._close_timer = None
        lib.cb_conn_mark_closed(self._h)
        try:
            self._sock.close()
        except OSError:
            pass
        self._eof = True
        self.write_paused = False
        self._wake_reader()
        self._wake_drain()
        if not self._closed_future.done():
            self._closed_future.set_result(None)

    async def _wait_data(self, want=1):
        """Wait until `want` bytes are buffered (or EOF/error)."""
        if self._eof or self._exc is not None:
            return
        self._start_reading()
        waiter = self._loop.create_future()
        self._read_waiter = waiter
        self._read_want = max(1, want)
        if self._reactor is not None:
            self._reactor.set_want(self, self._read_want)
        try:
            await waiter
        finally:
            if self._read_waiter is waiter:
                self._read_waiter = None
                self._read_want = 1

    # -- StreamReader subset ------------------------------------------------

    @property
    def buffered(self) -> int:
        return lib.cb_conn_buffered(self._h)

    def need(self) -> int:
        """Bytes required before the next frame can be parsed."""
        return lib.cb_conn_need(self._h)

    def _take(self, n: int) -> bytes:
        buf = self._take_buf
        if buf is None or len(buf) < n:
            buf = self._take_buf = _c.create_string_buffer(max(n, 64 * 1024))
        got = lib.cb_conn_take(self._h, buf, n)
        return _c.string_at(buf, got)

    def take(self, n: int) -> bytes:
        if n <= 0:
            return b""
        data = self._take(n)
        if not self._reading:
            self._maybe_resume_reading()
        return data

    def frame_len(self) -> int:
        """Payload length of the next complete frame, or -1 when incomplete."""
        size = lib.cb_conn_frame_len(self._h)
        if size < -1:
            raise error_for(size)
        return size

    def take_frame(self, size: int) -> bytes:
        """Consume one complete frame and return its body (without the length)."""
        lib.cb_conn_consume(self._h, 4)
        data = self._take(size) if size else b""
        if not self._reading:
            self._maybe_resume_reading()
        return data

    def consumed(self):
        if not self._reading:
            self._maybe_resume_reading()

    async def read(self, n: int = -1) -> bytes:
        while not self.buffered:
            if self._exc is not None:
                raise self._exc
            if self._eof:
                return b""
            await self._wait_data()
        avail = self.buffered
        return self.take(avail if n < 0 or n >= avail else n)

    async def readexactly(self, n: int) -> bytes:
        if n < 0:
            raise ValueError("readexactly size must be non-negative")
        while self.buffered < n:
            if self._exc is not None and not self.buffered:
                raise self._exc
            if self._eof:
                raise asyncio.IncompleteReadError(self.take(self.buffered), n)
            await self._wait_data(n)
        return self.take(n)

    def at_eof(self) -> bool:
        return self._eof and not self.buffered

    def unread(self, data) -> None:
        """Put plaintext bytes back in front of the unread buffer (MSE read-ahead)."""
        if not data:
            return
        arg, _keep = _address(data)
        if lib.cb_conn_unread(self._h, arg, len(data)) < 0:
            raise MemoryError("cannot grow native receive buffer")

    def set_ciphers(self, rx: "NativeRC4 | None", tx: "NativeRC4 | None") -> None:
        """Encrypt/decrypt in the core from here on (MSE/PE RC4).

        The states are copied at their current stream position, so the
        caller's objects must not be used for this stream afterwards. Bytes
        still buffered are decrypted now; bytes already queued are not
        re-encrypted.
        """
        rc = lib.cb_conn_set_ciphers(self._h, rx._h if rx is not None else None,
                                     tx._h if tx is not None else None)
        if rc < 0:
            raise error_for(rc)
        self.encrypted = tx is not None

    # -- StreamWriter subset ------------------------------------------------

    def write(self, data) -> None:
        if self._exc is not None:
            raise self._exc
        if self._closing:
            raise ConnectionResetError("connection already closed")
        arg, _keep = _address(data)
        queued = self._cb_write(self._h, arg, len(data))
        self._after_queue(queued)
        if queued < 0:
            raise self._exc or error_for(queued)

    def kick(self):
        """Flush bytes queued by append-only native operations."""
        if not self._finalized:
            self._after_queue(self._cb_flush(self._h))
        if self._exc is not None:
            raise self._exc

    async def drain(self) -> None:
        if self._exc is not None:
            raise self._exc
        if self._closing:
            raise ConnectionResetError("connection already closed")
        while self.write_paused:
            waiter = self._loop.create_future()
            self._drain_waiter = waiter
            try:
                await waiter
            finally:
                if self._drain_waiter is waiter:
                    self._drain_waiter = None
            if self._exc is not None:
                raise self._exc
            if self._closing and self.write_paused:
                raise ConnectionResetError("connection already closed")

    def close(self) -> None:
        if self._closing:
            return
        self.set_serve_auto(False)
        self._closing = True
        self._stop_reading()
        self._eof = True  # no further reads; wake anyone waiting for data
        self._wake_reader()
        queued = lib.cb_conn_flush(self._h) if not self._finalized else 0
        if queued > 0:
            # Like asyncio transports, flush what is queued before closing.
            self._after_queue(queued)
            self._close_timer = self._loop.call_later(5.0, self._finalize)
        else:
            self._finalize()

    async def wait_closed(self) -> None:
        await asyncio.shield(self._closed_future)

    def is_closing(self) -> bool:
        return self._closing or self._exc is not None

    def get_extra_info(self, name, default=None):
        value = self._extra.get(name)
        return default if value is None else value

    # -- native piece pipeline ---------------------------------------------

    def set_frame_limit(self, limit: int):
        lib.cb_conn_set_frame_limit(self._h, limit)

    def send_block(self, store, index, offset, length, start):
        if self._exc is not None:
            raise self._exc
        if self._closing:
            raise ConnectionResetError("connection already closed")
        queued = lib.cb_conn_send_block(self._h, store.handle, index, offset, length, start)
        if queued in _STORE_ERRORS:
            raise error_for(queued)
        self._after_queue(queued)
        if queued < 0:
            raise self._exc or error_for(queued)
        return 13 + length

    def serve_allow(self, store, index=SERVE_ALL) -> None:
        """Let serve() upload `index` (default: every piece) from `store`.

        Call only for pieces in the source's verified set; bits are never cleared.
        """
        handle = store.handle
        if not handle:
            raise OSError("storage is closed")
        if lib.cb_conn_serve_allow(self._h, handle, index) < 0:
            raise MemoryError("cannot record servable piece")

    def serve(self, store, budget=SERVE_BUDGET_FRAMES, write_limit=WRITE_HIGH_WATER):
        """Answer buffered REQUEST frames natively, then flush once.

        Returns (status, consumed, blocks, payload, index); see Conn.serve.
        Only call while the peer may be served (unchoked and interested).
        """
        if self._exc is not None:
            raise self._exc
        if self._closing:
            raise ConnectionResetError("connection already closed")
        handle = store.handle
        if not handle:
            raise OSError("storage is closed")
        result = self._serve
        status = lib.cb_conn_serve(self._h, handle, budget, write_limit, self._serve_ref)
        if status < 0:
            raise error_for(status)
        if result.blocks:
            self._after_queue(result.queued)
            if self._exc is not None:
                raise self._exc
        if result.consumed and not self._reading:
            self._maybe_resume_reading()
        return status, result.consumed, result.blocks, result.payload, result.index

    def set_serve_auto(self, enabled: bool, store=None, write_limit=WRITE_HIGH_WATER) -> None:
        """Toggle GIL-free steady-state upload serving on the Zig reactor thread."""
        prev = getattr(self, "_serve_auto_store", None)
        want = bool(enabled and store is not None and store.handle and not self.encrypted
                    and not self._closing and self._reactor is not None)
        if prev is not None and (not want or prev is not store):
            prev._serve_conns.discard(self)
            self._serve_auto_store = None
        if self._h:
            lib.cb_conn_set_serve_auto(
                self._h, int(want), store.handle if want else None, int(write_limit))
        if want:
            store._serve_conns.add(self)
            self._serve_auto_store = store

    def drain_serve_auto(self):
        """Harvest (consumed, blocks, payload, queued) accumulated by reactorAutoServe."""
        if not self._h:
            return 0, 0, 0, 0
        result = self._serve
        err = lib.cb_conn_drain_serve_auto(self._h, self._serve_ref)
        if err < 0:
            raise error_for(err)
        if result.blocks:
            self._after_queue(result.queued)
            if self._exc is not None:
                raise self._exc
        if result.consumed and not self._reading:
            self._maybe_resume_reading()
        return result.consumed, result.blocks, result.payload, result.queued

    def cancel(self, index, offset) -> int:
        n = lib.cb_conn_cancel(self._h, index, offset)
        if n > 0:
            self.kick()
        return max(0, n)

    def _cancel_result(self, r):
        if r < 0:
            raise error_for(r)
        return r >> 16, r & 0xFFFF

    def cancel_piece(self, index):
        return self._cancel_result(lib.cb_conn_cancel_piece(self._h, index))

    def cancel_all(self):
        return self._cancel_result(lib.cb_conn_cancel_all(self._h))

    def refill(self, limit, choked, now, telemetry):
        r = lib.cb_conn_refill(self._h, limit, int(choked), now, int(telemetry))
        if r < 0:
            raise self._exc or error_for(r)
        return r >> 8, r & 0xFF

    def drain_pieces(self, budget, now):
        """(events, status, consumed_bytes, LinkStats); events are summarized.

        Every accepted block is folded into the returned LinkStats (RTT
        samples, rate EWMAs, request-table depth, snubs), so events only
        cover piece completions and blocks accepted into a raced piece.
        """
        r = lib.cb_conn_drain(self._h, budget, self._events, MAX_EVENTS, now,
                              self._stats_ref, 1)
        if r < 0:
            raise error_for(r)
        n = r & 0xFFFF
        events = list(_EVENT.iter_unpack(self._event_view[:n * _EVENT.size])) if n else ()
        self.consumed()
        return events, (r >> 16) & 0xFF, r >> 24, self._stats

    def step(self, limit, choked, now, telemetry, budget):
        """Fused drain -> refill -> flush in one FFI call."""
        r = lib.cb_conn_step(self._h, limit, int(choked), now, int(telemetry),
                             budget, self._events, MAX_EVENTS, self._step_ref)
        if r < 0:
            raise self._exc or error_for(r)
        res = self._step
        if res.sent_bytes:
            self._after_queue(res.queued_bytes)
            if self._exc is not None:
                raise self._exc
        if res.consumed_bytes:
            self.consumed()
        n = res.n_events
        events = list(_EVENT.iter_unpack(self._event_view[:n * _EVENT.size])) if n else ()
        return events, res

    def link_start(self):
        """Restart the arrival window for a new stream on this connection."""
        lib.cb_conn_link_start(self._h)

    def set_auto_step(self, enabled: bool, limit: int, choked: bool, telemetry: bool, py_now: float):
        """Arm or disarm Zig reactor steady-state auto-step (acts as a lock barrier)."""
        self._auto_stepping = bool(enabled and not choked and limit > 0)
        lib.cb_conn_set_auto_step(
            self._h, int(bool(enabled)), max(0, int(limit)),
            int(bool(choked)), int(bool(telemetry)), float(py_now))

    def slot_add(self, index, buffer, steal):
        slot = lib.cb_conn_slot_add(self._h, index, buffer.state_address, int(steal))
        if slot < 0:
            raise error_for(slot)
        return slot

    def slot_remove(self, slot):
        lib.cb_conn_slot_remove(self._h, slot)

    def slot_clear_all(self):
        lib.cb_conn_slot_clear_all(self._h)

    def slot_pos(self, slot):
        return lib.cb_conn_slot_pos(self._h, slot)

    def slot_set_pos(self, slot, pos):
        lib.cb_conn_slot_set_pos(self._h, slot, pos)

    def slot_set_allowed(self, slot, allowed):
        lib.cb_conn_slot_set_allowed(self._h, slot, int(allowed))

    def pending_len(self):
        return lib.cb_conn_pending_len(self._h)

    def pending_count_for(self, index):
        return lib.cb_conn_pending_count_for(self._h, index)

    def pending_keys(self):
        n = lib.cb_conn_pending_keys(self._h, self._keys, len(self._keys))
        return [(k >> 32, k & 0xFFFF_FFFF) for k in self._keys[:n]]

    def __del__(self):
        handle = getattr(self, "_h", None)
        if handle and lib is not None:
            reactor = getattr(self, "_reactor", None)
            if reactor is not None:
                self._reactor = None
                try:
                    reactor.remove(self)
                except Exception:
                    pass
            self._h = None
            if not getattr(self, "_finalized", True):
                try:
                    self._sock.close()
                except Exception:
                    pass
            lib.cb_conn_free(handle)


class NativePending:
    """The `Peer.pending` mapping, stored in the native request table."""
    __slots__ = ("_h", "_conn")

    def __init__(self, conn: NativeConnection):
        self._conn = conn
        self._h = conn._h

    def __len__(self):
        return lib.cb_conn_pending_len(self._h)

    def __bool__(self):
        return lib.cb_conn_pending_len(self._h) > 0

    def get(self, key, default=None):
        index, offset = key
        if not (0 <= index <= 0xFFFF_FFFF and 0 <= offset <= 0xFFFF_FFFF):
            return default
        value = lib.cb_conn_pending_get(self._h, index, offset)
        return default if value < 0 else value

    def __getitem__(self, key):
        value = self.get(key)
        if value is None:
            raise KeyError(key)
        return value

    def __contains__(self, key):
        return self.get(key) is not None

    def __setitem__(self, key, length):
        index, offset = key
        if lib.cb_conn_pending_put(self._h, index, offset, length, math.nan) < 0:
            raise MemoryError("cannot record pending request")

    def __delitem__(self, key):
        index, offset = key
        if not lib.cb_conn_pending_del(self._h, index, offset):
            raise KeyError(key)

    def pop(self, key, default=None):
        value = self.get(key)
        if value is None:
            return default
        del self[key]
        return value

    def __iter__(self):
        return iter(self._conn.pending_keys())

    def keys(self):
        return self._conn.pending_keys()

    def clear(self):
        lib.cb_conn_pending_clear(self._h)


def preallocate_file(fh, length: int) -> bool:
    """Reserve contiguous extents via libcbcore (Windows NTFS FileAllocationInfo / Linux fallocate).

    Returns True on success, False if unavailable or unsupported by the filesystem.
    """
    if lib is None or not _enabled or length <= 0:
        return False
    try:
        fd = fh.fileno()
        if os.name == "nt":
            import msvcrt
            handle_or_fd = msvcrt.get_osfhandle(fd)
        else:
            handle_or_fd = fd
        return lib.cb_file_preallocate(int(handle_or_fd), int(length)) == 0
    except OSError:
        return False


def _pack_ip(host: str):
    if host.startswith("::ffff:"):
        host = host[7:]
    if ":" in host:
        return socket.inet_pton(socket.AF_INET6, host), 1
    return socket.inet_pton(socket.AF_INET, host) + b"\x00" * 12, 0


def _unpack_ip(ip_bytes, is_v6: bool) -> str:
    raw = bytes(ip_bytes)
    if is_v6:
        host = socket.inet_ntop(socket.AF_INET6, raw[:16])
        return host[7:] if host.startswith("::ffff:") else host
    return socket.inet_ntop(socket.AF_INET, raw[:4])


class NativeUtpMux:
    """Python binding to utp.zig UtpMux (dedicated GIL-free UDP uTP engine)."""

    def __init__(self, loop, sock: socket.socket, *, max_connections: int,
                 accept_enabled: bool, on_events):
        is_v6 = sock.family == socket.AF_INET6
        handle = lib.cb_utp_create(
            sock.fileno(), int(is_v6), int(max_connections), int(bool(accept_enabled)))
        if not handle:
            raise OSError("cannot start native uTP engine")
        self._h = handle
        self._loop = loop
        self._sock = sock
        self._on_events = on_events
        self._fd = lib.cb_utp_wake_fd(handle)
        self._events = (UtpEvent * MAX_EVENTS)()
        self._info = UtpStreamInfo()
        self._info_ref = _c.byref(self._info)
        self._read_buf = bytearray(256 * 1024)
        self._closed = False
        self._io = _io_watcher(loop)
        self._io.add_reader(self._fd, self._on_readable)

    def _on_readable(self):
        if self._closed or not self._h:
            return
        while self._h and not self._closed:
            n = lib.cb_utp_poll_events(self._h, self._events, MAX_EVENTS)
            if not n:
                break
            batch = []
            for i in range(n):
                ev = self._events[i]
                addr = (_unpack_ip(ev.remote_ip, bool(ev.is_v6)), ev.remote_port)
                batch.append((ev.stream_id, ev.flags, ev.err, addr))
            self._on_events(batch)

    def connect(self, host: str, port: int, recv_id: int) -> int:
        ip_bytes, is_v6 = _pack_ip(host)
        return int(lib.cb_utp_connect(self._h, ip_bytes, is_v6, int(port), int(recv_id)))

    def write(self, stream_id: int, data) -> int:
        arg, _keep = _address(data)
        return int(lib.cb_utp_write(self._h, stream_id, arg, len(data)))

    def read(self, stream_id: int, n: int):
        """Returns (bytes_or_none, status): status > 0 bytes, 0 empty, -1 EOF, < -1 err."""
        want = min(max(1, n), 256 * 1024) if n > 0 else 256 * 1024
        if len(self._read_buf) < want:
            self._read_buf = bytearray(want)
        arg, _keep = _address(self._read_buf)
        rc = int(lib.cb_utp_read(self._h, stream_id, arg, want))
        if rc > 0:
            return bytes(self._read_buf[:rc]), rc
        return b"", rc

    def close_stream(self, stream_id: int, *, reset: bool = False) -> None:
        if self._h:
            lib.cb_utp_close_stream(self._h, stream_id, int(bool(reset)))

    def drop_stream(self, stream_id: int) -> None:
        if self._h:
            lib.cb_utp_drop_stream(self._h, stream_id)

    def stream_info(self, stream_id: int):
        if not self._h:
            return None
        if lib.cb_utp_stream_info(self._h, stream_id, self._info_ref) != 0:
            return None
        info = self._info
        return dict(
            recv_buffered=info.recv_buffered,
            send_buffered=info.send_buffered,
            inflight_bytes=info.inflight_bytes,
            advertised_wnd=info.advertised_wnd,
            state=info.state,
            cwnd=info.cwnd,
            srtt=None if info.srtt < 0 else info.srtt,
            fast_retransmits=info.fast_retransmits,
            timeout_retransmits=info.timeout_retransmits,
            timeouts=info.timeouts,
            sacked_packets=info.sacked_packets,
            seq_nr=info.seq_nr,
            recv_id=info.recv_id,
            send_id=info.send_id,
            err=info.err,
            reorder_count=info.reorder_count,
        )

    def set_config(self, *, max_rto_ms: int = 0, drop_type_mask: int = -1,
                   accept_enabled: int = -1) -> None:
        if self._h:
            lib.cb_utp_set_config(self._h, int(max_rto_ms), int(drop_type_mask), int(accept_enabled))

    def raw_send(self, host: str, port: int, data) -> int:
        if not self._h:
            return -1
        ip_bytes, is_v6 = _pack_ip(host)
        arg, _keep = _address(data)
        return int(lib.cb_utp_raw_send(self._h, ip_bytes, is_v6, int(port), arg, len(data)))

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._fd >= 0 and self._io is not None:
            try:
                self._io.remove_reader(self._fd)
            except Exception:
                pass
            self._fd = -1
        handle, self._h = self._h, None
        if handle and lib is not None:
            lib.cb_utp_destroy(handle)

    def __del__(self):
        handle = getattr(self, "_h", None)
        if handle and lib is not None:
            self._h = None
            lib.cb_utp_destroy(handle)


async def open_connection(host, port):
    """Connect like asyncio.open_connection, returning (conn, conn)."""
    loop = asyncio.get_running_loop()
    infos = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP)
    if not infos:
        raise OSError(f"getaddrinfo({host!r}) returned no addresses")
    last = None
    for family, kind, proto, _, address in infos:
        sock = socket.socket(family, kind, proto)
        try:
            sock.setblocking(False)
            await loop.sock_connect(sock, address)
        except OSError as error:
            sock.close()
            last = error
            continue
        except BaseException:
            sock.close()
            raise
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            if hasattr(socket, "TCP_NOTSENT_LOWAT"):
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NOTSENT_LOWAT, 32768)
        except OSError:
            pass
        try:
            conn = NativeConnection(loop, sock)
        except BaseException:
            sock.close()
            raise
        return conn, conn
    raise last


class NativeServer:
    """A listening socket whose accepted connections are NativeConnections."""

    def __init__(self, loop, sock, callback):
        self._loop, self._sock, self._callback = loop, sock, callback
        self._io = _io_watcher(loop)
        self.sockets = (sock,)
        self._open = True
        self._io.add_reader(sock.fileno(), self._on_accept)

    def _on_accept(self):
        for _ in range(64):
            try:
                client, _address_ = self._sock.accept()
            except (BlockingIOError, InterruptedError):
                return
            except OSError:
                return  # e.g. EMFILE: retry on the next readiness
            try:
                client.setblocking(False)
                client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                if hasattr(socket, "TCP_NOTSENT_LOWAT"):
                    try:
                        client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NOTSENT_LOWAT, 32768)
                    except OSError:
                        pass
                conn = NativeConnection(self._loop, client)
            except BaseException:
                client.close()
                raise
            try:
                self._callback(conn, conn)
            except Exception as error:  # mirror asyncio: log, drop the client
                conn.close()
                self._loop.call_exception_handler(dict(
                    message="native server connection callback failed", exception=error))

    def close(self):
        if self._open:
            self._open = False
            self._io.remove_reader(self._sock.fileno())
            self._sock.close()

    async def wait_closed(self):
        return None


async def start_server(callback, host, port):
    loop = asyncio.get_running_loop()
    infos = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM, flags=socket.AI_PASSIVE)
    if not infos:
        raise OSError(f"cannot resolve listen address {host!r}")
    family, kind, proto, _, address = infos[0]
    sock = socket.socket(family, kind, proto)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if family == socket.AF_INET6:
            sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
        sock.bind(address)
        sock.listen(128)
        sock.setblocking(False)
    except BaseException:
        sock.close()
        raise
    return NativeServer(loop, sock, callback)


# ------------------------------------------------------------------- build

WHEEL_TARGETS = {
    "win_amd64": ("x86_64-windows-gnu", "bin", "cbcore.dll"),
    "win_arm64": ("aarch64-windows-gnu", "bin", "cbcore.dll"),
    "manylinux_2_17_x86_64": ("x86_64-linux-gnu.2.17", "lib", "libcbcore.so"),
    "manylinux_2_17_aarch64": ("aarch64-linux-gnu.2.17", "lib", "libcbcore.so"),
    "macosx_11_0_arm64": ("aarch64-macos", "lib", "libcbcore.dylib"),
    "macosx_10_15_x86_64": ("x86_64-macos", "lib", "libcbcore.dylib"),
}


def _find_zig(zig=None) -> str:
    found = zig or os.environ.get("ZIG") or shutil.which("zig")
    if not found:
        raise SystemExit("zig not found; put Zig 0.15 on PATH or set ZIG=/path/to/zig")
    return found


def _host_wheel_target() -> str:
    import platform
    machine = platform.machine().lower()
    if sys.platform == "win32":
        return "win_arm64" if machine in ("arm64", "aarch64") else "win_amd64"
    if sys.platform == "darwin":
        return "macosx_11_0_arm64" if machine in ("arm64", "aarch64") else "macosx_10_15_x86_64"
    if sys.platform.startswith("linux"):
        return "manylinux_2_17_aarch64" if machine in ("arm64", "aarch64") else "manylinux_2_17_x86_64"
    raise SystemExit(f"unsupported host platform for wheel build: {sys.platform}/{machine}")


def build(optimize="ReleaseFast", zig=None, target=None) -> Path:
    """Build libcbcore/cbcore.dll with Zig and copy it into cbtorrent/_native/."""
    zig = _find_zig(zig)
    root = _PACKAGE_DIR.parent
    if not (root / "build.zig").is_file():
        raise SystemExit(f"build.zig not found next to the package ({root})")
    cmd = [zig, "build", f"-Doptimize={optimize}"]
    if target:
        cmd.append(f"-Dtarget={target}")
    subprocess.run(cmd, cwd=root, check=True)
    is_win_target = (target is not None and "windows" in target) or (target is None and os.name == "nt")
    search = (("bin", "cbcore.dll"),) if is_win_target else (("lib", "libcbcore.so"), ("lib", "libcbcore.dylib"))
    built = next((root / "zig-out" / sub / name for sub, name in search
                  if (root / "zig-out" / sub / name).is_file()), None)
    if built is None:
        raise SystemExit("zig build finished but cbcore library was not produced")
    target_dir = _PACKAGE_DIR / "_native"
    target_dir.mkdir(exist_ok=True)
    dest = target_dir / built.name
    tmp = dest.with_suffix(dest.suffix + ".tmp")
    shutil.copyfile(built, tmp)
    os.replace(tmp, dest)
    return dest


def build_wheel(platform_tag=None, out_dir="dist", optimize="ReleaseFast", zig=None) -> Path:
    """Cross-build a PEP 427 py3-none-<platform_tag> wheel bundling the Zig data plane."""
    import base64
    import hashlib
    import tempfile
    import tomllib
    import zipfile

    plat = platform_tag or _host_wheel_target()
    if plat not in WHEEL_TARGETS:
        choices = ", ".join(sorted(WHEEL_TARGETS))
        raise SystemExit(f"unknown wheel target {plat!r}; choose from: {choices}")
    zig_target, out_sub, lib_name = WHEEL_TARGETS[plat]
    zig = _find_zig(zig)
    root = _PACKAGE_DIR.parent
    pyproject_path = root / "pyproject.toml"
    if not (root / "build.zig").is_file() or not pyproject_path.is_file():
        raise SystemExit(f"build.zig and pyproject.toml must live next to the package ({root})")

    meta = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    project = meta["project"]
    dist_name = project["name"]
    version = project["version"]
    dist_info = f"{dist_name}-{version}.dist-info"

    out_path = Path(out_dir)
    out_path.mkdir(parents=True, exist_ok=True)
    wheel_path = out_path / f"{dist_name}-{version}-py3-none-{plat}.whl"

    with tempfile.TemporaryDirectory(prefix="cbtorrent-wheel-") as prefix:
        subprocess.run(
            [zig, "build", f"-Doptimize={optimize}", f"-Dtarget={zig_target}", "--prefix", prefix],
            cwd=root,
            check=True,
        )
        built_lib = Path(prefix) / out_sub / lib_name
        if not built_lib.is_file():
            raise SystemExit(f"zig build succeeded but {built_lib} was not produced")
        lib_bytes = built_lib.read_bytes()

    readme_text = (root / project["readme"]).read_text(encoding="utf-8") if "readme" in project else ""
    license_meta = project.get("license")
    license_str = license_meta.get("text", "") if isinstance(license_meta, dict) else str(license_meta or "")
    metadata_lines = [
        "Metadata-Version: 2.1",
        f"Name: {dist_name}",
        f"Version: {version}",
        f"Summary: {project.get('description', '')}",
    ]
    if license_str:
        metadata_lines.append(f"License: {license_str}")
    if project.get("requires-python"):
        metadata_lines.append(f"Requires-Python: {project['requires-python']}")
    if readme_text:
        metadata_lines.append("Description-Content-Type: text/markdown")
    metadata_bytes = ("\n".join(metadata_lines) + "\n\n" + readme_text).encode("utf-8")

    wheel_meta = (
        "Wheel-Version: 1.0\n"
        "Generator: cbtorrent.native\n"
        "Root-Is-Purelib: false\n"
        f"Tag: py3-none-{plat}\n"
    ).encode("utf-8")

    scripts = project.get("scripts") or {}
    entry_points_lines = ["[console_scripts]"] + [f"{k} = {v}" for k, v in sorted(scripts.items())]
    entry_points_bytes = ("\n".join(entry_points_lines) + "\n").encode("utf-8") if scripts else None

    records = []

    def add_bytes(zf: zipfile.ZipFile, arcname: str, data: bytes, executable: bool = False):
        info = zipfile.ZipInfo(arcname, date_time=(2026, 1, 1, 0, 0, 0))
        info.compress_type = zipfile.ZIP_DEFLATED
        mode = 0o100755 if executable else 0o100644
        info.external_attr = mode << 16
        zf.writestr(info, data)
        digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode("ascii")
        records.append(f"{arcname},sha256={digest},{len(data)}")

    tmp_wheel = wheel_path.with_suffix(".whl.tmp")
    try:
        with zipfile.ZipFile(tmp_wheel, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            pkg_root = root / "cbtorrent"
            for path in sorted(pkg_root.rglob("*")):
                if not path.is_file():
                    continue
                rel = path.relative_to(root)
                parts = rel.parts
                if "__pycache__" in parts or "_native" in parts or path.suffix in (".pyc", ".pyo"):
                    continue
                add_bytes(zf, rel.as_posix(), path.read_bytes())

            add_bytes(zf, f"cbtorrent/_native/{lib_name}", lib_bytes, executable=True)
            add_bytes(zf, f"{dist_info}/METADATA", metadata_bytes)
            add_bytes(zf, f"{dist_info}/WHEEL", wheel_meta)
            if entry_points_bytes is not None:
                add_bytes(zf, f"{dist_info}/entry_points.txt", entry_points_bytes)
            license_file = root / "LICENSE"
            if license_file.is_file():
                add_bytes(zf, f"{dist_info}/LICENSE", license_file.read_bytes())

            records.append(f"{dist_info}/RECORD,,")
            record_info = zipfile.ZipInfo(f"{dist_info}/RECORD", date_time=(2026, 1, 1, 0, 0, 0))
            record_info.compress_type = zipfile.ZIP_DEFLATED
            record_info.external_attr = 0o100644 << 16
            zf.writestr(record_info, ("\n".join(records) + "\n").encode("utf-8"))
        os.replace(tmp_wheel, wheel_path)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp_wheel.unlink()
        raise
    return wheel_path


def main(argv=None):
    import argparse
    argv = sys.argv[1:] if argv is None else argv
    if argv[:1] == ["build"]:
        optimize = argv[1] if len(argv) > 1 else "ReleaseFast"
        print(build(optimize))
        return 0
    if argv[:1] == ["wheel"]:
        parser = argparse.ArgumentParser(prog="python -m cbtorrent.native wheel")
        parser.add_argument("--target", action="append", dest="targets",
                            help=f"Platform tag ({', '.join(sorted(WHEEL_TARGETS))}, or 'windows'). Repeatable.")
        parser.add_argument("--out", default="dist", help="Output directory (default: dist)")
        parser.add_argument("--optimize", default="ReleaseFast", help="Zig optimize mode (default: ReleaseFast)")
        args = parser.parse_args(argv[1:])
        raw_targets = args.targets or [_host_wheel_target()]
        expanded = []
        for item in raw_targets:
            if item == "windows":
                expanded.extend(("win_amd64", "win_arm64"))
            else:
                expanded.append(item)
        for plat in expanded:
            print(build_wheel(plat, out_dir=args.out, optimize=args.optimize))
        return 0
    for key, value in status().items():
        print(f"{key}: {value}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
