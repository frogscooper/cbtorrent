# cbtorrent

<p align="center">
  <img src="cbtorrent/assets/logo.svg" alt="cbtorrent" width="240">
</p>

A from-scratch Python BitTorrent client (v1, hybrid v1+v2, and v2-only/BEP 52)
with measured peer selection. The goals are shorter download completion time and
lower overhead, judged with the same protocol engine and the same resource caps.

Python 3.11+, standard-library runtime (tkinter for the desktop UI), MIT license.
This replaces an earlier `mltorrent` handshake prototype that still exists in Git history.

## What this is

`cbtorrent` is an experimental research client, not a replacement for a mature torrent app.
Much of the implementation was written with AI coding assistants. Review the code and the
benchmarks yourself before you treat any policy result as settled.

**Default download policy: `flownet` (`FlowNetPolicy`).** FlowNet is the sole peer
policy in the engine; earlier experimental policies (`heuristic`, `bandit`, `adaptive`,
`optimistic`, `recovery`, `timed`, `learned`) were removed after FlowNet beat them
across held-out simulated and live public swarms. Historical benchmark artifacts
remain under [`benchmarks/`](benchmarks/).

## Quick start

```bash
python -m unittest discover -s tests -v
python -m cbtorrent --help
```

With no arguments, `python -m cbtorrent` (or the `cbtorrent` console script) opens the
desktop GUI. Headless work uses an explicit subcommand such as `download`.

Optional editable install:

```bash
python -m venv .venv
```

Activate the venv, then:

```bash
python -m pip install -e .
cbtorrent --help
```

Optional native data plane (needs [Zig 0.15.x](https://ziglang.org/download/); the
build is pinned there and Zig 0.16 is not supported yet. Supported on Linux,
macOS, and Windows):

```bash
python -m cbtorrent.native build                       # zig build -Doptimize=ReleaseFast, copied into cbtorrent/_native/
python -m cbtorrent.native                             # shows whether it loaded and whether SHA-NI is in use
python -m cbtorrent.native wheel --target windows      # cross-builds py3-none-win_amd64 and win_arm64 wheels into dist/
```

## Native core (Zig)

The byte-moving core can run in Zig (`native/src/`, loaded by `cbtorrent/native.py`
through `ctypes`). Python keeps every decision: piece picking, claims, stealing,
endgame, choking, and every FlowNet call. The ML policy code is unchanged and sees
the same calls with the same arguments, including the per-block in-flight count.

| Native (Zig, `ABI_VERSION = 16`) | Python |
| --- | --- |
| Non-blocking TCP reads and writes, dedicated reactor thread (`epoll`/`WSAPoll`/`poll`), BEP 3 framing, bounded buffers and back-pressure | Handshakes, extension/PEX/holepunch/control messages, MSE/PE DH handshake |
| BEP 29 uTP (`native/src/utp.zig`): SACK, RACK fast retransmit, LEDBAT, batched UDP I/O (`recvmmsg`/`sendmmsg` on Linux) | Pure-Python uTP fallback when tests inject `drop_hook`s or custom clocks |
| Outstanding-request table, REQUEST batching, PIECE validation and assembly, CANCELs, GIL-free steady-state `reactorAutoStep` | Which pieces to claim, when to stop, abandon, or race (`client.py` + `FlowNetPolicy`) |
| Streaming incremental SHA-1 (SHA-NI when available), verify-and-write, 16 MiB LRU upload cache, POSIX `posix_fallocate` / Windows NTFS `cb_file_preallocate`, multi-threaded resume rehash and `create` hashing | Creating, checking, and publishing files; v2 SHA-256 Merkle verification; the verified set; the `create` directory walk and manifest |
| GIL-free steady-state upload serving (`reactorAutoServe`) reading straight into socket buffers | Choking, request queues, rate limits |
| MSE/PE RC4 stream cipher (including inside the reactor) | DH key exchange, padding limits, handshake deadlines |
| SIMD `OnlineFlowNet` (`native/src/flownet.zig`, `struct`+`memoryview` FFI + mirrored `w_win`/`w_hazard` linear heads) | Feature extraction (`_features`), scheduling policy, and pure-Python fallback |

Without the library, or with `CBTORRENT_NATIVE=off`, the pure-Python path runs as
before. `CBTORRENT_NATIVE=require` fails at import if the library is missing or
stale (it checks `ABI_VERSION`); `CBTORRENT_NATIVE_LIB` points at a specific
build. V2-only torrents use the Python store until native Merkle verification is
added; MSE-encrypted TCP connections run RC4 inside the native connection after
the Python DH handshake (tested byte for byte against the pure-Python cipher and
RFC 6229 vectors).

On Windows, `cbcore.dll` uses Winsock2 (`ws2_32`) for socket I/O and overlapped
Win32/NT file handles for concurrent positional storage I/O and reparse-point
checks. The reactor thread waits with `WSAPoll`, create hashing walks and reads
files through Win32 handles, and the async write pool wakes Python through a
loopback socket pair. Because Windows's default `ProactorEventLoop` lacks
`add_reader` and `add_writer`, `cbtorrent/native.py` attaches a lightweight
`_SocketPoller` readiness bridge for the reactor's wake socket;
`SelectorEventLoop` and POSIX loops register directly. Platform wheels
(`py3-none-win_amd64`, `py3-none-win_arm64`, and POSIX targets) can be built or
cross-compiled from any host with Zig 0.15 via
`python -m cbtorrent.native wheel --target windows`.

Safety rules match the Python path: nothing is written before its SHA-1 matches;
files below the storage root are opened component by component with `O_NOFOLLOW`
(a directory swapped for a symlink fails the write); partial files must be regular
with one link; frames are size-checked before buffering; and a PIECE that was not
requested, or has the wrong length, is a protocol error.

Measured with `benchmarks/run_native_throughput.py` (unthrottled loopback, 512 MiB,
4 seeders in a separate process, 5 trials per mode, 0 failures,
[report](benchmarks/native-throughput-20261130.json)):

| Piece size | Python MiB/s | Native MiB/s | Downloader CPU (s) Python → native | Resume rehash (s) |
| --- | --- | --- | --- | --- |
| 64 KiB | 84 | 102 | 7.03 → 5.87 | 0.34 → 0.05 |
| 256 KiB | 177 | 241 | 3.54 → 2.74 | 0.31 → 0.05 |
| 1 MiB | 228 | 251 | 2.84 → 2.59 | 0.32 → 0.06 |

Protocol overhead and wasted bytes were identical in both modes.

With MSE/PE required on every connection (`--encryption require`, 128 MiB, 256 KiB
pieces, 3 trials per mode, 0 failures,
[report](benchmarks/native-rc4-throughput-20261130.json)), the pure-Python RC4
limited the downloader to 6 MiB/s at 20.3 s CPU; the native cipher reached
179 MiB/s at 0.9 s CPU. The cipher alone runs at about 720 MiB/s with 128 KiB
chunks, slightly above OpenSSL 3.6's assembly RC4 on the same CPU (669 MiB/s):
RC4 is one serial chain per stream, so this is close to the hardware limit. Overhead differs by about 100 bytes between runs in both
modes because MSE handshakes add random-length padding.

After the MSE/PE handshake on a native TCP connection, the RC4 states are copied
into the Zig connection, which decrypts each received chunk before framing and
encrypts every queued byte (messages, REQUEST/CANCEL frames, uploaded blocks), so
encrypted peers use the same native pipeline as plaintext ones. MSE over uTP, and
everything with `CBTORRENT_NATIVE=off`, keeps the Python stream wrappers. On the
same benchmark this measured 186 MiB/s at 0.87 s CPU (3 trials, 0 failures,
[report](benchmarks/native-mse-framing-20261201.json)); a paired A/B against the
wrapper framing (512 MiB, 5 trials each, 0 failures) gave a median downloader CPU
of 4.11 s vs 4.32 s, with per-trial differences from -0.84 to +0.26 s. RC4 itself
dominates the remaining cost, so the gain is small and within run-to-run noise.

The rate-limited
`benchmark` suite shows no difference in completion time, CPU, or bytes
([native](benchmarks/native-core-baseline-20261130.json),
[python](benchmarks/python-core-baseline-20261130.json)): those scenarios are bound
by injected link rates, not CPU. These are localhost results; on public swarms the
network is usually the bottleneck, so expect lower CPU and faster resume rather
than faster downloads. What remains per block is the Python stream loop and the
policy's own telemetry work.

Native connections aggregate that telemetry in Zig. `LinkState` in
`native/src/conn.zig` keeps the same rolling arrival window and RTT/rate EWMAs
as `PeerTelemetry.record_block`, plus real request-table counters: pending
depth, snubbed requests, oldest outstanding request, and choke/unchoke
transitions. `drain` folds every accepted block into one `LinkStats` struct and,
in summary mode, emits events only for piece completion or raced pieces, so
Python updates FlowNet once per drain batch instead of once per block; the
hazard feature now includes the measured snub fraction.
`PeerTelemetry.record_batch` copies Zig's per-block RTT, rate, and jitter
estimators directly in O(1), and `PieceState.last_progress` is updated in Zig on
every accepted block. `Conn.step` fuses `drain` → `refill` → `flush` into one
FFI call per wakeup, and `Store`'s `AsyncWriter` verifies and writes completed
pieces on a Zig worker pool with batched self-pipe completions. `OnlineFlowNet`
(`native/src/flownet.zig`) runs the neural model and updates in Zig SIMD. The
`benchmark` CLI also includes a `--suite throughput` suite (unlimited-rate
64 KiB, 256 KiB, and 1 MiB scenarios plus a 12 ms propagation-delay WAN
scenario) with `median_throughput_mib_s` reported in summary JSON reports. The
pure-Python path still records every block, and FlowNet's dense layers now use
`math.sumprod`.

Native TCP connections hand their sockets to one dedicated Zig reactor thread
(`native/src/reactor.zig`). It waits with `epoll` on Linux, `WSAPoll` on
Windows, or `poll` elsewhere, pumps bytes into each connection's receive buffer
off the asyncio thread (including MSE/PE RC4), and wakes Python through a
single coalesced wake channel only when a reader's `read_want` is met or the
peer reaches EOF/error. `Conn` guards its receive buffer with a mutex, and
deregistration synchronizes with the reactor before a socket closes or a `Conn`
is freed. `CBTORRENT_REACTOR=off` keeps the previous per-connection asyncio
reader. The current native core uses `ABI_VERSION = 16` (see `CHANGELOG.md` for
the Tier 2/3B upgrades including incremental SHA-1, the 16 MiB LRU upload
cache, GIL-free steady-state step/serve, and Zig BEP 29 uTP).

Downloader CPU outside the data plane is measured with
`benchmarks/profile_download.py` (`profile` for a cProfile of one download,
`compare` for a paired A/B of two source trees). Its fixture is swarm-shaped:
4 full and 28 partial seeders (half the pieces each, gaining one piece and sending
HAVE every 50 ms) in a separate process, 200 dead addresses, 256 MiB, FlowNet with
the CLI defaults; each download runs in a fresh process and `cpu_seconds` is that
process's `process_time`. Against the scheduler that rescanned every known peer
and every available piece per decision, the incremental bookkeeping cut median
CPU (paired ratio, 5 pairs per cell, 0 of 80 runs failed,
[report](benchmarks/download-cpu-20261201-final.json)):

| Piece size, seeder rate | Python ms/MiB | Native ms/MiB |
| --- | --- | --- |
| 64 KiB, unthrottled | 16.2 → 12.8 (0.79) | 17.2 → 12.7 (0.79) |
| 256 KiB, unthrottled | 7.4 → 6.2 (0.88) | 6.7 → 5.6 (0.83) |
| 64 KiB, 512 KiB/s per connection | 30.7 → 24.0 (0.78) | 29.5 → 23.6 (0.76) |
| 256 KiB, 512 KiB/s per connection | 18.9 → 17.8 (0.89) | 21.3 → 19.0 (0.91) |

Wasted payload stayed 0 and protocol overhead within the run-to-run spread; the
throttled downloads took the same wall time (~16.2–16.6 s). The policy receives
the same inputs as before (checked by `tests/test_download_cpu.py`), so this is
CPU per MiB, not a scheduling change, and says nothing about public-swarm speed.

Measurement notes: benchmark reports now include `native_core` (whether the Zig
core and SHA-NI were active), and `code_sha256` also covers `native.py` and
`storage.py`. When the last owner of a partly downloaded piece leaves (abandoned,
evicted, or failed), its buffer is now parked and resumed by the next claim
instead of discarded. A resumed buffer is treated as mixed-source (`raced`):
its bytes count toward `endgame_verified_bytes`, it is never a single-peer rate
sample for the policy, and a hash failure retries it without endgame. Before this,
a slow owner abandoned after another peer had stolen most of its piece could make
the download restart that piece indefinitely.

#### Upload serving

The seed server and the client's outbound peers answer REQUEST bursts from the
connection's data callback instead of waking a Python task per message. Natively,
`cb_conn_serve` answers the whole REQUEST frames at the head of the receive
buffer from the store and flushes once. In pure Python, `Peer._serve_step_py`
joins the PIECE messages into one write. Either way it serves only while we are
unchoking an interested peer, and only pieces in the source's verified set. The
native core keeps a per-connection bitmap that Python sets one piece at a time
after checking `verified`. Any other frame (CANCEL, choke changes, malformed or
unverified requests) stops the callback, and `receive()` handles it as before.
Output stops at 256 KiB queued: unread requests stay in the bounded receive
buffer and TCP pushes back on the peer. Uploads read whole verified pieces
through small caches: 8 x 256 KiB windows in the Zig store, and 8 MiB of recent
pieces in the pure-Python `FileSource`. Pieces become servable only once
verified and never change afterwards, so a cached window cannot go stale.
MSE/PE connections keep the per-request path, batched 16 requests per write.
With the callback, native+MSE measured about 10% slower in 5 of 5 paired trials
([report](benchmarks/upload-throughput-20261201.json)).

Measured with `benchmarks/run_upload_throughput.py`: unthrottled loopback, one
seeder process, 4 concurrent native downloader processes x 256 MiB, 256 KiB
pieces. Each arm is paired in the same trial with the seeder imported from the
base branch (`7cad528`), 5 trials per arm, 0 failures, bytes identical in all 40 runs
([report](benchmarks/upload-throughput-20261201-final.json)):

| Seeder | Encryption | MiB/s before → after | Seeder CPU s/GiB before → after |
| --- | --- | --- | --- |
| Python | off | 255 → 391 | 3.59 → 2.07 |
| native | off | 274 → 389 | 3.44 → 2.16 |
| native | require | 292 → 295 | 3.33 → 3.32 |
| Python | require | 7 → 7 | 153 → 151 |

Plaintext improved in every paired trial (+35% to +89% throughput). The
encrypted arms are within noise (-5% to +11%). A 3-trial confirmation against
the later base `5488b4c` (after #37–#40; 0 failures, bytes identical in 24 runs,
[report](benchmarks/upload-throughput-20261201-rebased.json)) gave the same
picture: 251 → 389 MiB/s in Python, 274 → 379 MiB/s native, and MSE at parity. Seeder CPU is the process's
user+system time while the downloaders run, so startup hashing is excluded.
These are localhost numbers; a public swarm is usually limited by the network.

Measurement fix: `uploaded_bytes` was updated as `x += await send(...)`, so a
connection that suspended in the send overwrote other connections' increments.
On native MSE seeds the base branch reported 355–613 MiB of 1024 MiB actually
sent. It now adds after the await. Compare upload totals from older reports
with this in mind.

### Desktop GUI

Stdlib tkinter only. Idle window when argv is empty. `gui` remains an explicit alias.
A bare `.torrent` path opens the GUI with that torrent preloaded (flags such as
`--output`, `--peer`, and `--no-trackers` still apply, for that run only).

```bash
python -m cbtorrent
python -m cbtorrent gui
python -m cbtorrent example.torrent --output downloads/example.bin
python -m cbtorrent gui example.torrent --output downloads/example.bin --peer 127.0.0.1:6881 --no-trackers
```

If there is no display, no tkinter, or `Tk()` fails, the process exits non-zero and
points you at `cbtorrent download`. There is no silent CLI fallback.

The window has three parts. The **list** at the top shows every torrent in queue
order with its size, progress, speed, and status. The **detail pane** below shows
the selected torrent: a dotted progress meter, live speeds, peers, and time left,
with **Files**, **Peers**, and **Details** tabs (info hash, piece size, trackers,
web seeds, **Copy magnet link**). With nothing added yet, the window shows one
invitation to add or create a torrent instead of empty panes.

One button next to the torrent's name always does the next sensible thing:
**Start** (queued or paused), **Pause** (downloading), **Retry** (failed), or
**Check files** (finished: a read-only hash check of the saved files, run in the
background). **Open folder** and **More** sit beside it. Less frequent actions —
move up or down, copy magnet link, remove — are in **More**, the **Torrent** menu,
and the right-click menu. **Start queue** / **Stop queue** sits next to
**Add torrent** at the top.

Keyboard: `Ctrl+O` add, `Ctrl+V` add the magnet link on the clipboard, `Ctrl+N`
create a torrent, `Ctrl+,` preferences, `Space`/`Enter` the contextual action on
the selected row, `Delete` remove, `Alt+Up`/`Alt+Down` reorder (`Cmd` on macOS).

**Add torrent** accepts a `.torrent` file or a pasted v1 magnet link and previews
what it is (name, size, file count, private flag) before adding. Choose a folder,
optionally tick **Start downloading now**, then **Add torrent**. The first folder
defaults to `~/Downloads/cbtorrent`; the chosen folder is remembered. Existing
items keep their original destinations. New entries choose a free destination if
a file, partial file, or queued item already uses the suggested name. Magnet
destinations use the info hash, never an untrusted display name. Adding or
cancelling does not create payload files.

**Retry** keeps the same destination and rehashes saved `.part` pieces. Failure
explanations persist across restarts. Existing files are never overwritten or
silently redirected. **Open folder** opens a completed multi-file directory, or the
containing directory for a single file or incomplete download; it never launches a
payload file. **Remove** asks first and never deletes files.

**Start queue** runs eligible queued torrents in order and advances after each
completion. It skips paused, failed, and completed items. A failure stops the
queue for review. **Stop queue** cancels the active transfer and leaves it queued
with its `.part` file. **Pause** leaves the selected active item paused. Pressing
**Start** on another item while one is downloading pauses the running one and
starts the chosen one as soon as its worker has exited; a running queue keeps
running afterwards.

**Create torrent** (File menu) hashes a file or folder off the UI thread, with
optional trackers and an automatic or fixed piece size, and never overwrites an
existing `.torrent`.

**Preferences** (`Ctrl+,`) has three short pages. *General*: save folder, start
on add, light or dark appearance. *Connection*: connection limit, listening port,
router port forwarding, encryption, TCP/uTP, IPv6. *Finding peers*: trackers,
DHT, local network, peer exchange, web seeds, extra `HOST:PORT` peers, magnet
wait, and opt-in network priors. Preferences apply to the next download started.
GUI defaults match `cbtorrent download`: encryption `auto`, transport `auto`, web
seeds, PEX, LSD, DHT, IPv6, and port mapping on, 64 connections. Command-line flags
given to `gui` (`--no-trackers`, `--no-dht`, `--no-lsd`, `--no-port-mapping`,
`--port`, `--max-connections`, `--metadata-timeout`, `--peer`, `--no-dht-cache`)
override preferences for that run only and are never saved.

Queue order, item status, policy, preferences, and the queue's running state persist to
`~/.cbtorrent/session.json` (Windows: `%USERPROFILE%\.cbtorrent\session.json`).
Closing a running queue keeps its intent: on reopening, the interrupted item
resumes first, then the remaining queue continues. Closing a manual download
leaves it paused. A stopped queue stays stopped. Existing version 1 session files
remain readable; their saved downloading item resumes as before, without enabling
automatic queue advancement. Resumed pieces are always rehashed before use.

GUI workflow tests invoke real Tk buttons and use local transfer fixtures.
CI runs them with a virtual display on Linux and hidden windows on Windows.
For an explicit GUI gate, set `CBTORRENT_REQUIRE_GUI_TESTS=1` before running
`python -m unittest discover -s tests -p "test_gui_*.py" -v`; unavailable
Tk/display support then fails instead of skipping those cases.

### Headless download

Single-file and multi-file BitTorrent v1 torrents are supported.

```bash
python -m cbtorrent download example.torrent --output downloads/example.bin --progress
```

Explicit peers, an opt-in policy, and a metrics report:

```bash
python -m cbtorrent download example.torrent \
  --peer 127.0.0.1:6881 --no-trackers --no-dht \
  --output downloads/example.bin \
  --policy bandit \
  --report reports/run-01.json
```

Resume with `--resume` (every existing piece is rehashed). The CLI creates the output
directory, never overwrites a completed file, and keeps unfinished work at
`<output>.part`. Report paths are exclusive writes: pick a new filename per run.
Ctrl+C closes sockets and keeps partial work.

While downloading, the client listens on `0.0.0.0` with an ephemeral port and shares
verified pieces with incoming peers. Use `--port 6881` for a stable announced port, or
`--listen-host 127.0.0.1` for local experiments. There is no automatic NAT mapping.

### Magnet links

Paste a v1 magnet into **Add Magnet**, or pass a quoted URI to the CLI:

```bash
python -m cbtorrent download "magnet:?xt=urn:btih:INFO_HASH&tr=ENCODED_TRACKER_URL" --output downloads/result
python -m cbtorrent "magnet:?xt=urn:btih:INFO_HASH" --output downloads/result
```

Replace `INFO_HASH` with a 40-character hex or 32-character base32 v1 hash.
Repeated `tr` tracker URLs and `x.pe=HOST:PORT` peers are supported; percent-encode
tracker URLs containing query parameters. `--peer` also works. Discovery uses
trackers and DHT by default (the metadata stage uses the IPv4 DHT only);
`--no-trackers` and `--no-dht` disable them in both stages. At least one discovered peer must support BEP 9 metadata exchange.

The UI shows **Finding peers and fetching metadata** before payload progress.
BEP 10 negotiates each peer's extension ID; BEP 9 fetches 16 KiB metadata blocks.
The entire raw info dictionary must match the magnet's SHA-1 before its paths,
piece hashes, and file lengths reach the ordinary downloader. The `dn` display
name is never a destination path: GUI magnets default to `downloads/<info-hash>`;
`--output` chooses the destination explicitly. Multi-file, resume, and policy
behavior then match `.torrent` downloads. Public seeders and partial downloaders
also serve verified metadata, independently of how many payload pieces they have.

Metadata comes from up to 8 peers at once (`cbtorrent/magnet.py`,
`MetadataAssembler`). Each peer's first extension handshake gives
`metadata_size`; the most common advertised size sizes the round, and its
blocks are split across ready peers (2 outstanding per peer, faster peers
first). A rejected block, or one held by a peer that closed, goes to another
peer at once. A block still outstanding after 0.5 s (or after 4x the reply time
of a faster idle peer) is requested again from that peer, with at most 3 live
copies, and the first copy wins. Nothing is trusted until the assembled info
dictionary matches the magnet's SHA-1. If the hash fails, a sole contributor is
banned; several contributors become suspects, and the next round uses other
peers (or a single suspect alone). Once metadata verifies, any peer whose
earlier block differs from it is banned too. Banned peers are dropped from the
payload download. The payload download then starts with the discovered peers
ranked: peers that served metadata (fastest reply first), other handshaken
peers, undialed peers, then peers that failed. Tracker "stopped" announces for
the lookup run alongside the payload download instead of before it. Metadata
connections are closed and re-dialed by the downloader, which may use uTP,
encryption, or the native transport.

Limits: 16 KiB URI, 8 trackers, 50 `x.pe` entries, 200 discovered candidates,
8 MiB metadata (a larger advertised `metadata_size` is refused before any
request), at most 8 concurrent metadata peers (or a smaller `--max-connections`),
and 2 outstanding metadata blocks per peer. Each peer gets at most 10 seconds or
the smaller `--timeout` per read, and each request 2 seconds (or that peer
timeout if smaller) before its block may go elsewhere; a peer whose request is
outstanding for the full peer timeout is closed. The whole lookup gets
`--metadata-timeout` (default 60 seconds). Hash-correct metadata that fails
manifest validation, or is private, ends the lookup at once. Cancellation
closes discovery and peer sockets without creating payload files.

The queue saves the magnet URI. GUI and CLI downloads persist verified public
metadata in `~/.cbtorrent/metadata` (a custom GUI session uses its own parent
directory). The cache holds at most 128 info dictionaries and 64 MiB, evicting
oldest writes first. Every read verifies the raw info hash and validates the
manifest again. Only the current magnet supplies trackers and explicit peers;
discovery addresses are never cached. Disk work runs outside the event loop;
cancellation drains an in-progress cache operation before returning. Atomic
publication and a nonblocking process lock prevent partial reads and competing
writers. Failed or corrupt cache entries fall back to normal metadata discovery.
CLI options `--metadata-cache-dir DIR` and `--no-metadata-cache` select or disable
the cache. Python APIs opt in with `metadata_cache=MetadataCache(path)`.
A complete `.part` can resume without metadata peers; saved payload is still
rehash-verified. Private magnets are rejected: use the original `.torrent`.
The private flag is unknown before metadata arrives, so a magnet can already
have caused discovery queries. Metadata discovery never announces to DHT.
V2-only magnets, web-seed URL fetching, and OS magnet-handler registration are
not implemented. Tests use local peers, trackers, and DHT nodes. Independent-client
coverage uses the isolated qBittorrent harness below; public swarms remain unverified.

Magnet reports add a `metadata` object with that stage's time, CPU, TCP bytes,
tracker/DHT counters, failures, verified metadata size, and bounded error list.
`metadata.cache_hit` indicates a verified disk hit; `cache_errors` records at most
two short cache failure messages. Cache hits have zero metadata network traffic.
Metadata time and CPU include cache lookup, validation, and publication.
Top-level byte/CPU counters retain their payload-session meaning; add corresponding
metadata counters for whole-run costs. Metadata TCP traffic is entirely protocol
overhead, never payload or ML training data. `completion_seconds` and
`elapsed_seconds` include both stages for magnets; the lookup's tracker
"stopped" announces overlap the payload stage and are no longer counted before
it (they still finish before `download_magnet` returns);
`payload_completion_seconds` preserves the existing payload completion measurement.
Failed resolution reports `complete: false`, null completion time, and metadata
failures. Existing `.torrent` report definitions are unchanged. The `metadata`
object also counts `metadata_peers_dialed`, `metadata_peers_ready` (BEP 9
negotiated), `metadata_contributors` (peers whose blocks formed the verified
dictionary), `metadata_duplicate_blocks` (copies that arrived after another
peer's), `metadata_rejects`, `metadata_hash_failures` (failed assembly rounds),
and `metadata_banned`.

`benchmarks/run_magnet.py` measures time to verified metadata and to the first
verified payload piece on loopback swarms with slow, unresponsive, stalled,
rejecting, lying, and non-BEP 9 peers listed before real seeders. Each trial is
a fresh subprocess importing a chosen checkout, so two implementations run in
a randomized interleaved order on identical fixtures:

```bash
python benchmarks/run_magnet.py --trials 5 --variant before=../old-checkout \
    --variant after=. --report benchmarks/my-magnet-run.json
```

`benchmarks/magnet-startup-20261201.json` (Linux, Python 3.14, `CBTORRENT_NATIVE=off`,
5 trials per variant and scenario, 80 runs, 0 failures; 4-block / 48 KiB (49,497-byte) info
dictionary, 640 KiB payload; "before" is `improvements` at aefdc4b; "after" is this
change, recorded before commit as `+uncommitted`). Medians in seconds from the
`download_magnet` call:

| Scenario (dial order) | Metadata before | after | First verified piece before | after |
| --- | ---: | ---: | ---: | ---: |
| 3 seeds | 0.059 | 0.014 | 0.120 | 0.048 |
| 5 unresponsive, then seed | 10.025 | 0.018 | 10.064 | 0.055 |
| 3 slow (0.75 s/block), then seed | 3.043 | 0.113 | 3.091 | 0.149 |
| 3 stalled (never answer), then seed | 10.026 | 0.115 | 10.072 | 0.156 |
| 4 without BEP 10, then seed | 0.021 | 0.021 | 0.071 | 0.074 |
| 3 rejecting, then seed | 0.020 | 0.023 | 0.062 | 0.072 |
| 2 lying, then 2 seeds | 0.021 | 0.023 | 0.070 | 0.071 |
| 8 mixed | 3.027 | 0.126 | 3.073 | 0.178 |

The gains come from the scenarios where the old code waited on one bad peer
per worker (up to the 10 s peer timeout). Where bad peers fail fast, both
versions are within about 10 ms. Metadata bytes received (median): 66,547 versus
149,514 with 3 seeds (the old code fetched the whole dictionary from every
worker in parallel), and under 0.5% more in the mixed case (99,863 → 100,299;
more peers handshaken, no duplicate blocks). A rerun on the committed code,
`benchmarks/magnet-startup-20261201-confirm.json` (seed 20261202, "before"
`improvements` at 47d51e2, "after" 318e8f2; 5 trials each, 80 runs, 0 failures),
reproduces this: first verified piece 10.057 → 0.057 s (unresponsive), 3.081 →
0.150 s (slow), 10.061 → 0.152 s (stalled), 3.059 → 0.160 s (mixed), 0.089 →
0.055 s (3 seeds), and within 2 ms in the other three scenarios. These
are accelerated loopback fixtures, not evidence about public swarms.

### Multi-file directories

`create` accepts a directory and streams its files in sorted relative-path order.
Pieces can span files; zero-length files are included. Empty directories are not
represented in v1 metainfo, and a source directory must contain at least one file.

```sh
python -m cbtorrent create my-folder --output folder.torrent
python -m cbtorrent inspect folder.torrent
python -m cbtorrent download folder.torrent --output downloads/my-folder --progress
python -m cbtorrent seed folder.torrent --file downloads/my-folder
```

For a multi-file torrent, `--output` is the new directory containing the manifest
paths, and `seed --file` points directly to that directory. `inspect` lists each
file's path, length, and byte offset. The GUI downloads every file by default to
`downloads/<torrent-name>` and shows the file count in the selected torrent's
heading. Per-file selection is not implemented.

Downloads use a single `<output>.part` spool for the concatenated payload.
Resume rehashes its pieces, including pieces crossing file boundaries. At
completion, verified data is copied to a private staging directory, then linked
into an exclusively created destination directory. Existing destinations,
including empty directories, are refused. This requires hard-link support and
roughly twice the payload size in free disk space during publication. Copying
and linking yield between chunks/files so cancellation can clean up normally.

Publication of an entire directory is not atomic. A normal failure or cancellation
removes entries created by that attempt and retains the verified spool. A process
crash or power loss during publication can leave an incomplete destination or
staging directory. Move that destination aside before resuming from `.part`;
the client never merges into or overwrites an existing directory.

Manifest paths must be relative UTF-8 components. Traversal, separators within
components, Windows device names, and duplicate, case/Unicode-equivalent or
file/directory-conflicting targets are rejected. Multi-file sources and payload
paths refuse symlinks and Windows reparse points. Limits are 10,000 files,
64 components per path, 16 MiB metainfo, and the existing 16 MiB piece cap.
Local payloads must not be modified by another process while creating, downloading,
publishing, or seeding. Seeding validates all file lengths and piece hashes before
advertising availability, using at most one open payload file at a time.

### Create, inspect, seed

```bash
python -m cbtorrent create sample.bin --output sample.torrent --tracker https://tracker.example/announce
python -m cbtorrent inspect sample.torrent
python -m cbtorrent seed sample.torrent --file sample.bin --port 6881
```

`--piece-length auto` picks the smallest power of two of at least 256 KiB that
gives at most about 2000 pieces (capped at 16 MiB): 256 KiB up to 500 MiB, so it
matches the fixed default there, and 4 MiB for 4 GiB. Without the flag the piece
length stays 256 KiB.

`create` hashes pieces in parallel. Work is split into chunks of whole pieces
(about 8 MiB each), and each worker reads its chunk with large positional reads
that cross file boundaries. With the native core, Zig workers use SHA-NI. Without
it, a thread pool hashes `memoryview` slices with `hashlib`, which releases the
GIL. There are at most 8 workers, so peak memory is about 64 MiB of buffers
(more with pieces over 8 MiB). Workers reopen every file below the source root
with `O_NOFOLLOW` on each path component. They also check that the file is still
regular and that its size has not changed since the walk. The output is
byte-identical to the old sequential code, which is kept in
`tests/legacy_create.py` for comparison.

Measured with `benchmarks/run_create_throughput.py` on a 16-thread x86-64 machine
with SHA-NI, using btrfs on NVMe. Each arm ran in a fresh process, 5 interleaved
trials per cell, 0 failures, and every `.torrent` was identical
([report](benchmarks/create-throughput-20261201.json)). Times are wall-clock
medians:

| Payload | Piece | Cache | Before | Python pool | Native |
| --- | --- | --- | --- | --- | --- |
| 1 file, 2 GiB | 256 KiB | warm | 1.53 s | 0.55 s (2.8x) | 0.37 s (4.2x) |
| 1 file, 2 GiB | 4 MiB | warm | 1.44 s | 0.47 s (3.1x) | 0.35 s (4.2x) |
| 1 file, 2 GiB | 256 KiB | cold | 3.09 s | 1.02 s (3.0x) | 0.88 s (3.5x) |
| 1 file, 2 GiB | 4 MiB | cold | 3.00 s | 1.03 s (2.9x) | 0.91 s (3.3x) |
| 6000 files, 522 MiB | 256 KiB | warm | 2.80 s | 1.01 s (2.8x) | 0.80 s (3.5x) |
| 6000 files, 522 MiB | 4 MiB | warm | 3.78 s | 1.22 s (3.1x) | 0.77 s (4.9x) |
| 6000 files, 522 MiB | 256 KiB | cold | 4.92 s | 1.45 s (3.4x) | 1.16 s (4.2x) |
| 6000 files, 522 MiB | 4 MiB | cold | 6.00 s | 1.72 s (3.5x) | 1.33 s (4.5x) |

"Cold" means `posix_fadvise(DONTNEED)` was called on every payload file right
before timing. This is a best effort, not a root-level cache drop. Total CPU time
goes up, from 1.4–1.5 s to 2.7–2.8 s on the warm 2 GiB file, because more threads
are working at once. Peak RSS was 92–105 MiB, compared with 29–53 MiB before
([memory report](benchmarks/create-memory-20261201.json), 3 trials, warm, 1 GiB
file and the same tree). In the first report, `max_rss_kib` is wrong: Linux keeps
`ru_maxrss` across `exec`, so the column shows the benchmark parent's peak. The
script now records `peak_rss_kib` from `VmHWM`. These numbers come from one
machine's disk and page cache. Slower disks narrow the gap.

Local two-terminal smoke test: omit `--tracker` when creating, seed with
`--listen-host 127.0.0.1 --no-trackers --no-dht`, then download with
`--peer 127.0.0.1:6881 --no-trackers --no-dht` to a different output path. `seed` verifies the
complete file before serving and runs until Ctrl+C. A download exits when the file is
done; keep seeding with `seed` if you want to stay available.

### Verify a completed download

```bash
python -m cbtorrent verify sample.torrent --file sample.bin
python -m cbtorrent verify folder.torrent --file downloads/my-folder --json --report verify-run.json
```

`verify` hashes every piece of a finished file (or multi-file root directory)
against the torrent and changes nothing: it never creates, truncates, or writes
payload files. `--report` is an exclusive write of the same JSON that `--json`
prints, and its parent directory must already exist. `--progress` prints piece
counts to stderr (the native engine reports only start and end).

Each piece is *ok*, *bad* (all bytes present, SHA-1 differs), or *missing* (some
byte lies past the end of a short or absent file). The report lists piece runs
as inclusive `[first, last]` pairs, `bytes` totals per class, and each problem
file with its expected `length`, actual `size` (`null` when absent), a `status`
of `ok`, `missing`, or `size_mismatch`, and the bad/missing pieces it overlaps.
A bad piece that crosses a file boundary is listed under every file it touches.
`elapsed_seconds` covers the layout scan plus hashing; `mib_per_second` is
`bytes.hashed` (bytes of present pieces) over that time.

When the Zig core is active and every file exists, hashing runs on the native
store's multi-threaded rehash (`engine: "native"`); otherwise Python hashes the
pieces in order. Both give identical classifications. Payload paths follow the
download and seed rules: symlinks anywhere in the path and non-regular files are
refused. Exit codes: `0` complete and correct, `1` any bad or missing piece or a
file of the wrong size, `2` usage or I/O errors (including refused paths).

### DHT discovery

The CLI and desktop GUI enable DHT for public torrents, over IPv4 and IPv6. It discovers peers
by info hash and announces the verified-piece listener's **TCP** port, using
[BEP 5](https://www.bittorrent.org/beps/bep_0005.html) `get_peers` and
`announce_peer`. Trackers and explicit peers remain available when DHT fails.
New peers enter the same bounded scheduler and hash verification as tracker peers.

```bash
python -m cbtorrent download example.torrent --output downloads/example.bin --no-trackers
python -m cbtorrent seed example.torrent --file downloads/example.bin --no-trackers
```

Use `--no-dht` on `download`, `seed`, or `gui` to disable it. **`--no-trackers`
alone does not disable DHT.** `--dht-bootstrap HOST:PORT` is repeatable and replaces
all default bootstrap endpoints. Otherwise, the torrent's `nodes` contacts are
used when present, falling back to `dht.transmissionbt.com:6881`,
`router.bittorrent.com:6881`, `router.utorrent.com:6881`, and
`dht.libtorrent.org:25401`, resolved in parallel. `create --node HOST:PORT` embeds an explicit bootstrap
contact without adding built-in public routers to generated torrents.
The Python `download()` API preserves its prior DHT behavior: opt in with
`use_dht=True`; `dht_bootstrap=[]` disables bootstrap DNS entirely. Policy benchmarks
explicitly disable DHT and PEX, and DHT tests use only local UDP/TCP fixtures.

DHT starts alongside downloads and refreshes every five minutes, or after one
minute when the previous lookup found no peers. A download with
no usable peers waits for the initial lookup, bounded by the smaller of `--timeout`
and 15 seconds, then reports failure if none are usable. Existing transfers do not
wait for DHT. The node uses an ephemeral UDP port on `--listen-host`; announcements
use the separately bound TCP port. Both sockets close on completion or cancellation.
The default wildcard `--listen-host` runs two nodes: an IPv4 node (BEP 5) and an
IPv6 node ([BEP 32](https://www.bittorrent.org/beps/bep_0032.html)), each with its
own UDP socket, routing table, and lookup loop; the IPv6 node exchanges `nodes6`
contacts and 18-byte peer values and never mixes in IPv4 contacts. A specific
listen address runs only its own family's node. A family that cannot start (no
IPv6 on the host) records a setup error in `dht_errors` (prefixed `ipv6`) and the
other continues. The IPv6 node announces the local TCP port, since a NAT port
mapping only changes the IPv4 port. `--no-ipv6` turns IPv6 off everywhere (see
[IPv6](#ipv6)).

Replies must match both the transaction and source endpoint. Announces require a
secret, expiring token bound to the source IP and info hash. Sent packets are capped
at 1200 bytes and received datagrams at 2048, since replies from nodes holding many
peers can exceed 1200. Received KRPC dictionaries may use any key order (some
deployed clients do not sort keys); duplicate keys are still rejected, and metainfo
and other hashed data keep strict canonical decoding.

Lookups keep at most 64 unqueried referrals. A full shortlist exchanges its
farthest entry for a closer referral, so the lookup keeps converging toward the
info hash. Three responsive queries run in parallel; a query unanswered after one
second stops holding its slot (its late reply still counts), with at most 8
overlapping. A lookup sends at most 32 `get_peers` queries and collects 200 peers.
A bootstrap router whose reply names fewer than 4 distinct contacts (seen live: one
address under eight node IDs) is asked once more with BEP 5's `find_node` for our
own ID. A node has at most 8 pending requests,
256 routing contacts, and 128 stored info hashes with 50 peers each. Incoming query
replies are limited to 50 per second with a burst of 100. Routing contacts expire
after 15 minutes and announced peers after 30 minutes. Cancellation drains pending
queries; a lookup deadline retains any peers already discovered.

Metainfo with `info.private=1` never starts DHT or announces its hash through it,
as required by [BEP 27](https://www.bittorrent.org/beps/bep_0027.html). This does not
claim full private-tracker support: tracker-tier switching and tracker-only peer
provenance enforcement are still outside this implementation.

Reports add `dht_sent_bytes` and `dht_received_bytes` for UDP payload bytes, including
unmatched/malformed received datagrams; IP/UDP headers and DNS traffic are excluded.
`dht_requests` counts sent queries, `dht_failures` counts failed queries, DNS/bind
failures and whole-lookup deadline expirations (these can overlap), and `dht_peers`
counts unique peers per lookup, including peers already seen in previous lookups.
`dht_errors` holds at most 20 entries: setup failures, then up to 8 sample query
failures (`get_peers 203.0.113.5:6881: no reply within 2s`), bootstrap DNS failures,
and a summary of any lookup that found no peers or hit its deadline, with query and
reply counts and how many leading bits the closest replying node shares with the
info hash. Magnet metadata reports include the same `dht_errors` list. Existing `wire_*` and `protocol_overhead_bytes`
retain their peer-TCP-only meanings; DHT overhead is separate. Completion time
includes any initial wait for discovery.

### Peer exchange

Public downloads negotiate BEP 11 `ut_pex` after the torrent metadata is verified.
A connected peer can suggest other IPv4/IPv6 endpoints; these enter the same
scheduler, connection/retry limits, and piece hash checks. `--no-pex` disables
it for headless downloads. Private torrents never advertise, consume, or send PEX.
Magnet metadata lookup does not use PEX before the private flag is known.

Hints are untrusted: at most 25 candidates per source IP, 100 PEX candidates per
download, 32 source records, and 200 total candidates. PEX accepts only one port
per suggested IP across sources. Invalid/unroutable contacts are ignored; a public
source cannot redirect the client into a private/local network. Messages are
capped at 4 KiB, with 200 initial or 50 subsequent additions/drops. Incoming
traffic has a two-message burst allowance, refilling once per minute.

Outgoing updates batch fully handshaken outbound connections and their drops,
at most once per minute and 50 additions/drops per message. Incoming clients'
ephemeral source ports are never propagated as listening ports. Standalone
seeders do not initiate outbound connections or provide a PEX discovery engine.
A remote `dropped` hint never closes our connection or removes a tracker peer.

Reports add `pex_messages_sent`, `pex_messages_received`, `pex_sent_bytes`,
`pex_received_bytes`, and `pex_peers` (newly admitted candidates). PEX byte counts
include TCP message framing and malformed PEX frames, but exclude negotiation.
They are subsets of `wire_*` and existing protocol overhead; do not add them again
when calculating total traffic. Policy benchmarks disable PEX and DHT. Their code
fingerprint now also covers PEX, extension negotiation, and metric definitions.

### Local Service Discovery

BEP 14 LSD finds peers on the same LAN without a tracker or DHT. Each public
download announces `BT-SEARCH * HTTP/1.1` with `Host`, `Port` (our local listen
port, never a router-mapped one), one `Infohash`, and a random `cookie` to the
multicast group `239.192.152.143:6771` (IPv4, TTL 1) and best effort to
`[ff15::efc0:988f]:6771` (IPv6, hop limit 1). It announces at start and then every
5 minutes, never more than once per minute. A matching announce from another host
adds the candidate (datagram source IP, announced `Port`) with source `lsd` to the
same bounded candidate list, retry limits, and piece hash checks as other sources.

The CLI `download`, `seed`, and `gui` enable LSD for public torrents (`--no-lsd`
disables it); the Python `download()` API defaults to `use_lsd=False`. Private
torrents never send or accept LSD. When the listen host is a specific IPv4 address
the group is joined on that interface; otherwise the OS default.

Announces are untrusted: datagrams over 1400 bytes, more than 16 header lines,
lines over 200 bytes, missing or duplicate `Host`/`Port`, non-hex or more than 8
info hashes, or any body are rejected. Our own cookie and foreign info hashes are
ignored. Each source IP may be admitted at most 4 times per minute (256 tracked
sources); at most 200 distinct LSD peers per session. Link-local IPv6 sources are
skipped because they carry no usable scope. If only LSD can find peers, the
download waits up to 3 s for an announce before reporting that no peers remain.

Reports add `lsd_announces`, `lsd_sent_bytes`, `lsd_received_bytes` (all
datagrams read from the group socket, including rejected ones), `lsd_rejected`
(malformed, unroutable, or rate-limited announces), `lsd_failures` (IPv4 group
setup failures), `lsd_peers` (newly admitted candidates), and an `lsd_errors`
list. LSD bytes are UDP and are not part of `wire_*` or `protocol_overhead_bytes`.

### Port mapping

Peers behind a home router can only connect to us if the router forwards our
listen port. `download`, `seed`, and the GUI ask the router to do that, in the
background, so the download never waits for it: first NAT-PMP (RFC 6886) to the
default gateway, then UPnP IGD (SSDP search on the adapter that faces the
gateway, then `AddPortMapping` for TCP). The mapping is renewed at half its
lease and removed on exit. If the router grants a different external port,
later tracker and DHT announces use it. Only private-network gateways are
contacted, every step has a deadline and a 64 KiB response limit, and gateway
XML that declares a DTD is rejected. Use `--no-port-mapping` to turn it off.
Listeners bound to loopback are never mapped, and the `download()` API defaults
to off.

Reports add `port_mapping` (`mapped`, `method`, `internal_port`, `external_port`,
`lifetime`, and error samples, never an IP address) and `incoming_peers` (inbound
connections that completed a handshake).

Many routers ship with UPnP and NAT-PMP turned off. Then `port_mapping.errors`
says that no gateway answered. Either turn on UPnP in the router, or pick a fixed
port with `--port`, forward that TCP port to this computer by hand, and allow it
through the OS firewall. On Windows the firewall may also block inbound
connections to Python even when the router forwards them.

## Peer policies

| Name | Role |
| --- | --- |
| `heuristic` | **Default.** Explore unseen peers, then prefer verified bytes per second with failure penalties. |
| `bandit` | Opt-in UCB1-style bandit on goodput and byte efficiency. Not a trained contextual model. |
| `adaptive` | Opt-in EWLS service-time model with limited late exploration and optional tail deferral. |
| `optimistic` | Opt-in adaptive variant with more optimistic exploration. |
| `recovery` | Opt-in revisits of overlooked peers under a byte budget; can help or hurt. |
| `timed` | Opt-in recovery plus a predicted time allowance for revisits. |
| `learned` | Opt-in streaming with online-learned slot count, per-peer request windows, and peer ranking. See below. |
| `neural` | Opt-in `FlowNet` streaming: online physics-anchored residual MLP + Bayesian uncertainty, BDP/Kleinrock window control, and Pandora's Box connection-cap exploration. See below. |

All policies use one protocol engine, one piece scheduler, and the same connection caps.
`learned` and `neural` also use continuous cross-piece streaming; the others do not.
Malformed traffic and single-source hash failures disqualify a peer for that run.
Chokes, disconnects, and timeouts get at most two reconnects per address, with
exponential backoff starting at 0.5 seconds (capped at 30 seconds). Successful
pieces do not reset that failure budget. Other eligible peers continue during
backoff. Policy state is scoped to the download. Experiment plans, ablations, and acceptance gates:
[ML experiment](benchmarks/ML_EXPERIMENT.md),
[recovery experiment](benchmarks/RECOVERY_EXPERIMENT.md),
[time-budget experiment](benchmarks/TIME_BUDGET_EXPERIMENT.md).

Paired local TCP comparison:

```bash
python -m cbtorrent benchmark --trials 5 --size-mib 1 --seed 2026 --report benchmarks/comparison.json
```

These fixtures are regression and research tools. They do not model real congestion, NAT,
public churn, or disk contention. Do not treat a localhost win as a public-swarm claim.

### Learned streaming policy

The default engine runs 4 transfer slots. Each slot fetches one piece with 8
requests in flight, so a connection's request queue empties at the end of every
piece and waits a round trip for the next. `--policy learned` changes three things,
all learned during the download from its own verified data:

- **Streaming.** A slot keeps its connection busy across pieces
  (`Peer.download_stream`). It claims the next piece once every block in hand has
  been requested, so new requests overlap the last replies. At most 3 pieces are
  held per connection. Each piece is hash-checked and committed exactly as before.
- **Request window per peer.** The EWMA of each peer's delivery rate sets its window
  to cover 1.5 seconds of data (4–64 blocks).
- **Slot count.** Hill climbing on goodput, counted per block: start at 8 slots,
  try twice as many for a 2-second epoch, keep them only if goodput rose 5%, never
  more than 14 or `--max-connections`.

Peer choice: unknown peers get one exploration piece while plenty of work remains,
then slots go to the fastest learned peers. The policy can also end a stream:
- **Before a new claim:** it stops when the peer would finish one more piece well
  after everything else, or when all slots are busy and an idle peer is more than
  2× faster.
- **Mid-piece (abandon):** it ends a stream whose piece would finish more than 3×
  after all remaining work, or that is more than 4× slower than an idle peer while
  the slots are full. The unfinished piece returns to the pool and its partial
  blocks count as `wasted_payload_bytes`. An abandon is not a peer failure, but the
  session is closed because cancelled blocks may still arrive.

`policy_diagnostics` reports slots, epochs, abandons, tail stops, rotations, and the
median window. Simulated swarm check with pipelined delay (`benchmarks/run_swarm_sim.py`,
which adds `SeedServer(delay=...)`): [learned experiment](benchmarks/LEARNED_EXPERIMENT.md).

### Neural streaming policy (`FlowNet`)

`flownet` (`FlowNetPolicy` in `cbtorrent/neural.py`) is the default and sole peer
policy in the engine. It runs an online neural transfer controller on top of the
same verified streaming engine (with optional SIMD acceleration in
`native/src/flownet.zig`):

- **Block-level RTT/bandwidth deconvolution:** `Peer.download_stream` measures
  each block's request-to-reply RTT and feeds rolling inter-block windows that
  cancel initial propagation delay, identifying true drain bandwidth within a
  few blocks.
- **Wide-and-deep three-head MLP (`OnlineFlowNet`):** A `12→8→21` residual MLP
  (`phi = [1, x, tanh(W1 x + b1)]`) with heteroscedastic weighted Bayesian RLS
  (prior-anchored Kalman forgetting) and mini-batch replay Adam predicts log-rate
  residuals and epistemic uncertainty across all peers. A second head tunes BDP
  headroom on Kleinrock's power objective, and a third logistic head predicts
  stall/choke hazard and down-ranks flaky peers before they stall. Both linear
  heads (`w_win`, `w_hazard`) are mirrored in `NativeFlowNet` so predicts skip
  FFI entirely. The residual head initializes at zero and trains **only on
  verified windows** (`>= 0.15 s` to average out overlapping completions).
- **BDP windowing, dynamic `max_pieces`, & Tier 3A scheduling:** Sizes each
  peer's pipeline up to `256` blocks (clamped to peer `reqq`), gates upward
  `probe_window` doubling on actual window utilization (`last_inflight >= 0.65 *
  prev`), allows up to `16` in-flight pieces on proven high-BDP peers while
  capping unproven/slow/tail streams to `1`, prefers extent-aligned contiguous
  runs for healthy peers, and splits stalled large pieces (`>= 512 KiB`)
  mid-download.
- **Home-router safety & RFC 8382 SBD:** Separates synchronized shared-link
  bufferbloat from isolated remote peer stalls; backs `congestion_scale` down to
  `0.35`, trims slots, drops half-open dial concurrency to `2`, and clears
  `probe_window` under shared queueing, then recovers at `+0.10/epoch` once
  queues clear (`+0.05` when correlation is still borderline).
- **Adaptive dialing, discovery bandit, & predictive endgame:** Learns an
  adaptive TCP connect timeout, paces WAN dials via `DialPacer` (`10/s`, burst
  `4`), ranks candidates with an O(1) `(source, IP family)` UCB bandit, evicts
  bottom-tier peers via Empirical Bayes log-normal option pricing, and races
  slow tail owners early when `owner_eta > max(0.12, 2.0 * helper_eta)` (or
  `o_hazard > 0.30` and `owner_eta > 1.25 * helper_eta`).
- **Tail silence watchdog:** When every remaining piece is claimed and healthy
  peers are available, a silent stream is cleanly cancelled and handed over in
  `1.5–4.0 s` instead of waiting out the full 15 s socket I/O timeout.

Historical comparisons against removed policies (`heuristic`, `adaptive`,
`wide-static`, `learned`) remain in [neural experiment](benchmarks/NEURAL_EXPERIMENT.md).
Recent live Debian 13.8.0 netinst ISO runs are in
[`benchmarks/live-debian-after-flush-fix-20261228.json`](benchmarks/live-debian-after-flush-fix-20261228.json).

### Connection dial-ahead

Public swarms list many addresses that never answer. Connection setup therefore
runs ahead of transfers instead of inside the `--concurrency` piece slots: up to 8
half-open attempts (TCP connect or handshake) at once, in candidate order. A
connected peer waiting for its first unchoke no longer counts as half-open, so it
does not block new attempts; all connections stay within `--max-connections`.
Whenever connected, unchoked peers with wanted pieces exist, the policy chooses
among only those. Otherwise slots wait for pending attempts, falling back to
connecting inside a transfer only when no attempt is pending.

A failed attempt is recorded like a failed first transfer: a failure observation,
retry backoff, and an entry in `peer_errors`. A successful attempt adds no
observation, so policies still treat the peer as unexplored. The policy did not
choose these attempts, so `attempt_finished` is not called for them.

Measurement change: for a peer connected ahead of time, its first observation's
`seconds` and `wire_bytes` exclude connection setup (TCP connect, handshake,
bitfield, unchoke wait). Those bytes still count in report-level `wire_*` and
`protocol_overhead_bytes`, and `connections` still counts every attempt. Local
policy benchmarks connect instantly, so dial-ahead saves nothing there. Paired runs
(`benchmarks/dial-ahead-*.json`, 3 trials each) kept every success, byte count, and
connection count, with the `uniform` scenario up to 2% (about 25 ms) slower.

### Peer recovery and endgame

Recovery and endgame apply to all policies and GUI/magnet downloads. Headless
downloads can set `--peer-retries 0` to fail fast or `--no-endgame` for an ablation.
`--retry-delay`, `--endgame-delay`, and `--endgame-budget` tune the bounded timers
and extra-request allowance. The defaults are two reconnects, 0.5-second initial
backoff, one second without block progress, and 128 KiB of reserved helper requests.

Endgame starts only when every remaining piece is claimed and the tail contains
at most `concurrency` pieces. A helper requests only blocks still missing from
the existing assembly. There are at most two owners per piece, one additional
transfer slot beyond normal concurrency, and no exception to `max_connections`.
Reservations conservatively include failed helper setup; total helper-request
bytes cannot exceed the allowance. Cancels are sent as blocks arrive and when
attempts stop. Raced connections close before reuse so late responses cannot
contaminate the next piece. The piece is hash-verified and committed exactly once.

A mixed-source hash failure cannot identify its bad contributor. The assembly is
discarded and that piece is retried without endgame to identify corruption safely.
Raced assemblies are excluded from bandit reward and service-model updates;
per-peer times, traffic, and actual failures still count. Overall verified bytes
remain correct, but per-peer credited bytes omit these assemblies.

Reports add `peer_retries` (post-failure connection attempts), `peers_banned`
(permanent protocol/corruption exclusions), `endgame_transfers`,
`endgame_requested_bytes` (helper requests), `endgame_duplicate_bytes` (received
blocks already present in a raced assembly), `endgame_verified_bytes` (committed
raced assemblies), and `cancel_requests` (sent cancel messages). Existing wire,
payload, waste, and completion definitions remain unchanged. Bytes still in a
remote queue or unread socket buffer are outside application-level counters.

Each `peer_errors` entry (the first 30 failures) names the phase that failed:
`connect`, `handshake`, `unchoke` (connected but not yet unchoked with a bitfield),
`wait` (no wanted piece yet), `piece N`, `verify` (hash check), or `have`. Timeouts
state their limit: `--timeout` for one connect/read/write, or `--piece-timeout` for
the whole attempt. Messages are never empty. `peer_failure_phases` counts every
failure by phase, so `connect` separates unreachable addresses from slow or
choking peers even after the sample list is full.

On Windows, a peer that resets a socket we are already closing (WinError 10054)
used to print an asyncio traceback. Downloads and `seed` now filter just that
teardown callback on their event loop. The failure itself is still recorded, and
all other loop errors are still reported. Peers also stop writing to a connection
once it is closing, so asyncio no longer logs `socket.send() raised exception.`
after a drop, and `cancel_requests` counts only cancels actually written.

Run the paired engine ablation with accelerated local fixtures:

```bash
python benchmarks/run_resilience.py --trials 3 --report benchmarks/resilience-local.json
```

It retains failed attempts and compares both modes using the same engine and
heuristic, with randomized mode order. The fixtures cover a stable peer, a
temporary disconnect, a stalled final block, and an unrecoverable disconnect.
This isolates protocol scheduling improvements from ML policy comparisons.

## Independent-client tests

CI also runs nine transfers against qBittorrent on loopback TCP: single files and
directories, `.torrent` and magnet inputs in both directions, and an interrupted
directory magnet download resumed from rehashed pieces. Every completed payload is
checked against the original paths/bytes and rehashed from disk. Windows qBittorrent
5.1.0 with libtorrent 1.2.20 passed all nine locally; Linux qBittorrent 4.6.3 with
libtorrent 2.0.10 passed all nine in CI. This covers basic interoperability,
not public-swarm performance, tracker/DHT interoperability, or every client version.

To repeat it from the repository root, install qBittorrent 4.6+ or 5.x separately:

```bash
python -m integration.qbittorrent --binary /usr/bin/qbittorrent-nox --report benchmarks/qbittorrent-local.json
```

On Windows use `--binary "C:\Program Files\qBittorrent\qbittorrent.exe"`.
The harness launches its own hidden process with a disposable profile, disables
trackers, DHT, PEX, LSD, NAT mapping, and update checks, and never attaches to your
personal session. qBittorrent is only a test dependency. Each case has a deadline;
failure reports include diagnostics, and the owned process/profile are cleaned up.
Use a new report filename each run. CI uploads the JSON report even on failure.
Add `--enable-pex` to repeat the nine cases and a tenth discovery case: qBittorrent
introduces a seed whose address cbtorrent was never given. Add `--extended-protocols`
to also verify bidirectional forced MSE/PE encryption (`Session\Encryption=1`),
BEP 29 uTP-only (`Session\BTProtocol=2`), and stacked MSE+uTP transfers (16 cases
total; verified 16/16 against qBittorrent v5.3.0 / libtorrent 2.1.2.0). The seed reveals its
verified pieces only after cbtorrent connects through that referral. This checks
actual PEX traffic and scheduler admission, not only extension negotiation. CI
runs both configurations with separate reports. The discovery case allows a
90-second PEX deadline because update intervals vary across clients.

Reports include client/library versions, expected cases, successes/failures,
elapsed case seconds, and cbtorrent's existing byte counters. Case seconds include
test orchestration and disk verification; they are not download benchmarks.
API startup, seed-readiness handshake probes, and qBittorrent resource use are
outside cbtorrent's transfer counters. Remote API byte statistics can lag completion.

## Live swarm comparison

`benchmarks/run_live.py` compares policies on real public swarms. It is a manual
experiment, not a CI test, and it uses trackers, DHT, PEX, LSD, and real peers. Only
use torrents you are allowed to download and share. Runs since LSD was added also
announce on the local LAN; LAN peers holding the same torrent can shorten
completion, so compare older reports with care or append `-- --no-lsd`.

```bash
python benchmarks/run_live.py --torrent debian.torrent --torrent arch.torrent \
  --policies heuristic,adaptive --rounds 3 --deadline 1800 --report benchmarks/live-NEW.json
```

Each trial is a separate `cbtorrent download` process in a temporary directory
that is deleted afterwards, with a hard wall-clock deadline. Within each round
the policies run back to back in a seeded random order. The first policy listed
is the baseline: `paired_vs_baseline` divides each policy's completion time by
the baseline's in the same round and torrent, using only rounds where both
completed. Timeouts (`deadline`), non-zero exits (`failed`), and missing reports
are kept and counted, never dropped. Arguments after `--` go to `download`.

A swarm changes between trials, so interleaving reduces drift but does not remove
it. Results describe those swarms, from one network, at one time. Read the sample
size and failure counts before the medians. First results:
[live experiment](benchmarks/LIVE_EXPERIMENT.md).

`--native-modes off,require` runs each policy once per `CBTORRENT_NATIVE` mode
(variants `flownet@python`, `flownet@native`) and pairs them against the first.
The report then also has `paired_cpu_vs_baseline`, and each summary row has
`median_cpu_seconds` and `transport_totals`.

### IPv6

With the default wildcard `--listen-host` (`0.0.0.0` or `::`), cbtorrent is
dual-stack:

- the upload listener accepts on IPv4 and IPv6 at the same port;
- DHT runs an IPv4 and an IPv6 node (BEP 32, above);
- a tracker named by host name is announced to over IPv4 and IPv6 in parallel
  (BEP 7), since a tracker registers each announce's source address. Results
  are merged; once one family answers, the other gets 2 s more. A UDP announce
  over IPv6 is answered with 18-byte peers (BEP 15). An IP-literal tracker URL is
  announced to once, over its own family;
- IPv6 peers from trackers, DHT, and PEX are dialed like IPv4 ones. With the
  native core, IPv6 connections use the same Zig data plane.

IPv6 usually has no NAT, so peers can reach the listener without port mapping,
but a host firewall still has to admit them. uTP, port mapping, and the magnet
metadata stage's DHT remain IPv4-only. `--no-ipv6` (Python: `ipv6=False`) keeps
everything on IPv4 and drops discovered IPv6 peers (tracker, DHT, PEX and LSD); explicit `--peer` entries are
kept. `family_stats` in download reports splits outbound connections and wire
bytes by family (`ipv4`, `ipv6`, `name` for host names) and counts `candidates`,
the known peer addresses per family. `run_live.py --arm dual= --arm ipv4=--no-ipv6`
pairs dual-stack against IPv4-only on live swarms.

Measurement change: with IPv6 on, `dht_requests`, `dht_failures`, and `dht_peers`
sum both DHT nodes, and `tracker_response_bytes` sums both families' announces
(`tracker_requests` still counts one per announce), so these counters are not
comparable with IPv4-only reports from before this change.

Dual-stack vs IPv4-only on public swarms
([report](benchmarks/live-ipv6-vs-ipv4-20261201.json)): Debian and Arch netinst
ISOs, 4 rounds, FlowNet, native core, CLI defaults, one home Wi-Fi connection with
native IPv6. ufw drops unsolicited inbound, so every peer was outbound. All 16
downloads completed. Paired IPv4-only/dual-stack ratios over 8 pairs: completion
time median 1.00 (range 0.79–1.34), CPU median 0.94 (0.84–1.15), so dual-stack
used slightly more CPU (two DHT nodes, two announces) and was no faster. IPv6
carried 23% of connections and 24% of received bytes overall (0–53% per
download); one Arch dual-stack download found no IPv6 peers because its IPv6 DHT
lookup got no replies. Dual-stack trials exited 0.13–0.15 s after completion,
like IPv4-only ones. This is one network at one time; well-seeded ISOs are
bandwidth-bound here, so more peers did not mean faster downloads.

Download reports include `transport_stats`: outbound connections and their wire
bytes per transport (`tcp`, `tcp+mse`, `utp`, `utp+mse`), counted when each
connection closes (open ones at report time). MSE handshake bytes and incoming
connections are not included, so the transport sums can be slightly below
`wire_received_bytes`/`wire_sent_bytes`. `native_core` records whether the Zig
data plane was active.

Native core vs pure Python on public swarms
([report](benchmarks/live-native-vs-python-20261130.json)): Debian, Arch, and Kali
netinst ISOs, 3 rounds, FlowNet, CLI defaults, one home Wi-Fi connection with no
incoming peers. All 18 downloads completed. Paired native/Python ratios over 9
pairs: completion time median 1.11 (range 0.82–1.85), CPU median 0.98 (0.75–1.14).
Neither is distinguishable from swarm noise: these downloads were network-bound,
and their CPU (10–18 s per download, about 15 ms per MiB) went mostly to work
outside the data plane, not to framing or hashing. uTP carried no connections
and MSE carried at most 1.3% of bytes in any download.

### uTP throughput (loopback)

`benchmarks/run_utp_throughput.py` compares this checkout's BEP 29 uTP with
another checkout (`--baseline-root`) on one machine. Each run is a fresh seeder
process and a fresh downloader process with one connection; arms are interleaved
and rotated per trial, and each process runs from its own checkout (the report
records the imported `utp_module`). `cpu_seconds` is per process: the downloader
around `download()`, the seeder from listening until shutdown. Networks:
`clean` (direct loopback), `lossy` (a relay process drops each datagram with
probability `--loss` and delays it `--delay-ms` each way), and `reorder` (the
relay drops nothing and delays each datagram `--delay-ms` plus uniform
0..`--jitter-ms`). TCP runs on `clean` only, for context. uTP writers also expose
per-connection counters through `get_extra_info("utp_stats")` (packets, ACKs,
fast/timeout/spurious retransmits, SACKed packets, timeouts, cwnd, rto).

Batched receive with deferred ACKs, prebuilt frames, SACKed packets leaving the
window, one retransmission timer, and a RACK reordering window
([report](benchmarks/utp-paired-20261201.json); baseline `origin/improvements`
7cad528; 9 trials per arm, 0 failures, every output byte-identical; Python 3.14,
16 CPUs, `CBTORRENT_NATIVE=off`; median, with per-trial range):

| uTP arm | before | after | downloader CPU per MiB |
|---|---|---|---|
| clean, 64 MiB | 23.1 (17.4–25.6) MiB/s | 55.0 (45.8–58.5) MiB/s | 38.2 → 18.5 ms |
| lossy (1%, 5 ms), 16 MiB | 1.6 (1.5–1.9) MiB/s | 1.9 (1.7–1.9) MiB/s | 45.6 → 27.3 ms |
| reorder (5 ms + 0–4 ms), 16 MiB | 0.8 (0.8–0.8) MiB/s | 6.8 (6.1–7.3) MiB/s | 62.3 → 32.0 ms |

The new code was faster in 9/9 paired trials on clean and reorder, 8/9 on lossy.
TCP on the same machine: 127 MiB/s. At 1% loss, throughput is set by congestion control (one cwnd
halving per lossy window), not per-packet cost. Before, any 3 SACKs counted as a
loss, so reordering caused spurious resends and halvings. Loopback with an
artificial relay says nothing about public swarms; qBittorrent v5.3 uTP and
MSE-over-uTP interop still passes
([report](benchmarks/qbittorrent-utp-interop-20261201.json), 16/16 cases).

## Implemented

- Bounded bencoding; single-file and multi-file v1 metainfo; canonical info hashing
- TCP and BEP 29 uTP over IPv4 and IPv6, including a dual-stack socket (`cbtorrent/utp.py` and `native/src/utp.zig`, LEDBAT delay congestion control, SACK, RACK-style fast retransmit, batched UDP I/O, `--transport tcp|auto|utp`)
- Happy Eyeballs TCP/uTP racing with bounded speculative uTP budget (`MAX_CONCURRENT_UTP_RACES = 4`)
- MSE/PE protocol encryption (`cbtorrent/mse.py` + native RC4 cipher, 768-bit DH with bounded padding and deadlines, `--encryption off|auto|prefer|require`)
- Handshake, bitfield/have, BEP 6 Fast Extension (`HAVE_ALL`, `HAVE_NONE`, `SUGGEST_PIECE`, `REJECT_REQUEST`, `ALLOWED_FAST`), choke, pipelined 16 KiB requests, and reciprocity-aware Tit-for-Tat (`ChokeController`)
- BEP 55 NAT hole-punching (`cbtorrent/holepunch.py`, IPv4+IPv6 binary format, token-bucket rate-limited) in the downloader and opt-in `SeedServer(holepunch=True)` mediator (disabled for private torrents)
- Home-router safety guards: WAN `DialPacer` (`10/s`, burst `4`), adaptive half-open dial caps (`<=10` startup / `<=6` steady / `2` congested), paced DHT UDP queries (`12/s`, `4` inflight/family), automatic `local_only` guard skipping router port mapping & LSD on loopback
- Concurrent pieces, extent-aligned contiguous affinity for healthy peers, mid-download large-piece splitting (`>= 512 KiB`), RFC 8382 SBD bufferbloat detection, safe hash-verified resume, and direct sparse multi-file storage with instant O(1) directory publication
- Incoming upload listener during downloads; standalone seed server (TCP + optional uTP, MSE, and BEP 55 holepunch mediation)
- HTTP(S) and UDP trackers over IPv4 and IPv6 (BEP 7/15); explicit IPv4/IPv6 peers; dual-stack listener
- PCP (RFC 6887), NAT-PMP, and UPnP port mapping with lease refresh and delete-on-close
- Bounded IPv4 (BEP 5) and IPv6 (BEP 32) DHT discovery, announcements, KRPC query responses, and persistent routing-table cache
- Bounded IPv4/IPv6 peer exchange for verified public torrents; persistent 7-day peer bans (`~/.cbtorrent/bans.json`)
- Bounded BEP 14 Local Service Discovery (LAN multicast; `--no-lsd` to disable)
- Bounded pure-stdlib BEP 19 HTTP(S) WebSeeds (`url-list` range seeding with SSRF guard and SHA-1 verification; `--no-webseeds` to disable)
- V1 magnets, BEP 10 extension negotiation, hash-verified BEP 9 metadata exchange, and warm-peer handoff (`WarmPeer`)
- Hybrid (v1+v2, BEP 52) metainfo: the v2 file tree, piece layers and info hash are validated against the v1 layout, then the torrent downloads through its v1 pieces and swarm
- V2-only torrents (BEP 52): piece-aligned per-file layout, Merkle piece verification, padding that is never written to disk, and `btmh` magnets that fetch leaf hashes with BEP 52 hash requests
- JSON metrics, per-transport and per-family accounting, and per-peer observations
- Desktop GUI as the default launch path with multi-torrent queue and session persistence; headless subcommands for scripts and CI

Defaults for downloads: FlowNet starts at `12` slots and adapts up to `48` (bounded by
`--max-connections`, default `64`), with router-safe half-open dial caps (`<=10` start,
`<=6` steady, `2` congested), `8` initial pipelined requests per peer (FlowNet BDP-scales
up to `256`, clamped to peer `reqq`), `15 s` I/O timeout, `120 s` piece deadline, and
`2 MiB` endgame budget. Up to `500` peer candidates and the first `8` unique tracker
URLs (announced asynchronously in the background). Incoming clients use a separate cap
equal to `--max-connections`. Run `python -m cbtorrent download --help` for the full
flag list.

## Limits

Not present: IPv6 port mapping or firewall pinholes, and native Zig Merkle verification for v2-only torrents (v2-only runs use the Python store). Outbound connections participate in bounded Tit-for-Tat reciprocity (`ChokeController`, dynamic upload slots with `TCP_NOTSENT_LOWAT`, serving only hash-verified pieces and advertising `HAVE` only to peers missing that piece), alongside the incoming upload listener. CLI `download` and `seed` default to `--encryption auto` (plaintext first with automatic MSE/PE fallback) and `--transport auto` (TCP first with automatic BEP 29 uTP fallback), while Python APIs (`download()`, `SeedServer`) default to `encryption="off"` and `transport="tcp"` for deterministic tests. Permanent protocol bans persist for 7 days in `~/.cbtorrent/bans.json` (at most 1000 peers), while `flownet` optionally loads/saves non-identifying aggregate link priors (`--network-priors`, zero IPs/info-hashes/filenames) and applies RFC 8382 cross-peer bufferbloat control (`congestion_scale`). Piece SHA-1 verification and disk writes run on a background I/O worker pool off the event loop (with the native core: streaming incremental SHA-1 inside `PieceState`, async verify-and-write pool, 16 MiB LRU upload cache, and multi-threaded resume rehashing). Publication uses an exclusive hard link in the same directory when the filesystem supports it; otherwise the completed `.part` file remains. Local fixtures, qBittorrent interop, and live Linux ISO downloads are validated; broader public-swarm testing remains open work.

CLI and GUI runs persist confirmed public DHT routing contacts in
`~/.cbtorrent/dht_nodes.json` (at most 128 global contacts: up to 96 IPv4 and 32 IPv6, 24-hour TTL,
atomic replacement, `--no-dht-cache` to disable; Python APIs opt in with
`dht_cache=DhtCache(path)`). Stale caches fall back automatically to bootstrap
routers; private torrents never read or write the cache. Full bucket
refresh/replacement probing, BEP 42 node-ID hardening, and TCP
DHT `PORT` exchange are not implemented.

## Contributing

See [AGENTS.md](AGENTS.md) for architecture notes and shared-agent working rules.
Short technical explanations and learning exercises live in [PR notes](docs/PR_NOTES.md); release history is in the [changelog](CHANGELOG.md).
CI runs the unit suite and the installed CLI on Linux, Windows, and macOS (Python 3.11 and 3.13).
An additional Linux job checks local qBittorrent interoperability. A `native-core` job
builds the Zig library on Linux and Windows, runs `zig build test`, and runs the full suite
(plus qBittorrent interoperability on Linux and wheel verification on Windows) with
`CBTORRENT_NATIVE=require`.

Protocol references: [BEP 3](https://www.bittorrent.org/beps/bep_0003.html),
[BEP 5](https://www.bittorrent.org/beps/bep_0005.html),
[BEP 6](https://www.bittorrent.org/beps/bep_0006.html),
[BEP 9](https://www.bittorrent.org/beps/bep_0009.html),
[BEP 10](https://www.bittorrent.org/beps/bep_0010.html),
[BEP 14](https://www.bittorrent.org/beps/bep_0014.html),
[BEP 15](https://www.bittorrent.org/beps/bep_0015.html),
[BEP 19](https://www.bittorrent.org/beps/bep_0019.html),
[BEP 23](https://www.bittorrent.org/beps/bep_0023.html),
[BEP 29](https://www.bittorrent.org/beps/bep_0029.html),
[BEP 32](https://www.bittorrent.org/beps/bep_0032.html),
[BEP 52](https://www.bittorrent.org/beps/bep_0052.html),
[BEP 55](https://www.bittorrent.org/beps/bep_0055.html).
