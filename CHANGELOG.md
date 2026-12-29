# Changelog

Versions follow the `version` in `pyproject.toml`. Pull-request numbers link to
[docs/PR_NOTES.md](docs/PR_NOTES.md) where a short explanation exists. The project
is pre-1.0 and experimental: minor versions may change CLI flags and report formats.

## [Unreleased]

### Added

- Optional standard BEP 55 `ut_holepunch` mediation on `SeedServer`
  (`holepunch=False`, automatically disabled for private torrents), reusing
  `HolepunchSession` with full IPv4/IPv6 binary format parity to `client.py`
  (`83bcbd0`).

### Changed

- FlowNet control-loop tuning from live Debian 13.8.0 ISO testing: gated
  `probe_window` doubling on actual window utilization (`last_inflight >= 0.65 *
  prev`, `1e3cc27`), sped up `congestion_scale` recovery to `+0.10/epoch` once
  shared queueing clears (`ab71306`), and lowered the predictive endgame ETA
  floor to `0.12 s` / hazard `0.30` for fast 256 KiB tail pieces (`42077e4`).
- Performance optimizations cutting 64 MiB profiled native download CPU from
  `28.14` to `22.34 ms/MiB` (-20.6%) and function calls by 45.2%: replaced
  `ctypes` array slice copies in `NativeFlowNet` with `struct`+`memoryview`
  buffers and bound callables (`30cd952`), mirrored `w_win` and `w_hazard` in
  Python so predicts skip FFI (`1b3d2a6`), switched `untried.count()` to
  C-level set difference (`0909260`), trimmed redundant `log`/`max`/attribute
  lookups in `FlowNet._features` (`c15be75`), and pre-packed `HAVE` frames once
  per broadcast (`cc0008b`).
- Refreshed `README.md` for v2/BEP 52, BEP 55, Tier 3B native core (`ABI 16`),
  FlowNet defaults, and Linux/Windows/macOS CI (`8a1fdff`, `586626d`).

### Fixed

- Flushed leftover `reactorAutoStep` stats (`consumed_bytes`, `sent_bytes`, and
  `LinkState` block/byte counters) in `_download_pieces_native`'s `finally:`
  block, fixing negative `wasted_payload_bytes` (`-65536`) observed on a live
  Debian 13.8.0 ISO download (`e30db84`).
- Moved `_tk_root(self)` / `_require_display(self)` ahead of `import tkinter`
  in `tests/test_gui_icon.py` so headless environments without `libtk8.6.so`
  skip cleanly unless `CBTORRENT_REQUIRE_GUI_TESTS=1` (`0c1557e`).
- Isolated the `v2-magnets` download test from router port mapping, DHT, and
  LSD to satisfy `tests/test_router_safety.py` (`0109f44`).

## 0.5.0 - 2026-12-05

### Added

- V2 magnets (BEP 52): `xt=urn:btmh:` parsing, SHA-256 metadata verification,
  the v2 reserved-bit handshake, and core messages 21/22/23 (hash request,
  hashes, hash reject) with strict bounds. Seeders answer leaf and piece-layer
  requests with Merkle proofs from verified payload; a magnet fetches each
  file's leaf hashes in power-of-two ranges, verifies every range against the
  pieces root, rebuilds the piece layers, and only then hands the torrent to
  the downloader (#58).

- Tier 3B native core (`ABI 16`): dedicated Zig BEP 29 uTP engine
  (`native/src/utp.zig`) with SACK, RACK fast retransmit, LEDBAT congestion
  control, and batched UDP I/O (`epoll` + `recvmmsg`/`sendmmsg` on Linux,
  `WSAPoll` on Windows, `poll` on macOS/BSD); GIL-free steady-state upload
  serving (`Conn.reactorAutoServe`) on the reactor thread backed by the 16 MiB
  LRU upload cache; and Windows NTFS file preallocation (`cb_file_preallocate`
  via `SetFileInformationByHandle`) (#65).

- Tier 3A FlowNet scheduling: extent-aligned contiguous piece affinity for
  proven healthy peers, RFC 8382 cross-peer queuing-delay correlation for
  shared-bottleneck detection (separating synchronized local bufferbloat from
  uncorrelated remote peer stalls), and mid-download back-half splitting of
  stalled large pieces (`>= 512 KiB`) (#63).

- Tier 2 native data plane (`ABI 15`): streaming incremental SHA-1 inside
  `PieceState` (hashing contiguous 16 KiB blocks while hot in L1/L2 cache),
  a 16 MiB write-through LRU upload cache in `store.zig`, POSIX
  `posix_fallocate` preallocation, BDP-scaled async write queues, and GIL-free
  steady-state `Conn.reactorAutoStep` on the Zig reactor thread (#62).

- FlowNet v2 (`ABI 14`) and Tier 1 WAN speed features: wide-and-deep multi-task
  `OnlineFlowNet` (12-feature linear skip + 8 nonlinear hidden units,
  heteroscedastic prior-anchored RLS, 4-step replay buffer, multi-task
  hazard/window gradients), Happy Eyeballs TCP/uTP racing, reciprocity-aware
  dynamic upload slots with `TCP_NOTSENT_LOWAT`, magnet-to-download warm peer
  handoff (`WarmPeer`), FlowNet predictive endgame, and BEP 55 `ut_holepunch`
  (#60).

- V2-only torrents (BEP 52) from a metainfo file: files map into the piece
  address space with alignment gaps kept as non-written padding, piece hashes
  come from `piece layers` (or the Merkle root for files within one piece), and
  SHA-256 Merkle verification replaces SHA-1 for those pieces. The v2 info hash
  is truncated to 20 bytes for the wire and trackers, storage and seeding skip
  padding files, and the native store stays off for v2-only torrents until it
  can verify Merkle roots. V2 magnets still need the hash request extension
  (#57).

- Hybrid (v1+v2, BEP 52) metainfo support: `Torrent.from_bytes` accepts torrents
  carrying both `pieces` and a v2 `file tree`, validates the v2 tree (paths,
  Merkle roots, padding), `piece layers` and infohash against the v1 layout and
  piece alignment, and exposes `meta_version`, `hybrid` and `v2_info_hash`.
  Downloads still use the v1 pieces and swarm. `TorrentFile.padding` marks BEP 47
  padding files (#52).

- PCP (RFC 6887) port mapping: tried before NAT-PMP on port 5351, with the
  same lease refresh and delete-on-close as the other methods. Reports name
  `pcp` as the method. IPv6 pinholes are still not supported (#55).

- IPv6 uTP: the endpoint binds the requested family (dual-stack `::` by
  default when IPv6 is enabled), maps IPv4 peers onto a dual-stack socket, and
  keeps the plain IPv4 identity the rest of the client uses. Listener and
  downloader no longer force an IPv4-only uTP socket (#54).

- Persistent peer bans: permanent bans (corrupt pieces, protocol violations)
  are remembered for 7 days in `~/.cbtorrent/bans.json`, bounded to 1000 peers,
  written atomically, and shared by the CLI and GUI. Banned peers are never
  dialed, across restarts. Timeouts and ordinary network errors are not saved
  (#53).

- macOS coverage in the CI test matrix (Python 3.11 and 3.13) (#56).

### Fixed

- Home-router NAT exhaustion and bufferbloat overload: added WAN `DialPacer`
  (`10/sec`, burst `4`), adaptive `FlowNetPolicy.dial_concurrency` caps,
  bounded Happy Eyeballs speculative uTP races (`0.35 s` stagger, max `4`
  concurrent), paced WAN DHT UDP queries (`12/sec`, `4` in-flight per family),
  deeper FlowNet congestion backoff (`congestion_scale` down to `0.35`, paused
  upward window probing, trimmed upload slots), automatic `local_only` guard
  skipping UPnP/PCP/NAT-PMP and LAN LSD for loopback sessions, and AST-enforced
  router/WAN isolation across `tests/` and `benchmark.py` (#64).

## 0.4.1 - 2026-12-04

### Added

- Windows parity for the native data plane: the dedicated reactor thread now
  runs on Windows (`WSAPoll` over sockets, wake/control channels from loopback
  socket pairs), native create hashing uses the Win32 file walk and overlapped
  positional reads, and the async verify-and-write pool wakes Python through a
  socket pair registered with the event loop. `cb_store_async_start` and
  `cb_reactor_fd` return 64-bit handles (ABI 13).

## 0.4.0 - 2026-12-04

### Added

- Windows native data plane: `cbcore.dll` uses Winsock2 for socket I/O and
  overlapped Win32 file handles for positional storage I/O and resume rehash,
  with reparse-point and hard-link checks matching the POSIX path.
  `cbtorrent/native.py` bridges readiness onto the default
  `ProactorEventLoop` through `_SocketPoller`, and
  `python -m cbtorrent.native wheel --target windows` cross-builds
  `py3-none-win_amd64` / `py3-none-win_arm64` wheels with no third-party runtime
  DLLs. The reactor thread, native create hashing, and the async writer stay
  POSIX-only; Windows uses the per-socket poller, the Python hasher, and
  synchronous verify-and-write instead.
- Desktop GUI redesign: a queue list above a detail pane (dotted progress meter,
  Overview/Files/Peers/Details tabs), one contextual action button (Start, Pause,
  Retry, Check files), menu bar, right-click menu, and keyboard shortcuts.
  New in the GUI: Preferences (saved in `session.json`; command-line flags
  override them for one run), Create torrent, read-only Check files, Copy magnet
  link, magnet paste from the clipboard, add-dialog preview, light and dark
  appearance from the logo palette, and switching to another torrent while one
  downloads (#43).
- Parallel piece hashing for `create`. The native core gains `cb_create_hash`
  (ABI 5): Zig workers hash 8 MiB chunks with SHA-NI, opening paths with
  `O_NOFOLLOW` and rechecking file type and size. Without the native core, a
  `hashlib` thread pool does the same. The directory walk now uses one `lstat`
  per entry. Output is byte-identical to before. Medians: 2 GiB file 1.44–3.09 s
  → 0.35–0.91 s native (0.47–1.03 s Python); 6000-file tree 2.80–6.00 s →
  0.77–1.33 s native (1.01–1.72 s Python). Peak RSS is about 100 MiB
  (`benchmarks/create-throughput-20261201.json`, 5 trials, 0 failures).
  `create --piece-length auto` picks a power of two of at least 256 KiB with at
  most ~2000 pieces; the default stays 256 KiB (#37).

- `python -m cbtorrent verify TORRENT --file PATH [--json] [--report FILE] [--progress]`
  (`cbtorrent/verify.py`): read-only per-piece check of a completed single- or
  multi-file download. Reports ok/bad/missing pieces and bytes, the files holding
  bad or missing pieces, elapsed time and MiB/s. Uses the native parallel rehash
  when active, else Python. Exit 0 complete, 1 bad/missing, 2 usage/I/O error.

- BEP 14 Local Service Discovery (`cbtorrent/lsd.py`): public downloads and
  seeds announce on the LAN multicast group (`239.192.152.143:6771`, IPv6
  `[ff15::efc0:988f]:6771` best effort) at start and every 5 minutes, and admit
  matching announces as `lsd` candidates. Strict bounded parsing, cookie
  self-filtering, per-source admission limits, never for private torrents.
  CLI `--no-lsd` for `download`, `seed`, and `gui`; Python `download(use_lsd=False)`
  by default. Reports add `lsd_*` counters and `lsd_errors` (#35).

- Optional Zig data plane (`native/src/`, `build.zig`, `cbtorrent/native.py`):
  native TCP framing, request table, block assembly, CANCEL handling, uploads
  from disk, SHA-NI SHA-1, GIL-free verify-and-write, and multi-threaded resume
  rehash. Scheduling and the FlowNet policy stay in Python and unchanged; the pure-Python
  path remains (`CBTORRENT_NATIVE=off|auto|require`). Unthrottled loopback:
  +21–36% throughput with 64–256 KiB pieces and ~6x faster resume rehash
  (`benchmarks/run_native_throughput.py`, `benchmarks/native-throughput-20261130.json`).
  Benchmark reports add `native_core`; `code_sha256` also covers `native.py`
  and `storage.py` (#28).
- Native MSE/PE RC4 cipher (`native/src/rc4.zig`): encrypted loopback downloads
  went from 6 to 179 MiB/s (`benchmarks/native-rc4-throughput-20261130.json`);
  `run_native_throughput.py` gains `--encryption require` (#29).
- Native framing for MSE/PE connections: after the handshake on a native TCP
  connection the Zig core decrypts received bytes and encrypts queued bytes in
  place, so encrypted peers use the native framing/assembly pipeline (ABI 4).
  128 MiB encrypted loopback: 186 MiB/s at 0.87 s CPU vs 179 MiB/s at 0.89 s
  before (`benchmarks/native-mse-framing-20261201.json`; 3 trials, within noise).
  MSE over uTP keeps the Python wrappers (#33).
- IPv6 (dual-stack by default): BEP 32 IPv6 DHT node beside the IPv4 one,
  tracker announces over both families with merged results (BEP 7; 18-byte UDP
  peers over IPv6, BEP 15), and an upload listener on IPv4 and IPv6 at one port.
  `--no-ipv6` / `ipv6=False` restores IPv4-only, including for LSD-discovered peers. Download reports add
  `family_stats`; `run_live.py` gains `--arm NAME=ARGS` for paired argument sets
  and redacts bare IPv6 addresses. The DHT cache stores IPv6 contacts. Live
  Debian/Arch swarms, 4 rounds, 16/16 completed: IPv4-only/dual completion
  ratio median 1.00 (0.79–1.34, 8 pairs); IPv6 carried 24% of received bytes
  (`benchmarks/live-ipv6-vs-ipv4-20261201.json`; outbound peers only) (#34).
- Desktop window icon and README mark from the packaged catboy `cb` logo
  (`cbtorrent/assets`) (#27).
- BEP 10 `reqq` queue-depth negotiation (advertising `reqq=250`, parsing and
  clamping remote `reqq` in `extensions.py`/`wire.py`, and unlocking FlowNet
  pipelines up to `min(reqq, 256)` on high-BDP seedboxes while respecting
  smaller-queue peers), big-int bitmask bitfields (`available_mask`,
  `allowed_fast_mask`, `remaining_mask`, `claimed_mask` with C-speed
  `bytes.translate` BEP 3 decoding and O(1) LSB/MSB piece picking),
  zero-duplicate sub-piece reverse block stealing (`PieceBuffer.in_flight`
  co-downloading before endgame), cached `PieceBuffer` block templates, and
  throttled log-space EWMA updates in `PeerTelemetry.record_block()`.
- `benchmarks/run_live.py`: paired, interleaved policy comparison on public swarms,
  one process per trial with a hard deadline, keeping every failed attempt. First
  results in `benchmarks/LIVE_EXPERIMENT.md`: 12/12 Debian and Arch downloads
  completed; `adaptive` showed no gain over `heuristic` (median paired ratio 1.14
  over 6 pairs), and no peer uploaded from us in any trial (#23).
- Automatic port mapping for the listener (NAT-PMP, then UPnP IGD), on by default
  for `download`, `seed`, and the GUI; `--no-port-mapping` turns it off. Reports
  add `port_mapping` and `incoming_peers` (#24).
- `--policy learned`: streams pieces back to back on each connection, sizes each
  peer's request window from its measured rate, hill-climbs the slot count on
  goodput, and abandons slow streams near the end. Opt-in; `heuristic` stays the
  default. Live Debian and Arch: faster in 8 of 8 pairs (median time ratio 0.18);
  slower than heuristic in the sub-second `mixed` benchmark fixture. See
  `benchmarks/LEARNED_EXPERIMENT.md`. Adds `Peer.download_stream`,
  `SeedServer(delay=...)`, and `benchmarks/run_swarm_sim.py` (#25).
- `--policy neural` (`FlowNet`): opt-in pure-Python online residual MLP with
  Bayesian last-layer uncertainty (Sherman-Morrison RLS + Huber-Adam),
  block-level RTT/bandwidth deconvolution, Kleinrock-power BDP windowing (up to
  120 blocks), stall/choke hazard prediction, discovery-source UCB bandit,
  adaptive connect/unchoke timeouts, tail silence watchdog, and Pandora's Box
  connection-cap eviction. `heuristic` stays the default; `run_live.py` now
  retains `policy_diagnostics`. See `benchmarks/NEURAL_EXPERIMENT.md`.
- Offloaded piece SHA-1 verification, disk writes, and single-file `fsync`
  publication onto a single serialized background I/O thread in `Storage`
  (removing duplicate piece hashing from the event loop), plus a bounded
  persistent IPv4 DHT routing-table cache (`cbtorrent/dht_cache.py`,
  `~/.cbtorrent/dht_nodes.json`, `--no-dht-cache`) with automatic fallback to
  bootstrap routers when cached nodes go stale.
- Shared-bottleneck / bufferbloat controller in `NeuralPolicy` (detects
  correlated cross-peer RTT queuing inflation, backs off `congestion_scale`
  and slot expansion, and recovers once queuing clears), bounded outbound
  Tit-for-Tat reciprocity (`cbtorrent/titfortat.py`, `ChokeController`,
  zero-overhead `HAVE` offers only to peers lacking a piece, serving only
  verified blocks), and opt-in privacy-safe aggregate network priors
  (`cbtorrent/priors.py`, `--network-priors`, `--network-priors-path`).
- Active slow-peer eviction (`NeuralPolicy.evict_active` against top-quartile
  active speed), zero-copy push-based TCP wire layer (`_FastTcpProtocol`,
  `memoryview` direct slicing into `PieceBuffer.data`, zero-copy `bytearray`
  handoff, burst-draining of buffered `PIECE` frames, request-refill hysteresis,
  and backpressure-free `Peer.send()` fast path), O(1) rolling arrival-window
  byte accounting in `PeerTelemetry.record_block()`, and parallel GIL-releasing
  SHA-1 verification (`_hash_executor` 2-worker pool decoupled from the
  serialized disk-write worker in `Storage`). Paired local A/B runs vs the
  prior release reached 238.6 MiB/s median (`0.81×` wall, `0.84×` CPU) on
  256 MiB loopback and `0.91×` wall / `0.81×` CPU on 40 ms WAN-RTT pipelining.
- Eliminated post-completion tracker exit hangs (bounded 1.5 s `"completed"` /
  1.0 s `"stopped"` announces without double-sending), added `TCP_NODELAY` +
  256 KiB `SO_RCVBUF` on peer sockets, batched pipelined `REQUEST` frames into
  single `send()` calls, replaced per-frame `readexactly()` with a 128 KiB
  buffered frame reader in `Peer`, improved `DiscoveryBandit` source priors
  (precomputing <=8 bucket scores so tracker/PEX dial ahead of cold DHT), and
  added pure-stdlib BEP 19 HTTP(S) WebSeeds (`cbtorrent/webseed.py`,
  `Torrent.webseeds`, SSRF-safe by default, SHA-1 verified by `client.py`,
  `--no-webseeds`).
- Non-blocking async tracker startup (dialing begins as soon as the first
  tracker or DHT reply arrives instead of blocking on slow/dead trackers),
  gated `rank_dial_candidates` (only sorts when dial slots are open), faster
  cold-start ramp (`start_slots=32`, `--max-connections 64`, up to 40 initial
  half-open dials), and proactive final-piece endgame (`--endgame-budget 2 MiB`,
  0.25 s racing on the final 4 pieces). In paired live public-swarm races
  against stock `qBittorrent v5.3.0` (`libtorrent 2.1.2`), `cbtorrent` reached
  an overall median ratio of `0.993×` (faster median on all 3/3 Linux ISOs:
  Kali `0.997×`, Debian `0.990×`, Arch `0.931×` / 31.0 MiB/s peak).
- Speed & CPU hot-path fixes verified against real `qBittorrent v5.3.0`:
  eliminated O(pieces × peers) rarity scans via cached partial-peer rarity
  lookup, cached `max_pieces` in `Peer.download_stream`, rate-limited
  `_swarm_log_stats` to 4 Hz, fixed FlowNet's bufferbloat detector to subtract
  healthy pipelining serialization time before flagging queuing delay, made
  idle `UtpEndpoint` zero-CPU, restricted `auto` uTP/MSE fallbacks to real
  rejections/sparse swarms instead of dead TCP timeouts, and raised defaults to
  `--max-connections 48` / 500 peer candidates (cutting live time ratio vs
  qBittorrent v5.3.0 from 1.57× down to 1.048× across 6 paired public-swarm
  runs, beating qBittorrent 2/2 on Arch Linux at 25.5 MiB/s).
- Expanded `integration/qbittorrent.py` with `--extended-protocols` (and
  qBittorrent 5.3 JSON `torrents/add` response support) to verify bidirectional
  forced MSE/PE encryption, BEP 29 uTP, and stacked MSE+uTP against real
  `qBittorrent v5.3.0` (`libtorrent 2.1.2.0`): 16/16 passed; enabled in CI.
- BEP 6 Fast Extension (`HAVE_ALL`, `HAVE_NONE`, `SUGGEST_PIECE`,
  `REJECT_REQUEST`, `ALLOWED_FAST`) across `extensions.py`, `wire.py`,
  `seeder.py`, `client.py`, and `magnet.py` (enabling zero-bitfield seeds,
  choked `ALLOWED_FAST` downloads, and immediate failover on rejected blocks).
- Direct sparse multi-file storage in `cbtorrent/storage.py`: verified pieces
  write directly into sparse files inside `<output>.part/` through a bounded
  LRU file-descriptor cache (max 64 open FDs) and publish atomically in O(1)
  via `os.rename`, eliminating the 2× temporary disk space and final copy pass.
- Made FlowNet (`--policy flownet`, `FlowNetPolicy`) the default and sole peer
  policy across CLI, GUI, `download()`, and benchmarks, removing the earlier
  experimental policies (`heuristic`, `bandit`, `adaptive`, `optimistic`,
  `recovery`, `timed`, `learned`).
- Pure-stdlib MSE/PE protocol encryption (`cbtorrent/mse.py`, 768-bit DH + RC4
  with 1024-byte discard, bounded padding/sync limits, `--encryption
  off|auto|prefer|require`) and BEP 29 uTP transport (`cbtorrent/utp.py`,
  v1 framing, LEDBAT delay congestion control, SACK + fast/RTO retransmission,
  `--transport tcp|auto|utp`), integrated into both `download()` and
  `SeedServer` so encryption and uTP can be used independently or stacked.

### Changed

- GUI downloads now use the same engine defaults as `cbtorrent download`
  (encryption `auto`, transport `auto`, web seeds on, 64 connections, DHT
  routing cache); before, they silently ran unencrypted, TCP-only, and without
  web seeds. `gui --port`, `--max-connections`, and `--metadata-timeout` default
  to the saved preference instead of fixed values (#43).

- Parallel magnet metadata (`MetadataAssembler` in `cbtorrent/magnet.py`):
  BEP 9 blocks are split across up to 8 peers (was 3 peers, each fetching the
  whole dictionary alone) and sized from the first extension handshake.
  Rejected, dropped, or stalled blocks go to another peer, with at most 3 live copies.
  A failed SHA-1 bans a sole contributor; otherwise it marks contributors as
  suspects and tries again. Peers whose blocks differ from the verified dictionary
  are banned and left out of the payload download. Payload peers are handed off ranked by
  metadata reply speed, and tracker "stopped" announces overlap the payload.
  Loopback medians (`benchmarks/run_magnet.py`,
  `benchmarks/magnet-startup-20261201.json`, 5 trials, 0 failures): time to first
  verified piece 10.06 s → 0.055 s behind unresponsive peers, 3.09 → 0.15 s
  behind slow ones, 3.07 → 0.18 s in a mixed swarm; no-change scenarios within
  ±10 ms. Metadata reports add `metadata_peers_dialed`, `metadata_peers_ready`,
  `metadata_contributors`, `metadata_duplicate_blocks`, `metadata_rejects`,
  `metadata_hash_failures`, `metadata_banned`. A confirmation rerun on the
  committed code (`benchmarks/magnet-startup-20261201-confirm.json`, 5 trials,
  0 failures) reproduces the gains; its "after" medians are within 20 ms of these (#38).

- Faster BEP 29 uTP (`cbtorrent/utp.py`): on selector loops the endpoint drains up
  to 256 datagrams per wakeup and answers each batch with one deferred ACK;
  frames are built once and re-stamped on resend; SACKed packets leave the send
  window; one connection-level retransmission timer (go-back-N after a timeout,
  cwnd back to one packet); at most one cwnd halving per window of data; and a
  RACK-style (RFC 8985) reordering window plus tail-loss timer, so reordering
  smaller than an RTT is no longer treated as loss. Loopback, 9 paired trials per
  arm, 0 failures: 23.1 → 55.0 MiB/s clean, 1.6 → 1.9 MiB/s at 1% loss, 0.8 → 6.8
  MiB/s with jitter-induced reordering, about half the CPU per MiB
  (`benchmarks/utp-paired-20261201.json`). qBittorrent v5.3 interop 16/16.
  Writers expose `get_extra_info("utp_stats")`. New
  `benchmarks/run_utp_throughput.py` and `tests/test_utp.py` (#40).

- Lower downloader CPU per MiB with identical scheduling inputs: piece rarity is
  counted with bit-sliced big-int adders instead of per-bit loops, untried peers
  are tracked incrementally, tail availability shares equal frozensets, peer
  membership uses a set, and HAVE fan-out (downloader and `SeedServer.have`)
  writes directly and awaits only backpressured peers. Paired loopback medians:
  0.76–0.91x CPU in both modes, 0 of 80 runs failed
  (`benchmarks/download-cpu-20261201-final.json`, `benchmarks/profile_download.py`) (#39).

- Faster upload serving (#41). REQUEST bursts are answered from the connection's
  data callback: natively by `cb_conn_serve`, which reads through a verified-piece
  window cache in the store, and in Python by one joined write per burst. Only
  verified pieces are served, only to unchoked interested peers, with at most
  256 KiB of output queued. MSE/PE connections keep the per-request path, batched.
  Unthrottled loopback, 4 downloaders, 5 paired trials: plaintext seeding went
  from 255 to 391 MiB/s in Python and from 274 to 389 MiB/s natively, with about
  40% less seeder CPU per GiB. Encrypted arms are unchanged.
  Native ABI 5 → 6. New `benchmarks/run_upload_throughput.py`.

- Download reports add `transport_stats` (outbound connections and wire bytes per
  `tcp`, `tcp+mse`, `utp`, `utp+mse`) and `native_core`; `benchmarks/run_live.py`
  adds `--native-modes` to pair `CBTORRENT_NATIVE` modes, with median CPU,
  transport totals, and `paired_cpu_vs_baseline`. First live result: native and
  pure Python indistinguishable on public swarms; no uTP traffic
  (`benchmarks/live-native-vs-python-20261130.json`) (#32).
- Python TCP transport (`_FastTcpProtocol`, used when the native core is off and
  for MSE-encrypted connections) no longer sets `SO_RCVBUF`, so Linux keeps
  receive-window auto-tuning, and pauses reading at 4 MiB of unparsed data
  (was 1 MiB), resuming at 1 MiB (was 256 KiB). Worst-case buffering at the
  64-connection default rises from 64 MiB to 256 MiB. Not yet measured on
  high-latency links (#31).

### Fixed

- GUI: a missing `.torrent` file is no longer re-read from disk on every 250 ms
  refresh; status messages are no longer overwritten on the next refresh; a
  failed session save shows a message instead of a traceback; Esc no longer
  pauses the selected download; Remove asks before removing (#43).

- `uploaded_bytes` no longer loses increments when several connections upload at
  once. Native MSE seeds had under-reported uploads by up to about 65% (#41).

- A piece whose last owner was abandoned after another peer stole most of its
  blocks was discarded and could restart indefinitely. Partial buffers are now
  parked and resumed (as mixed-source/`raced`) by the next claim.
- Seed servers check queued-request duplicates and cancels in O(1).

## 0.3.1

Reliability fixes found by the first live (public-swarm) smoke test. Reports gain
a `peer_failure_phases` field, and a peer's first observation no longer includes
connection setup time (see Changed).

### Changed

- Connection attempts run ahead of transfer slots (up to 8 half-open), so
  unreachable addresses no longer stall downloads at startup. A peer's first
  observation now excludes its connection setup time; see README "Connection
  dial-ahead" (#21).

### Fixed

- `dht_errors` now samples failed queries, bootstrap DNS failures, and empty or
  expired lookups instead of staying empty (#20).
- Peer errors are never blank. Each names its phase and timeout limit, and the new
  `peer_failure_phases` report field counts all failures by phase (#20).
- Windows no longer prints a traceback when a peer resets a closing connection
  (WinError 10054), and dropped connections no longer trigger asyncio's
  `socket.send() raised exception.` warnings (#20).
- DHT lookups keep converging after the referral shortlist fills, accept replies
  up to 2048 bytes and with unsorted keys, stop dead nodes holding lookup slots, and
  recover from degenerate bootstrap replies with `find_node`. More default
  bootstrap routers are used, and an empty lookup is retried after one minute (#20).

## 0.3.0

Everything since the 0.2.0 baseline (the instrumented single-file client with the
heuristic and bandit policies). All results below are from local fixtures and a
local qBittorrent; public-swarm behaviour has not been measured.

### Added

- Opt-in peer policies `adaptive`, `optimistic`, `recovery`, and `timed`, each with a
  written experiment and held-out results in `benchmarks/`. `heuristic` stays the
  default (#1–#6).
- Desktop GUI with live progress snapshots, a multi-torrent queue, session
  persistence, and automatic advancement with start/stop/pause controls (#7, #9, #11).
- Complete GUI add, download-folder, retry, and open-folder workflows (#18).
- Bounded IPv4 DHT discovery and announcements (#10).
- Multi-file and nested-directory v1 torrents, including empty files, resume,
  seeding, and safe publication (#12).
- V1 magnet links with hash-verified BEP 9 metadata exchange over BEP 10 (#13), and a
  persistent verified-metadata cache for restart and offline resume (#17).
- Bounded BEP 11 peer exchange for public torrents (#16).
- Bounded peer recovery with backoff and block-level endgame (#15).
- Automated two-way interoperability tests against qBittorrent, run in CI (#14).

### Changed

- Reports distinguish metadata traffic from payload traffic, and magnet completion
  time includes metadata fetch.
- README rewritten to state limits plainly: no uTP, encryption, v2 torrents, NAT
  mapping, or classic tit-for-tat upload slots (#8).

### Known limits

See "Limits" in the README. Hashing and disk writes still run on the event loop, and
directory publication is not crash-atomic.
