# Short PR explanations

These notes are a starting point for understanding and changing the code yourself.

## [#11 — Queue controls](https://github.com/frogscooper/cbtorrent/pull/11)

**What changed:** Start Queue downloads items in order. Stop keeps the current
item queued; Pause leaves it paused. Errors stop automatic advancement.

**How it works:** `Session` stores the list, order, statuses, and whether the queue
should run. `QueueScheduler` chooses the next item. `DownloadController` runs the
async download on a background thread so the window stays responsive. The GUI polls
the scheduler; it waits for the old worker to exit before starting another download,
even if the old worker has already reported completion.

**Read first:** `cbtorrent/gui/scheduler.py`, especially `poll()` and
`_settle_finished()`. Tests live in `tests/test_queue_scheduler.py`.

**Try yourself:** Write a test with three items where the middle one fails. Check
that the third stays queued. This teaches the difference between a saved status
and a worker that is actually running.

## [#12 — Multi-file torrents](https://github.com/frogscooper/cbtorrent/pull/12)

**What changed:** A torrent can contain a directory of files, including nested and
empty files. Download, resume, seeding, and the queue understand that layout.

**How it works:** BitTorrent treats the files as one continuous byte stream. A
piece can begin in one file and end in another. The manifest records each file's
path, length, and starting offset. Downloads first go into one `.part` file; only
hash-verified pieces count as complete. At completion, storage reconstructs the
directory using exclusive file creation. Failed publication keeps `.part` for
resume. Paths are validated to prevent traversal and conflicting destinations.

**Read first:** `manifest()` in `cbtorrent/metainfo.py`, then `publish_async()` in
`cbtorrent/storage.py`. Tests live in `tests/test_multifile.py`.

**Tradeoff:** Publication needs roughly twice the payload size temporarily and is
not atomic across a crash.

**Try yourself:** Make two tiny files whose boundary falls inside a piece. Trace
their offsets and check that changing either file changes that piece's hash.

## [#13 — Magnet links](https://github.com/frogscooper/cbtorrent/pull/13)

**What changed:** Paste a v1 magnet in the GUI or pass it to `download`. It can
find peers through trackers, DHT, or explicit addresses, then download files or
directories through the existing engine.

**How it works:** A magnet initially contains an info hash, not file sizes or
piece hashes. BEP 10 negotiates a peer's metadata message number. BEP 9 requests
16 KiB blocks containing the info dictionary. We assemble those blocks and check
their SHA-1 against the magnet before trusting the layout. Only then does
`client.download()` create storage and choose payload peers. Metadata exchange
does not train the ML policies.

**Tradeoff:** Three metadata peers can race, improving resilience at some extra
traffic cost. Deadlines and size limits bound that cost. Reports separate metadata
traffic and include its time in magnet completion time. Metadata is cached only
until the app closes; private magnets require the original `.torrent`.

**Read first:** `magnet.py` (`fetch_metadata`, `download_magnet`), `extensions.py`,
and `tests/test_magnet.py`.

**Try it:** Run the corrupt-metadata fallback test. Change one byte of a peer's
metadata and follow why the downloader never creates a `.part` file from it.

## [#14 — Independent-client testing](https://github.com/frogscooper/cbtorrent/pull/14)

**What changed:** An optional test harness downloads between cbtorrent and
qBittorrent in both directions. Nine cases cover single files, nested directories,
empty files, torrent files, magnets, and cancelling/resuming a directory download.
CI runs the same harness and saves its JSON report, including failures.

**How it works:** The harness starts a separate qBittorrent process with a disposable
profile and uses its local Web API to add torrents and connect explicit peers.
Discovery and update checks are disabled. Before downloads, a bounded handshake
probe waits for the seed to actually accept connections: an API progress flag can
be ready earlier. Completed files are compared with the fixtures and rehashed.

**Tradeoff:** This needs an external executable for integration testing; the app
still uses only the standard library. Loopback correctness does not prove faster
public downloads.

**Read first:** `integration/qbittorrent.py`, `tests/test_interop.py`, and the
`interoperability` job in `.github/workflows/tests.yml`.

**Try yourself:** Run the cancellation-readiness test, then the nine-case harness.
Find the resumed byte count and explain why it reduces newly received payload.

## [#15 — Peer recovery and endgame](https://github.com/frogscooper/cbtorrent/pull/15)

**What changed:** Temporary disconnects, timeouts, and chokes can reconnect with
backoff. A stalled download tail can use another peer to fetch only its missing
blocks. Both features share the normal connection limits and work with magnets.

**How it works:** The scheduler tracks a finite failure budget per address and
lets healthy peers work during cooldown. Endgame adds at most one transfer slot,
shares a piece buffer between two owners, and reserves a limited byte allowance.
Arriving blocks trigger cancel messages to the other owner. Raced connections
close before reuse, preventing late responses from leaking into another piece.

**Correctness:** Only `client.py` commits a fully hash-verified assembly, once.
If mixed-source data fails its hash, the piece is retried without mixing sources.
Mixed assemblies do not train bandit rewards or peer service-time models because
their contribution cannot be attributed reliably.

**Read first:** `transfer()` and the endgame loop in `client.py`, `PieceBuffer`
and `download_piece()` in `wire.py`, then `tests/test_lifecycle.py`.

**Try yourself:** Run the missing-block endgame test. Check its cancel message and
why the helper requests one block rather than the whole piece.

## [#16 — Peer exchange](https://github.com/frogscooper/cbtorrent/pull/16)

**What changed:** Public downloads can learn peers from existing connections
through BEP 11 peer exchange. This supplements explicit peers, trackers, and DHT;
it does not replace piece verification or the scheduler's limits.

**How it works:** Extension negotiation assigns separate metadata and PEX message
numbers. A PEX message contains compact IP addresses and ports. The parser checks
sizes, counts, flags, duplicates, and message rate. The session admits only a
limited number of candidates per source and suggested IP. New hints wake the
scheduler even while another peer is waiting. Outgoing updates describe successful
outbound connections and include drops, at most once per minute.

**Correctness:** Private torrents never enable PEX, and magnet metadata lookup
waits until the private flag is known. A public source cannot redirect us into
local networks. Hints cannot mark pieces verified or remove tracker peers.

**Read first:** `pex.py`, `Peer.receive()` in `wire.py`, `make_pex()` in `client.py`,
and `tests/test_pex.py`.

**Try yourself:** Run the PEX-only discovery test. Follow how an empty bootstrap
peer supplies an address that leads to a complete, hash-verified download.

## [#17 — Persistent magnet metadata cache](https://github.com/frogscooper/cbtorrent/pull/17)

**What changed:** Restarted GUI and CLI magnet downloads can reuse verified file
layouts from disk, including an offline resume of a complete partial download.
Python callers choose their cache explicitly; tests use temporary directories.

**How it works:** A cache file contains only the raw info dictionary, named by
its hash. Every read checks that hash and validates the manifest again. Current
magnet trackers and peers supply discovery hints. Atomic replacement prevents
partial reads, a process lock serializes writers, and eviction bounds the cache
to 128 entries and 64 MiB. Cache operations run in a worker that cancellation
drains before the download returns.

**Correctness:** Cached metadata never marks payload pieces verified. Resume
still rehashes every saved piece. Private metadata is not published; corrupt or
unavailable cache files fall back to network discovery with short error reports.

**Read first:** `metadata_cache.py`, `resolve()` in `magnet.py`, and
`tests/test_metadata_cache.py`.

**Try yourself:** Run the corrupt-partial-payload cache test. Explain why its
metadata hit still requires downloading the damaged payload piece again.

## [#18 — GUI download workflow](https://github.com/frogscooper/cbtorrent/pull/18)

**What changed:** One Add dialog accepts torrent files and magnet links, lets you
choose a download folder, and remembers that folder for later additions. Failed
items have a separate Retry action and retain their explanation after restart.
Open Folder reveals a directory without launching downloaded content.

**How it works:** The dialog validates local input before adding a queue item.
Session persistence saves the item and folder together; failed saves roll back
the addition. The scheduler starts background workers and enables retry only
after cleanup. The window is now an ordinary Python module instead of joining
source fragments at runtime, so tests can build it and invoke real Tk buttons.

**Correctness:** New additions reserve a free destination. Retry keeps its
original destination, rehashes partial pieces, and never overwrites an existing
completed file. Cancelling the dialog creates no payload files.

**Read first:** `gui/dialogs.py`, `gui/queue_window.py`, `session.py`, and
`tests/test_gui_workflow.py`.

**Try yourself:** Run the failed-download/retry test and follow how a saved
partial file becomes a verified completed download after reopening the window.

## [#19 — Release housekeeping for 0.3.0](https://github.com/frogscooper/cbtorrent/pull/19)

**What changed:** The package version moves from 0.2.0 to 0.3.0, a `CHANGELOG.md`
lists what shipped since the first instrumented client, and benchmark `.log` files
are ignored by Git. No runtime code changes.

**How it works:** `pyproject.toml` is the single source of the version. The
changelog groups the merged pull requests (#1–#18) under it. Logs are scratch
output from test and benchmark runs; JSON reports are the measurement evidence, so
they are still added deliberately, with `git add -f` if a pattern ever hides one.

**Tradeoff:** A version number is only a label. The tag should point at the commit
that contains this bump, so create it after this change is on `main`, not before.

**Read first:** `CHANGELOG.md`, then the `version` line in `pyproject.toml`.

**Try yourself:** Run `git log --oneline v0.3.0..main` after tagging, then make a
small change and watch it appear. This shows what a tag actually records: one commit.

## [#20 — Clear failure reports and a DHT lookup that converges](https://github.com/frogscooper/cbtorrent/pull/20)

**What changed:** Peer errors now say which step failed (`connect`, `handshake`,
`unchoke`, `piece N`, ...) and which time limit expired, and `peer_failure_phases`
counts them all. `dht_errors` samples failed queries and explains empty lookups.
Windows no longer prints a traceback when a peer resets a closing socket, and we
stop writing to dropped connections.

**How it works:** `diagnostics.py` turns any exception into a non-empty line and
filters only asyncio's `_call_connection_lost` reset callback. The DHT lookup keeps
three responsive queries running, swaps far shortlist entries for closer referrals,
and asks a bootstrap router `find_node` when its reply names one address many times.

**Tradeoff:** KRPC replies may use unsorted keys, but `.torrent` decoding stays
strict because the info hash depends on exact bytes.

**Read first:** `cbtorrent/diagnostics.py`, `discover()` in `cbtorrent/dht.py`, then
`tests/test_diagnostics.py`.

**Try yourself:** In `admit()`, replace the eviction with a plain `return` when the
shortlist is full, then run
`python -m unittest discover -s tests -p test_diagnostics.py -k displaces`.
Explain from the failure why that rule never reaches the node that holds peers.

## [#21 — Dial ahead so dead addresses cannot stall the start](https://github.com/frogscooper/cbtorrent/pull/21)

**What changed:** Up to 8 connection attempts run ahead of the 4 piece-transfer
slots. In the Debian smoke test, slots used to spend about six minutes waiting out
15-second connect timeouts on unreachable addresses before reaching a fast peer.

**How it works:** `open_peer()` connects, handshakes, and waits for an unchoke for
both a transfer and the new `dial()` task. The scheduler starts dials, then offers
the policy only peers that are connected, unchoked, and have wanted pieces. After
the handshake a dial stops counting as half-open, so a peer that keeps us choked
cannot block new attempts.

**Tradeoff:** The policy no longer sees connection time in a peer's first
observation. That was setup cost, not service speed, but it is a measurement
change, so README says so.

**Read first:** `dial()` and the top of the scheduler loop in `cbtorrent/client.py`,
then `tests/test_dial.py`.

**Try yourself:** Set `DIAL_AHEAD = 1` and run `tests/test_dial.py`. Predict which
test fails and why the choking-peer test still passes, then check.

## [#22 — 0.3.1 release](https://github.com/frogscooper/cbtorrent/pull/22)

**What changed:** The version moves from 0.3.0 to 0.3.1, and the changelog's
"Unreleased" section becomes the 0.3.1 section. It holds the two fixes from the
first live smoke test: clear failure reports (#20) and dial-ahead (#21). No code
changes in this PR.

**How it works:** `pyproject.toml` stays the only place the version lives. The
changelog keeps an empty "Unreleased" heading so the next PR has somewhere to add
its line.

**Tradeoff:** This is a patch release, even though #21 changes a measurement
definition: a peer's first observation no longer counts connection setup. The
changelog says so at the top of 0.3.1, so anyone comparing older reports knows
the numbers are not directly comparable.

**Read first:** the 0.3.1 section of `CHANGELOG.md`.

**Try yourself:** After the tag exists, run `git diff v0.3.0 v0.3.1 --stat`. Find
the files from #20 and #21 and match each one to a changelog line.

## [#23 — Live swarm comparison](https://github.com/frogscooper/cbtorrent/pull/23)

**What changed:** `benchmarks/run_live.py` compares policies on real public swarms,
and `benchmarks/LIVE_EXPERIMENT.md` records the first run: Debian and Arch, heuristic
against adaptive, 3 rounds, all 12 downloads completed. Adaptive showed no gain.

**How it works:** Each trial runs `cbtorrent download` as its own process with a
deadline and a temporary folder. In each round the policies take turns in a seeded
random order, and `paired_vs_baseline` compares them only within the same round.

**Tradeoff:** A swarm changes between trials, so pairing reduces noise but cannot
remove it. Timeouts and crashes are kept as rows, not dropped, so a policy cannot
look fast by failing.

**Read first:** `plan()` and `run_trial()` in `benchmarks/run_live.py`, then
`tests/test_live_harness.py`.

**Try yourself:** In `benchmarks/live-swarm-20261103.json`, find `uploaded_bytes`
in any trial. Explain why it is 0 using the "Limits" section of the README.

## [#24 — Port mapping](https://github.com/frogscooper/cbtorrent/pull/24)

**What changed:** cbtorrent now asks the home router to forward its listen port,
so peers can connect to us and we can upload. The live run in #23 had zero
uploads because nobody could reach us.

**How it works:** `PortMapper` in `cbtorrent/portmap.py` runs in the background
after the listener starts. It tries NAT-PMP (one UDP packet to the gateway), then
UPnP (find the router with SSDP, read its XML, send `AddPortMapping`). If the
router gives a different outside port, `download()` announces that one instead.
The mapping is renewed and deleted on exit.

**Tradeoff:** Mapping never delays the start, so the first tracker announce can
carry the inside port. Later announces fix it.

**Read first:** `PortMapper._map()`, then `tests/test_portmap.py`.

**Try yourself:** Remove the `IP_MULTICAST_IF` line in `ssdp_search()`. On a
computer with a VPN adapter, the search can now leave through the wrong network.
Explain why the fake-router tests still pass.

## [#25 — Learned streaming policy](https://github.com/frogscooper/cbtorrent/pull/25)

**What changed:** `--policy learned` is a new opt-in policy. On live Debian and Arch
downloads it was faster than `heuristic` in 8 of 8 pairs, often 4–6×.

**How it works:** The old engine drained each connection's 8 requests at every
piece boundary. `Peer.download_stream` claims the next piece before the current one
finishes. `LearnedPolicy` measures each peer's rate and keeps about 1.5 seconds of
requests in flight to it. It tries more slots and keeps them only if goodput
rises. `client.py` still verifies and commits every piece.

**Tradeoff:** Abandoning a slow piece throws away its partial blocks. That waste is
small, but short downloads can be slower (the `mixed` fixture).

**Read first:** `stream()` in `cbtorrent/client.py`, `LearnedPolicy` in
`cbtorrent/policy.py`, then `tests/test_learned.py`.

**Try yourself:** Run `benchmarks/run_swarm_sim.py --configs heuristic,learned`
with `max_pieces=1` in `download_stream`. How much of the gain is left?

## FlowNet neural streaming policy (`--policy neural`)

**What changed:** `--policy neural` adds a pure-Python online neural transfer
controller (`OnlineFlowNet`, `DiscoveryBandit`, and `NeuralPolicy`) with
block-level RTT telemetry, adaptive connect/unchoke timeouts, a tail silence
watchdog, role-aware piece selection, and connection-cap eviction of slow peers.

**How it works:** `Peer.download_stream` timestamps each block so
`PeerTelemetry` cancels initial RTT and measures drain bandwidth within a few
blocks. `OnlineFlowNet` maps 12 dimensionless link/swarm features through a
16-unit `tanh` layer to three heads: a Bayesian residual rate head (RLS + Adam),
a Kleinrock-power BDP window head (up to 120 blocks, cached across 8-block
strides), and a logistic stall-hazard head. `DiscoveryBandit` ranks uncontacted
peers by source/IP yield, adaptive timeouts clear dead SYNs in `2–3.5 s`, and
Pandora's Box option pricing evicts bottom-tier peers once slots fill.

**Correctness & tradeoff:** Shared neural weights train strictly on SHA-1
verified windows (`>= 0.15 s` to denoise out-of-order overlaps); banned corrupt
peers are discarded. Connection-cap exploration trades slightly more probe waste
on dense simulated swarms for 30–39% faster completion than `learned` locally
and consistent live public-swarm gains with ~2 s extra CPU per GiB.

**Read first:** `cbtorrent/neural.py`, the dial/eviction/watchdog blocks in
`cbtorrent/client.py`, then `tests/test_neural.py`.

**Try yourself:** In `tests/test_neural.py`, run
`test_tail_silence_watchdog_rescues_stalled_peer_well_before_io_timeout` with
`stall_timeout` returning `None` and watch how long a silent tail peer stalls
the download.

## Async disk I/O, DHT cache, bufferbloat control, outbound Tit-for-Tat & network priors

**What changed:** Piece SHA-1 verification and disk writes now run on a single
serialized background I/O thread; DHT caches up to 128 public IPv4 routing
contacts across runs; `FlowNet` detects shared-link bufferbloat; outbound peers
reciprocate with bounded Tit-for-Tat uploading; and `--network-priors` saves
opt-in, non-identifying link statistics.

**How it works:** `Storage.write_async` hashes pieces off the event loop and
serializes file seeks under `_io_lock`. `DhtCache` atomically persists global
IPv4 contacts (24 h TTL, never for private torrents) and falls back to bootstrap
DNS when stale. `NeuralPolicy._check_shared_bottleneck` watches for correlated
RTT inflation (`>= 60%` of active peers rising `> 15 ms` and `> 1.35×`
`min_rtt`), scaling down BDP windows (`congestion_scale`) and pausing slot
growth. `ChokeController` unchokes up to 4 interested outbound peers (3 top
uploaders + 1 rotating optimistic slot) while `Peer` only advertises `HAVE` for
pieces a peer lacks and only serves SHA-1-verified blocks. `NetworkPriors`
decays prior weight (`<= 6.0`) and strips all IPs, peer IDs, and info hashes.

**Correctness & tradeoff:** Unverified blocks are never served or advertised;
full seeds see zero extra `HAVE` bytes. Bufferbloat backoff sacrifices a bit of
queue depth to prevent local ISP stalls and tail spikes.

**Read first:** `cbtorrent/storage.py`, `cbtorrent/dht_cache.py`,
`cbtorrent/titfortat.py`, `cbtorrent/priors.py`, then `tests/test_engine_perf.py`
and `tests/test_milestone2.py`.

**Try yourself:** In `tests/test_milestone2.py`, remove `notify_have` in
`client.py` and re-run `test_outbound_tit_for_tat_reciprocates_with_strict_leecher`
to watch how reciprocity deadlocks without outbound `HAVE` and unchoking.

## MSE/PE protocol encryption and BEP 29 uTP transport

**What changed:** Added pure-stdlib BitTorrent MSE/PE protocol encryption
(`cbtorrent/mse.py`, `--encryption off|auto|prefer|require`) and BEP 29 uTP
UDP transport (`cbtorrent/utp.py`, `--transport tcp|auto|utp`), both wired into
`client.py` and `SeedServer` and composable on the same connection.

**How it works:** `mse.py` performs the standard 768-bit Diffie-Hellman exchange
and RC4 stream cipher (with 1024-byte initial discard and C-speed big-int XOR),
wrapping any `StreamReader`/`StreamWriter` so `Peer` speaks unchanged BitTorrent
wire framing on top. Inbound listeners peek the first 20 bytes to detect
plaintext vs MSE without stalling encryption-required handshakes. `utp.py`
multiplexes up to `max_connections` reliable BEP 29 v1 streams over a single
UDP `UtpEndpoint` with LEDBAT 100 ms queuing-delay congestion control, SACK
selective ACKs, fast retransmit, RTO backoff, and half-close EOF, exposing a
`StreamReader`/`StreamWriter`-compatible interface.

**Correctness & tradeoff:** Both protocols enforce strict padding, extension,
reorder-buffer, and deadline bounds; `encryption="require"` never silently
downgrades to plaintext. Python APIs default to `encryption="off"` and
`transport="tcp"` for deterministic tests while CLI defaults to `auto` fallback.

**Read first:** `cbtorrent/mse.py`, `cbtorrent/utp.py`, `open_peer()` in
`cbtorrent/client.py`, then `tests/test_mse.py` and `tests/test_utp.py`.

**Try yourself:** In `tests/test_utp.py`, increase the `drop_some` drop rate
from `1/7` to `1/4` and trace how SACK fast-retransmit and LEDBAT `cwnd`
recover the full 128 KiB payload without corruption.

## FlowNet as sole default policy & compact core smoke suite

**What changed:** Promoted FlowNet (`flownet` / `FlowNetPolicy`) to the default
and sole peer policy across `client.py`, CLI, GUI, session persistence, and
benchmarks, removing all seven legacy experimental policies from `policy.py`,
and consolidated the test suite into a fast 10-test core smoke suite in
`tests/test_smoke.py`.

**How it works:** `policy.py` now holds only the shared `Observation`,
`PeerPolicy`, `ActiveTransfer`, and `SchedulingContext` types plus `FlowNetPolicy`
re-exported from `neural.py`. Old `session.json` policy entries migrate smoothly
to `"flownet"`. `client.py` and `DownloadController` default directly to
`FlowNetPolicy()`.

**Correctness & tradeoff:** Removing legacy policies eliminates ~560 lines of
dead policy code and keeps one unified streaming/control path; historical
comparison reports stay in `benchmarks/` and Git history if ever needed.

**Read first:** `cbtorrent/policy.py`, `cbtorrent/neural.py`, and
`tests/test_smoke.py`.

**Try yourself:** Run `python -m cbtorrent download --help` and
`python -m unittest discover -s tests -v` to confirm FlowNet is the default and
the smoke suite passes in under two seconds.

## BEP 6 Fast Extension and direct sparse multi-file storage

**What changed:** Added BEP 6 Fast Extension support (`HAVE_ALL`, `HAVE_NONE`,
`SUGGEST_PIECE`, `REJECT_REQUEST`, `ALLOWED_FAST`) across the wire engine,
seeder, client, and magnet resolver, and replaced the monolithic `.part` copy
pass for multi-file torrents with direct sparse-file writes and O(1) rename
publication.

**How it works:** `extensions.py` sets reserved bit `0x04` on byte 7. `Peer`
exposes `requestable()` so choked peers that grant `ALLOWED_FAST` pieces can be
downloaded immediately, while `REJECT_REQUEST` immediately frees rejected blocks
for reassignment instead of stalling until timeout. `SeedServer` sends
`HAVE_ALL`/`HAVE_NONE` and explicit `REJECT_REQUEST` replies to fast peers. In
`storage.py`, multi-file downloads stage sparse files directly inside
`<output>.part/` via a bounded 64-FD LRU cache (fsyncing dirty handles on
eviction and publish), rehash directly from those files on `--resume`, and
publish atomically with `os.rename`.

**Correctness & tradeoff:** Fast messages from non-BEP-6 peers are rejected as
protocol errors; symlinks and hard-linked files in `.part/` are rejected before
every open. Direct multi-file storage cuts temporary disk overhead from 2× to
0% and makes completion instant.

**Read first:** `cbtorrent/wire.py` (`requestable`, `receive`),
`cbtorrent/storage.py`, and `tests/test_smoke.py`.

**Try yourself:** Create a multi-file torrent spanning three files (including an
empty file), write only piece 0 into `Storage`, inspect `<output>.part/`, then
resume the download and observe instant completion.

## Real qBittorrent v5.3.0 interoperability (MSE/PE, BEP 29 uTP, FlowNet, BEP 6)

**What changed:** Expanded `integration/qbittorrent.py` with
`--extended-protocols` (7 new bidirectional cases covering forced MSE/PE
encryption, BEP 29 uTP-only, and stacked MSE+uTP) plus qBittorrent 5.3 JSON
`torrents/add` handling, enabled it in CI, and verified all 16/16 cases locally
against `qBittorrent v5.3.0` (`libtorrent 2.1.2.0`).

**How it works:** `Qbittorrent.set_transport_prefs` toggles `encryption` and
`bittorrent_protocol` live on the disposable `qbittorrent-nox` instance while
`seed_ready` probes readiness over the exact transport/encryption layer being
tested (`UtpEndpoint` and/or `mse.handshake_initiator`). Every transfer is
rehashed independently from disk via `FileSource`.

**Correctness & tradeoff:** Confirms our pure-stdlib MSE/PE (768-bit DH + RC4),
BEP 29 uTP, BEP 6 Fast Extension, FlowNet, and direct sparse multi-file storage
interoperate wire-for-wire with `libtorrent 2.1.2.0` in both directions.

**Read first:** `integration/qbittorrent.py` and `.github/workflows/tests.yml`.

**Try yourself:** Run
`python -m integration.qbittorrent --binary /usr/bin/qbittorrent-nox --extended-protocols --report benchmarks/my-qbit.json`
to verify all 16 bidirectional cases locally.

## Hot-path CPU optimization & FlowNet bufferbloat/concurrency tuning

**What changed:** Fixed three performance bottlenecks uncovered by live
head-to-head races and `cProfile` against `qBittorrent v5.3.0`: O(pieces × peers)
rarity scans, per-block `max_pieces()`/`_swarm_log_stats()` churn, false
bufferbloat triggers from healthy pipelining latency, dead-peer uTP/MSE
fallback retries, and the 16-connection / 200-candidate caps.

**How it works:** `client.py` caches piece rarity (skipping full seeds so O(1)
when all peers are seeds), `wire.py` caches `max_pieces()` across 0.5 s windows
instead of calling `make_context()` on every 16 KiB block, and `neural.py`
rate-limits `_swarm_log_stats()` to 4 Hz and subtracts expected pipelined
serialization time (`inflight * 16 KiB / rate`) in `_check_shared_bottleneck()`.
Idle `UtpEndpoint._tick_loop` sleeps on an event (0% CPU), `auto` uTP/MSE
fallbacks skip silent TCP timeouts on dense swarms, and defaults rise to 48
connections / 500 candidates (letting PEX run alongside DHT).

**Correctness & tradeoff:** Zero protocol relaxations—all 11 smoke tests pass
in 1.7 s and live paired median time ratio vs C++ `qBittorrent v5.3.0` improved
from `1.57×` (with 1 deadline) to `1.048×` (6/6 complete, 2/2 wins on Arch at
25.5 MiB/s with `< 0.5 MiB` waste).

**Read first:** `pick_piece()` in `cbtorrent/client.py`, `_check_shared_bottleneck()`
in `cbtorrent/neural.py`, and `download_stream()` in `cbtorrent/wire.py`.

**Try yourself:** Profile a live download with `cProfile` before and after
`pick_piece()` to see how skipping full seeds collapses 28 million rarity
iterations down to microseconds.

## Non-blocking tracker startup, cold-start ramp, and proactive final-piece endgame

**What changed:** Removed the startup `asyncio.gather` barrier on initial
tracker announces, gated `rank_dial_candidates()` so it only runs when dial
capacity is free, raised cold-start ramp defaults (`start_slots=32`,
`max_connections=64`, 40 cold-start dials), and enabled proactive endgame
racing on the final 4 pieces with a 2 MiB budget.

**How it works:** `run_trackers()` runs initial `"started"` announces in the
background and wakes the scheduler via `schedule_changed` on every tracker reply
while `trackers_initial_done` prevents premature "no usable peers" exits before
all trackers return. In the final 4 pieces, ready connected helpers race slow
owners after 0.25 s (capped at 2 owners/piece and `endgame_budget`).

**Correctness & tradeoff:** Trades slightly more cold-start sockets and up to
2 MiB endgame budget for ~10–15 s faster startup/tail, bringing live public-swarm
completion to `0.993×` median vs C++ `qBittorrent v5.3.0` across Kali, Debian,
and Arch.

**Read first:** `run_trackers()` and the endgame block in `cbtorrent/client.py`,
plus `dial_concurrency()` in `cbtorrent/neural.py`.

**Try yourself:** Run a live torrent with a slow/unreachable second tracker URL
and verify peers from the first tracker start downloading immediately without
waiting for the dead tracker to time out.

## Buffered wire I/O, instant shutdown, discovery priors, and BEP 19 WebSeeds

**What changed:** Removed the up-to-20 s post-completion tracker exit hang,
cut per-block Python I/O overhead with a 128 KiB buffered frame reader +
batched `REQUEST` writes + `TCP_NODELAY`, prioritized tracker/PEX peers ahead
of cold DHT in `DiscoveryBandit`, and added pure-stdlib BEP 19 HTTP(S)
WebSeeds (`cbtorrent/webseed.py`).

**How it works:** `Peer.read()` pulls 128 KiB chunks into an internal buffer
and slices 4-byte headers and 16 KiB block payloads without extra coroutine
switches, while `download_stream()` coalesces all queued `REQUEST` frames in a
window into one `send()`. On completion, `client.py` sends a 1.5 s-capped
`"completed"` announce and clears `started_trackers` so `finally` never blocks
again. `WebSeedClient` fetches contiguous <= 1 MiB byte ranges over persistent
HTTP/1.1 keep-alive (rejecting non-global IPs by default against SSRF) and
hands pieces to `Storage.write_async()` for SHA-1 verification.

**Correctness & tradeoff:** Unverified webseed bytes are never committed and a
single SHA-1 mismatch bans the webseed; loopback/private webseed hosts require
explicit opt-in (`allow_local_webseeds=True`).

**Read first:** `Peer.read()` in `cbtorrent/wire.py`, `cbtorrent/webseed.py`,
and `webseed_worker()` in `cbtorrent/client.py`.

**Try yourself:** Run `test_bep19_webseed_download_ssrf_and_corrupt_rejection`
in `tests/test_smoke.py` to trace SSRF blocking, zero-peer HTTP range assembly,
and corrupt-byte rejection.

## Active slow-peer eviction, zero-copy wire protocol, and parallel SHA-1

**What changed:** Added active slow-peer eviction in `NeuralPolicy.evict_active`,
replaced `asyncio.StreamReader` on outbound TCP peers with a push-based
`_FastTcpProtocol` (burst-draining buffered `PIECE` frames via `memoryview`,
request-refill hysteresis, and a zero-timeout `Peer.send()` fast path), made
per-block arrival-window byte sums O(1), and decoupled GIL-releasing SHA-1
hashing (2-worker pool) from serialized disk writes in `Storage`.

**How it works:** When all connection slots are busy and unexplored peers wait,
`evict_active()` nominates the slowest bottom-outlier stream (below top-quartile
active speed, running `>= 4 s`, `< 35%` into its piece) if Pandora's Box predicts
positive gain, cancelling it cleanly via `evicted_tasks`. `Peer.download_stream`
drains buffered `kind=7` frames inline via `memoryview` directly into
`PieceBuffer.data`, coalesces refills once a quarter-window frees up, and hands
non-raced `bytearray` buffers zero-copy to `Storage.write_async()`, which hashes
on a 2-thread SHA-1 pool before the serialized disk worker writes.

**Correctness & tradeoff:** Raced endgame buffers still snapshot via `bytes(...)`
before hashing so sibling blocks cannot mutate a buffer mid-SHA-1; unverified
pieces still never reach `_write_verified()` or `verified`.

**Read first:** `_FastTcpProtocol` and `download_stream()` in `cbtorrent/wire.py`,
`evict_active()` in `cbtorrent/neural.py`, and `write_async()` in
`cbtorrent/storage.py`.

**Try yourself:** Profile a 128 MiB local transfer before and after request
refill hysteresis (`need_refill`) to watch `Peer.send()` syscalls drop while
pipeline occupancy stays above 75%.

## BEP 10 `reqq` negotiation, big-int bitmasks, and zero-duplicate block stealing

**What changed:** Added BEP 10 `reqq` negotiation (advertising `reqq=250` and
adapting FlowNet's per-peer pipeline cap up to `min(reqq, 256)`), replaced
Python `set[int]` peer bitfields and scheduler intersections with Python big-int
bitmasks, added zero-duplicate reverse-order sub-piece block stealing before
endgame, cached `PieceBuffer` block layouts, and throttled `record_block()`
log-space EWMA math.

**How it works:** `Peer` decodes BEP 3 bitfields in one C call via
`payload.translate(_BIT_REVERSE)` into `available_mask`, so `HAVE_ALL` is O(1)
and `requestable_mask() & (remaining_mask & ~claimed_mask)` allocates zero sets.
When no unclaimed piece remains for an idle fast peer, `find_stealable_piece()`
attaches it as a second owner scanning `PieceBuffer.blocks` in reverse while
skipping `received | in_flight` offsets so both peers meet in the middle with
zero duplicate payload bytes.

**Correctness & tradeoff:** Co-owned pieces still set `buffer.raced = True` so
SHA-1 hashes an immutable `bytes(...)` snapshot and mixed-source hash failures
isolate the piece; if a co-owner disconnects, its `in_flight` offsets are
released in `finally` so the remaining owner recovers them.

**Read first:** `negotiate_handshake()` in `cbtorrent/extensions.py`,
`PieceBuffer` and `download_stream()` in `cbtorrent/wire.py`, and
`find_stealable_piece()` in `cbtorrent/client.py`.

**Try yourself:** Run `test_reqq_bitmask_and_zero_duplicate_subpiece_stealing`
in `tests/test_smoke.py` with `endgame=False` and watch two peers split a single
1 MiB piece with `endgame_duplicate_bytes == 0`.

## [#27 — Project logo](https://github.com/frogscooper/cbtorrent/pull/27)

**What changed:** The desktop window, the README, and the installed package now
use the approved catboy `cb` mark. The SVG, ICO, PNG sizes, and 1280×640 social
card are committed unchanged from the canonical asset set.

**How it works:** `cbtorrent/assets` is setuptools package data, so an installed
`cbtorrent` finds the mark without a git checkout. `apply_window_icon()` loads
the 16, 32, 48, 64, and 256 PNGs and calls `iconphoto(default=True)`, which
covers this window and later dialogs such as Add Torrent. Windows also gets
`logo.ico` through `iconbitmap`. A missing or unreadable image is ignored.
`SystemExit` for no display or no tkinter still happens only when Tk itself
cannot start. The 16px and 32px rasters drop the black peer dots on purpose.

**Read first:** `cbtorrent/gui/icons.py`, the call in
`cbtorrent/gui/queue_window.py`, and `tests/test_gui_icon.py`.

**Try yourself:** Move `icon-256.png` aside and open the GUI. The window should
still appear. Put the file back afterward. GitHub has no social-preview API:
upload `cbtorrent/assets/social.png` under Settings → Social preview.

## [#28 — Native data plane in Zig](https://github.com/frogscooper/cbtorrent/pull/28)

**What changed:** Plain TCP connections, piece assembly, SHA-1, and disk I/O can
run in a Zig library (`libcbcore`). Python still decides everything, and FlowNet
is untouched. Without the library, the old Python path runs.

**How it works:** `NativeConnection` hands a socket to Zig. On each refill, Zig
queues REQUESTs from the connection's "hand" of claimed pieces. On each read, it
checks every PIECE against its request table and copies the block into a
`NativePieceBuffer`, whose bitmaps Python can also read. `_download_stream_native()`
replays each block to the policy callbacks with the same arguments as before.

**Rule:** Zig only moves bytes. Verified pieces still go through `Storage`, which
writes nothing until the SHA-1 matches.

**Read first:** `_download_stream_native()` in `cbtorrent/wire.py`, then
`Conn.refill`/`Conn.drain` in `native/src/conn.zig`, then `tests/test_native.py`.

**Try yourself:** Build with `python -m cbtorrent.native build`, then run
`benchmarks/run_native_throughput.py --piece-kib 64` with a new report name.
Set `CBTORRENT_NATIVE=off` and compare.

## [#29 — Native RC4 for encrypted connections](https://github.com/frogscooper/cbtorrent/pull/29)

**What changed:** Encrypted (MSE/PE) connections used an RC4 cipher written in
Python. It generated one byte per loop step, so every encrypted peer together
shared about 5 MiB/s. RC4 now runs in Zig at hundreds of MiB/s.

**How it works:** `RC4(key)` in `cbtorrent/mse.py` returns a `native.NativeRC4`
when the native core is active. It has the same `crypt`/`clone` methods, so the
handshake and stream wrappers did not change. The RC4 state lives in Zig.

**Rule:** both sides must produce the exact same keystream, or every byte is
garbage. Tests compare it with the Python cipher and with RFC 6229 vectors.

**Read first:** `native/src/rc4.zig`, `RC4.__new__` in `cbtorrent/mse.py`, then
`test_rc4_matches_python_cipher_across_chunking_and_clone`.

**Try yourself:** In `rc4.zig`, change `s[(si + sj) & 0xff]` to `s[si]`, rebuild,
and run that test. Then undo the change and rebuild.

## [#31 — Python TCP receive buffers](https://github.com/frogscooper/cbtorrent/pull/31)

**What changed:** When the native core is off, and for encrypted connections,
peers use the Python transport `_FastTcpProtocol` in `cbtorrent/wire.py`. It no
longer sets `SO_RCVBUF`, and it buffers up to 4 MiB before pausing (was 1 MiB).

**How it works:** On Linux, setting `SO_RCVBUF` fixes the socket's receive buffer
and turns off kernel auto-tuning. A far-away fast peer can only send one window
per round trip, so a fixed 256 KiB window limits it. Without the setting, the
kernel grows the window as needed.

**Tradeoff:** Each connection can now hold four times more unparsed data, up to
256 MiB across 64 connections.

**Read first:** `_FastTcpProtocol.connection_made` and `data_received`.

**Try yourself:** Run `ss -tmi` during a download and watch `rcv_space` grow.
Then set `SO_RCVBUF` again and compare.

## [#32 — Traffic per transport](https://github.com/frogscooper/cbtorrent/pull/32)

**What changed:** Download reports now say how many connections, and how many
bytes, went over plain TCP, encrypted TCP, uTP, and encrypted uTP.
`run_live.py --native-modes off,require` compares the Zig core and pure Python on
real swarms.

**How it works:** `open_peer()` labels each connection when it opens. When that
`Peer` closes, its byte counters are added to the label's totals. Connections
still open are added when the report is built.

**What it found:** 18 live downloads, all completed. uTP was never used, and
encryption carried almost nothing. Native and Python matched in speed and CPU.
That is why porting uTP is on hold.

**Read first:** `open_transport()` and `transport_report()` in
`cbtorrent/client.py`, then the `transport_stats` test in `tests/test_smoke.py`.

**Try yourself:** Download with `--transport utp` and check that only `utp`
appears in `transport_stats`.

## [#33 — Native framing for encrypted connections](https://github.com/frogscooper/cbtorrent/pull/33)

**What changed:** Encrypted (MSE/PE) TCP connections now use the same Zig
pipeline as plaintext ones, instead of Python wrapper objects around the socket.

**How it works:** The handshake still runs in Python (`cbtorrent/mse.py`). When
it ends on a `NativeConnection`, `_native_finish` decrypts the bytes the
handshake read ahead, copies both RC4 states into the connection
(`set_ciphers`), and puts the plaintext back in front (`unread`). From then on
`conn.zig` decrypts each chunk in `pump()` and encrypts in `appendW`/`sendBlock`.

**Rule:** every byte goes through its cipher exactly once, in stream order. Bytes
already buffered at attachment are decrypted then; bytes already queued were
encrypted by Python and are left alone.

**Read first:** `setCiphers`, `unread`, and `appendW` in `native/src/conn.zig`,
then `NativeMseTests` in `tests/test_native.py`.

**Try yourself:** In `setCiphers`, skip decrypting `buf`, run
`python -m cbtorrent.native build`, then `python -m unittest tests.test_native`.
Restore and rebuild.


## [#37 — Faster torrent creation](https://github.com/frogscooper/cbtorrent/pull/37)

**What changed:** `python -m cbtorrent create` now hashes pieces on up to 8
threads, so it runs about 3–5x faster. The resulting `.torrent` bytes are the
same as before. A new option, `--piece-length auto`, picks a larger piece size
for big payloads.

**How it works:** First, `create()` walks the source and builds the file list.
Then `piece_hashes()` splits the joined files into chunks of whole pieces, about
8 MiB each. Each worker reads one chunk at a time, even when it crosses files,
and hashes each piece in it. With the native core this runs in Zig
(`native/src/create.zig`). Without it, Python runs a `hashlib` thread pool.

**Rule:** workers reopen every file from the source root without following
links, then check that it is still a regular file of the same size. If not,
`create` fails with "source changed".

**Read first:** `piece_hashes` and `_python_hashes` in `cbtorrent/metainfo.py`,
then `tests/test_create.py`.

**Try yourself:** In `_open_below`, delete the `st_size != length` check. Then
run `CBTORRENT_NATIVE=off python -m unittest tests.test_create`. Which file
change now goes unnoticed?

## [#35 — Local Service Discovery (BEP 14)](https://github.com/frogscooper/cbtorrent/pull/35)

**What changed:** cbtorrent can now find peers on your own LAN. Public downloads
and seeds shout a small `BT-SEARCH` datagram to a multicast group, and listen for
other clients doing the same.

**How it works:** `LsdService` in `cbtorrent/lsd.py` owns one multicast socket: it
announces at start and every 5 minutes, and parses what it hears. `LsdDiscovery`
runs IPv4 (and IPv6 when possible) for one torrent. In `client.py`, each new peer
— source IP plus announced port — joins the same candidate list as DHT and PEX,
tagged `lsd`.

**Rule:** announces are untrusted. Parsing is strict and size-bounded, our own
cookie is ignored, each sender is rate-limited, and private torrents never use LSD.

**Read first:** `parse_announce` and `LsdService._received` in `cbtorrent/lsd.py`,
then `tests/test_lsd.py`.

**Try yourself:** In `_received`, remove the cookie check and run
`python -m unittest tests.test_lsd`. Which test notices you discovering yourself?


## [#36 — Read-only `verify` command](https://github.com/frogscooper/cbtorrent/pull/36)

**What changed:** `python -m cbtorrent verify TORRENT --file PATH` checks a finished
download against its torrent and says which pieces and files are wrong, without
touching the files.

**How it works:** `_Layout` in `cbtorrent/verify.py` first looks at every file
(refusing symlinks and special files) and records how many bytes exist. A piece
with any byte past the end of a short or absent file is *missing*; the rest are
hashed: by the Zig store's parallel `rehash` when it is active and every file
exists, otherwise by Python. A present piece that fails SHA-1 is *bad*.
`verify_payload` then maps pieces back to the files they overlap.

**Rule:** read-only. Payload files are opened read-only and never created or
resized; only `--report` is written, exclusively. Exit 0 ok, 1 bad/missing, 2 error.

**Read first:** `verify_payload` and `_Layout.present` in `cbtorrent/verify.py`,
then `tests/test_verify.py`.

**Try yourself:** Corrupt one byte of a downloaded file, run `verify --json`, and
work out by hand from `piece_length` why that piece number is reported.

## [#38 — Parallel magnet metadata](https://github.com/frogscooper/cbtorrent/pull/38)

**What changed:** A magnet's info dictionary is now fetched from up to 8 peers
at once. Before, each of 3 workers fetched the whole dictionary from a single
peer, so one silent peer could hold a worker for 10 seconds.

**How it works:** `resolve()` dials peers and runs one `metadata_peer` task per
connection. All of them share one `MetadataAssembler`, which hands out 16 KiB
blocks (`schedule`), takes back blocks from peers that reject or stall, and
checks the full dictionary when every block has arrived (`_verify`).

**Rule:** no block is trusted before the SHA-1 matches. A failed hash bans a
sole sender or marks every sender as a suspect. After success, any peer whose
earlier block differed is banned.

**Read first:** `MetadataAssembler` in `cbtorrent/magnet.py`, then
`tests/test_magnet.py` and the scripted peers in `tests/magnet_peers.py`.

**Try yourself:** Set `MAX_COPIES = 1` and run
`python -m unittest tests.test_magnet`; the slow-peer duplication test fails. Restore it.


## [#40 — Faster uTP transport](https://github.com/frogscooper/cbtorrent/pull/40)

**What changed:** uTP moves about 2.5x more data per second on loopback at half
the CPU, and no longer mistakes reordered packets for lost ones.

**How it works:** `UtpEndpoint._read_ready` reads a batch of datagrams, hands each
to `UtpConnection.on_packet`, then calls `_after_batch` once per connection, which
sends new data and a single ACK. `_process_acks` removes acknowledged and SACKed
packets; a hole is resent only after three later packets are SACKed *and* a packet
sent `_reo_wnd()` after it has arrived. `on_tick` runs the tail-loss timer, then
the retransmission timeout.

**Rule:** LEDBAT stays in charge: cwnd is halved at most once per window of data,
drops to one packet on timeout, and every buffer keeps its bound.

**Read first:** `_process_acks` and `on_tick` in `cbtorrent/utp.py`, then
`tests/test_utp.py`.

**Try yourself:** Make `_reo_wnd` return `0.0`, run
`python -m unittest tests.test_utp`, and read the failing assertion: how many
packets were resent although none was lost?

## [#39 — Less downloader CPU per MiB](https://github.com/frogscooper/cbtorrent/pull/39)

**What changed:** the scheduler stops redoing whole-swarm work for every decision.
Downloads use 9–24% less CPU (median, both modes) on a loopback swarm.

**How it works:** `rarity_buckets` counts how many peers have each piece with
big-int "adders" (bit `j` of every piece's count lives in one integer), instead of
looping over every set bit. `UntriedPeers` keeps the never-observed addresses as a
set and folds in new `observations` keys from a cursor. `add_peer` keeps a `known`
set beside the `peers` list. HAVE fan-out writes to each peer at once and only
awaits peers whose send buffer is full.

**Rule:** FlowNet must see exactly what the old rescans produced: the tests build
both and compare them, including inside a real partial swarm.

**Read first:** `rarity_buckets` and `UntriedPeers` in `cbtorrent/client.py`, then
`tests/test_download_cpu.py`.

**Try yourself:** Work through `rarity_buckets([0b011, 0b110], 0b111)` by hand and
check that the middle piece ends up in the last (most common) group.


## [#41 — Faster upload serving](https://github.com/frogscooper/cbtorrent/pull/41)

**What changed:** Seeding now answers bursts of REQUESTs in one step, instead of
waking a Python task and writing a separate message for each 16 KiB block.

**How it works:** When bytes arrive, the connection's `on_data` callback calls
`Peer._serve_step`. Natively, `cb_conn_serve` in `native/src/conn.zig` turns the
REQUEST frames at the head of the buffer into PIECE messages, reading from
`Store.readVerified`'s window cache. In Python, `_serve_step_py` joins them into
one write. Anything else stays in the buffer for `receive()`.

**Rule:** serve only verified pieces, only to an unchoked interested peer, and
stop at 256 KiB queued. The native bitmap is set from Python's `verified` set.
Encrypted connections skip the callback because it measured slower there.

**Read first:** `Peer._serve_step` and `_serve_step_py` in `cbtorrent/wire.py`,
then `tests/test_upload.py`.

**Try yourself:** Delete `self.am_choking or` from the first check in
`_serve_step_py` and run `CBTORRENT_NATIVE=off python -m unittest tests.test_upload`.
Which test fails? Now remove the `index not in verified` check instead: why does
nothing fail? (Look at `FileSource.read`.)

## [#34](https://github.com/frogscooper/cbtorrent/pull/34) — IPv6: dual-stack listener, BEP 32 DHT, and dual-family tracker announces

**What changed:** cbtorrent now finds and serves peers over IPv6 too. With the
default `--listen-host 0.0.0.0` it listens on both families at one port, runs an
IPv6 DHT node beside the IPv4 one, and announces to each tracker over both.

**How it works:** `DhtDiscovery` owns one `DhtNode` per family; each has its own
socket and routing table, and the IPv6 one speaks `nodes6`. `tracker.announce`
runs one announce per family (`_dual`) and merges the peers. `SeedServer.start`
opens a second, IPv6-only listener. Peer connections need no change: the Zig data
plane takes any socket.

**Rule:** the two DHTs never share contacts, and a slow IPv6 path must never delay
IPv4 results (a 2 s grace after the first answer). On two live swarms dual-stack was
no faster (median ratio 1.00 over 8 pairs) though IPv6 carried 24% of bytes.

**Read first:** `DhtDiscovery` in `cbtorrent/dht.py`, `_dual` in
`cbtorrent/tracker.py`, then `tests/test_ipv6.py`.

**Try yourself:** Run a download with `--report r.json` and compare
`family_stats` with and without `--no-ipv6`.

## [#43](https://github.com/frogscooper/cbtorrent/pull/43) — GUI redesign and preferences

**What changed:** The desktop window now exposes what the engine can do without
showing it all at once. Everyday actions are one contextual button; network
options live in Preferences; Create torrent and Check files are in the menus.

**How it works:** `Settings` (`gui/settings.py`) validates saved preferences and
turns them into `download()` keyword arguments. `create_window()` merges them with
command-line overrides in `effective()`, and `start_item()` hands the result to
`DownloadController.start()`, which now passes options through unchanged.
Hashing for Check files and Create torrent runs in `BackgroundJob` threads that
the window polls.

**Rule:** a bad value in `session.json` falls back to its default, field by
field; it must never reach the engine or stop the window opening.

**Read first:** `gui/settings.py`, then `primary_action()` and `start_item()` in
`gui/queue_window.py`; tests in `tests/test_gui_settings.py` and
`tests/test_gui_workflow.py`.

**Try yourself:** Set `"encryption": "require"` in `~/.cbtorrent/session.json`,
start a download, and check which peers still connect.


## Zig link telemetry for FlowNet (`experiment/zig-flownet-speed`)

**What changed:** Native downloads now get per-block link telemetry from the
Zig data plane instead of replaying every block in Python. FlowNet's dense
layers also use `math.sumprod`.

**How it works:** `LinkState` in `native/src/conn.zig` keeps the same rolling
arrival window and RTT/rate EWMAs as `PeerTelemetry.record_block`, and adds real
request-table counters: pending depth, snubbed requests, oldest outstanding
request, choke/unchoke transitions, and max depth. `drain` folds each accepted
block into a `LinkStats` struct; in summary mode it emits events only for piece
completion or a raced piece, so Python wakes per drain batch.
`wire._download_stream_native` absorbs the aggregate,
`PeerTelemetry.record_batch` updates the policy, and the hazard feature includes
the measured snub fraction. ABI 7 adds the timestamp, stats pointer, and summary
flag to `cb_conn_drain`.

**Rule:** the pure-Python path keeps the old per-block estimator, and only
hash-verified pieces still reach storage.

**Read first:** `LinkState` in `native/src/conn.zig`, then `drain_pieces` in
`cbtorrent/native.py`; tests are in `tests/test_native.py`.

**Try yourself:** Pass summary 0 in `drain_pieces` and watch the per-block event
count return while `LinkStats` stays the same.


## [#44 — Pipelined native commits, ABI 8, and FlowNet fast-link tuning](https://github.com/frogscooper/cbtorrent/pull/44)

**What changed:** High-speed native downloads now sustain nearly 2x higher
throughput (up to 693 MiB/s in-process and 836+ MiB/s with out-of-process
seeders on 1 MiB pieces) with 12–40% lower CPU, while adding a reproducible
`--suite throughput` benchmark.

**How it works:** Four bottlenecks limited throughput. First, FlowNet's
`pipeline_for()` scaled BDP by bare `min_rtt`, throttling fast low-RTT peers to
4–5 blocks; adding a 4 ms batching floor for unsnubbed peers lets healthy fast
links fill their pipeline while slow or snubbed peers stay tight. Second,
`record_batch()` now reads Zig's already-computed `LinkStats` estimators in O(1)
and `continue_stream()` short-circuits mid-download when no peers are idle.
Third, `client.stream()` pipelines up to 4 non-raced piece commits per peer off
the receive loop with a bounded `NativePieceBuffer` free list and 4-worker
SHA-1/write pool. Fourth, Zig ABI 8 tracks `PieceState.last_progress` on every
accepted block, drains multiple completed pieces per call, and uses 512 KiB
receive chunks.

**Rule:** A piece stays claimed and `committing` until its SHA-1 verification
and write succeed; hash or disk errors propagate immediately on the next claim,
block, or stream exit, and full buffers are never parked.

**Read first:** `_commit_piece()` in `cbtorrent/client.py`, `pipeline_for()` and
`record_batch()` in `cbtorrent/neural.py`, and `Conn.drain()` in
`native/src/conn.zig`. Tests live in `tests/test_native.py`.

**Try yourself:** Run `CBTORRENT_NATIVE=require python3 -m cbtorrent benchmark
--suite throughput --size-mib 64 --trials 3` and compare `median_throughput_mib_s`
against `benchmarks/throughput-before-64.json`.


## [#45 — Zig `AsyncWriter` batched commit pool and fused `Conn.step` (ABI 9)](https://github.com/frogscooper/cbtorrent/pull/45)

**What changed:** Native downloads no longer spawn an `asyncio.Task` and
`ThreadPoolExecutor` wakeup per piece, and each socket wakeup now runs a single
fused Zig step (`drain` → `refill` → `flush`) instead of 5 separate ctypes calls.
In-process 64 KiB throughput rose to 286 MiB/s (-50% CPU vs baseline) and
out-of-process 256 KiB throughput reached 700 MiB/s.

**How it works:** `AsyncWriter` in `native/src/store.zig` runs a Zig worker
thread pool that verifies SHA-1 and performs positional `pwrite`, pushing
`WriteCompletion` entries onto a mutex-protected queue and writing one byte to a
non-blocking self-pipe only on empty→non-empty transitions. Python's event loop
reaps completed batches in one `cb_store_poll_writes` call. In
`native/src/conn.zig`, `Conn.step` fuses `drain`, `refill`, `flush`, and `need`
into one `StepResult` struct. ABI 9 verifies both struct sizes at load time.

**Rule:** `NativeStore._async_inflight` pins both the Python `data` object and
its ctypes buffer view until `poll_writes` reaps the completion tag, and
`Store.syncClose` joins all worker threads before `fsync`/close.

**Read first:** `AsyncWriter` in `native/src/store.zig`, `Conn.step` in
`native/src/conn.zig`, and `submit_write` / `step` in `cbtorrent/native.py`.
Tests live in `tests/test_native.py`.

**Try yourself:** Run `test_async_store_submit_write_verifies_and_rejects_corrupt`
in `tests/test_native.py` and trace why `storage.verified` only records piece 0.

## [#47 — Lazy scheduling context and fast-path piece claims](https://github.com/frogscooper/cbtorrent/pull/47)

**What changed:** `claim()` in `cbtorrent/client.py` no longer builds a `SchedulingContext` for every piece on a fast stream. When more than `max(4, 2 * concurrency)` pieces remain unclaimed, no idle ready peer exists, and no untried peer is dialable, `FlowNetPolicy.continue_stream_fast()` returns the same immediate "keep streaming" answer without copying `active`, counting availability, or building tail maps. `prefer_abundant_fast()` likewise answers from peer state alone; `UntriedPeers.any()` stops at the first dialable address.

**Rule:** the shortcut only applies when the policy methods are the base FlowNet implementations. Any custom `continue_stream`, `prefer_abundant`, or fast override still receives a complete, valid context, so policy experiments keep their inputs.

**Read first:** `claim()` and `_uses_base_method()` in `cbtorrent/client.py`, then `continue_stream_fast()` in `cbtorrent/neural.py` and `tests/test_fast_claim.py`.

**Try yourself:** Disable the fast check (always build the context) and rerun the 64 KiB throughput scenario; compare CPU seconds.

## [#49 — High-BDP WAN scaling for FlowNet](https://github.com/frogscooper/cbtorrent/pull/49)

**What changed:** FlowNet can now hold up to 16 pieces for proven, unsnubbed
high-BDP peers (was 8), and `_download_stream_native` drops its cached
one-piece cap as soon as a piece completes instead of waiting 0.15 s.

**How it works:** At a full window the measured rate is just window/RTT, so
the BDP estimate is self-consistent and cannot discover spare capacity. When
`bdp >= 8` and RTT is at its floor, `pipeline_for()` probes the window upward;
queueing delay backs it off, and rate-limited peers never enter the probe. A
larger piece cap lets that window stay full across piece boundaries.
`max_pieces_for()` still returns 1 for unproven, tail, and sub-piece-window
peers.

**Rule:** Probing is gated on zero snubs and queue-free RTT, so extra requests
are outstanding only when the path has shown it can absorb them.

**Read first:** `pipeline_for()` and `max_pieces_for()` in `cbtorrent/neural.py`,
then `_download_stream_native()` in `cbtorrent/wire.py`. Tests are in
`tests/test_policy.py`.

**Try yourself:** Run the throughput suite and compare `highspeed-wan` before
and after; wasted payload should stay zero.

## [#46 — Zig SIMD `OnlineFlowNet`](https://github.com/frogscooper/cbtorrent/pull/46)

**What changed:** `OnlineFlowNet` (the 12→16→17 residual MLP, Sherman-Morrison
RLS last layer, Huber-clipped Adam encoder update, and window/hazard heads) now
runs in Zig with `@Vector(4, f64)` SIMD when the native core is active, speeding
up `update_rate` by ~41× (159 ms → 3.9 ms per 1,000 updates) and
`predict_rate_residual` by ~3.5× while matching pure Python to `1e-10`.

**How it works:** `OnlineFlowNet.__init__` still generates the deterministic
initial `w1` weights from Python's `random.Random(seed)` once and passes the 192
floats to `cb_flownet_new` in `native/src/flownet.zig`. `NativeFlowNet` in
`cbtorrent/native.py` keeps pre-allocated `ctypes` scratch arrays so inference
and online updates avoid per-call allocations. ABI 10 exports the `cb_flownet_*`
functions.

**Rule:** Pure Python remains the fallback when `CBTORRENT_NATIVE=off` or for
non-default layer widths, and diagnostic counters (`updates`, `window_updates`,
`hazard_updates`, `ema_abs_error`) stay identical on both paths.

**Read first:** `native/src/flownet.zig`, `NativeFlowNet` in
`cbtorrent/native.py`, and `OnlineFlowNet` in `cbtorrent/neural.py`. Tests live
in `tests/test_native.py`.

**Try yourself:** Run `test_native_flownet_matches_python_numerically` in
`tests/test_native.py` and increase the loop from 50 to 500 steps to confirm
numerical drift stays below `1e-10`.

## [#48 — Dedicated Zig I/O reactor thread](https://github.com/frogscooper/cbtorrent/pull/48)

**What changed:** Native TCP connections now register their socket with one
dedicated Zig I/O reactor thread (`native/src/reactor.zig`, ABI 11) that pumps
incoming bytes (including MSE/PE RC4 decryption) off Python's single-threaded
`asyncio` loop and wakes Python via a coalesced self-pipe only when `read_want`
bytes are buffered, high-water is reached, or EOF/error occurs.

**How it works:** The reactor thread runs `epoll` on Linux (`poll` on other
POSIX systems) and calls `Conn.pump()` under a per-connection receive-buffer
mutex. Python registers a single pipe fd per event loop, reaps ready connection
IDs in batches via `cb_reactor_poll`, and wakes their reader futures. Setting
`CBTORRENT_REACTOR=off` falls back to the direct per-fd asyncio reader.

**Rule:** Deregistration (`remove`) is a synchronous barrier (`in_flight` +
condition variable) before closing a socket or freeing `Conn`, preventing
use-after-free or stale-fd races.

**Read first:** `native/src/reactor.zig`, `Conn.need()` / `Conn.pump()` in
`native/src/conn.zig`, and `_Reactor` in `cbtorrent/native.py`. Tests live in
`NativeReactorTests` in `tests/test_native.py`.

**Try yourself:** Run `CBTORRENT_REACTOR=off CBTORRENT_NATIVE=require python3
-m unittest tests.test_native.NativeReactorTests -v` to verify the direct
per-fd fallback stays green.

## [#50 - Windows native Zig dataplane and platform wheels](https://github.com/frogscooper/cbtorrent/pull/50)

**What changed:** The Zig data plane (`cbcore.dll`) now builds and runs on
Windows, and `python -m cbtorrent.native wheel --target windows` cross-builds
self-contained `py3-none-win_amd64` and `py3-none-win_arm64` wheels with zero
third-party runtime DLLs.

**How it works:** `native/src/conn.zig` uses Winsock2 (`ws2_32`) and widens
`cb_conn_new`'s socket handle to `i64` (bumping `ABI_VERSION` to 12).
`native/src/store.zig` walks directories with `FILE_OPEN_REPARSE_POINT`, checks
`GetFileInformationByHandle` for reparse points and hard-link counts, and uses
overlapped `ReadFile`/`WriteFile` for concurrent thread-safe positional I/O. On
Windows's default `ProactorEventLoop`, `_SocketPoller` in `cbtorrent/native.py`
bridges `select()` readiness onto the loop via `call_soon_threadsafe()`.

**Tradeoff:** `_SocketPoller` disarms each handle while its callback is queued
to prevent busy-spinning, at the cost of one background thread per Proactor
loop while sockets are active. The reactor thread, native create hashing, and
the async writer still depend on POSIX self-pipes, so Windows falls back to the
per-socket poller, Python create hashing, and synchronous verify-and-write.

**Read first:** `openRelWindows` and `io` in `native/src/store.zig`,
`_SocketPoller` and `build_wheel` in `cbtorrent/native.py`, and
`NativeSocketPollerTests` in `tests/test_native.py`.

**Try yourself:** Run `python -m cbtorrent.native wheel --target windows` and
inspect `dist/cbtorrent-*-py3-none-win_amd64.whl` to verify `cbcore.dll` and
its `RECORD` hashes.

## [#51 - Windows parity for the native data plane](https://github.com/frogscooper/cbtorrent/pull/51)

**What changed:** The three native services that still fell back to Python on
Windows - the reactor thread, create hashing, and the async write pool - now
run natively there too.

**How it works:** `store.zig` gains a `NotifyFd` abstraction: pipes on POSIX,
non-blocking loopback TCP socket pairs on Windows, since the Proactor loop only
watches sockets. `reactor.zig` waits with `WSAPoll` (same shape as `poll`) and
drains its wake/control channels through that abstraction. `create.zig` reuses
the storage backend's Win32 path walk and overlapped `ReadFile` for positional
reads. `cb_store_async_start` and `cb_reactor_fd` now return 64-bit handles
(ABI 13), and Python registers the wake socket with `_SocketPoller`.

**Read first:** `notifyPair` and `winSocketPair` in `native/src/store.zig`,
`runWSAPoll` in `native/src/reactor.zig`, and `readAt` in `native/src/create.zig`.

**Try yourself:** On Windows, run `python -m cbtorrent.native` and start a
download; `CBTORRENT_REACTOR=off` should still work as the fallback.

## [#52 - Accept hybrid v1+v2 metainfo (BEP 52)](https://github.com/frogscooper/cbtorrent/pull/52)

**What changed:** Hybrid torrents now load instead of being rejected. The v2
file tree, piece layers and info hash are validated against the v1 layout, and
the download still runs over the v1 pieces and swarm.

**How it works:** `Torrent.from_bytes` checks `meta version` first, walks the
`file tree` with the same portable path rules as v1, and requires a 32-byte
Merkle root on every non-empty file. For hybrid torrents it compares the v2
files, in tree order, with the v1 files (BEP 47 padding excluded), checks the
totals and that every real file starts on a piece boundary. `Torrent` gains
`meta_version`, `hybrid` and `v2_info_hash`; `info_hash` stays the v1 SHA-1 so
trackers, DHT and the metadata cache are untouched.

**Tradeoff:** v2-only torrents are still refused. Padding files are marked on
`TorrentFile` but storage still writes them as ordinary files.

**Read first:** `from_bytes` and `_v2_manifest` in `cbtorrent/metainfo.py`,
then `tests/test_v2.py`.

**Try yourself:** Take a hybrid `.torrent`, delete one of its `.pad` entries
from `files`, and watch loading fail on the piece-alignment check.

## [#53 - Persist permanent peer bans across runs](https://github.com/frogscooper/cbtorrent/pull/53)

**What changed:** A peer banned for corrupt pieces or a protocol violation is
remembered for 7 days instead of being dialed again after a restart.

**How it works:** `cbtorrent/bans.py` keeps `(host, port) -> expiry` in
`~/.cbtorrent/bans.json`, capped at 1000 entries and written atomically. It
only reads the file when it is a regular single-link file that is not a
symlink, and ignores corrupt JSON. `download()` takes an optional `bans`:
initial and discovered peers are filtered, and the `retire` path records a ban
only for permanent failures (`ValueError`), never for timeouts. The CLI and GUI
each pass the shared file.

**Tradeoff:** A bug that wrongly raises `ValueError` could ban a good peer for a
week, so the list is bounded and expires; explicit peers are filtered too.

**Read first:** `PeerBans` in `cbtorrent/bans.py`, then `retire` and `add_peer`
in `cbtorrent/client.py`, and `tests/test_bans.py`.

**Try yourself:** Run a download from a corrupt local seeder, then repeat it
with `CBTORRENT_NATIVE=require`; the second run should skip that peer and show
zero hash failures.
## [#55 - Add PCP port mapping (RFC 6887)](https://github.com/frogscooper/cbtorrent/pull/55)

**What changed:** The TCP listener is now mapped with PCP when the router
speaks it, falling back to NAT-PMP and then UPnP as before.

**How it works:** `pcp_request` sends one 60-byte MAP request to the gateway on
port 5351: a header with the lifetime and the IPv4-mapped client address, then
the nonce, protocol, internal port, and suggested external port. Replies are
matched by nonce and internal port, so a stray datagram cannot grant us
someone else's mapping. `PortMapper` keeps the nonce on `Mapping` and reuses it
to refresh the lease and to delete the mapping on close.

**Tradeoff:** PCP is attempted first, so routers without it cost one short
timeout before NAT-PMP runs. Only the IPv4 TCP listener is mapped; PCP's IPv6
pinholes are not used yet.

**Read first:** `pcp_request_bytes` and `parse_pcp_reply` in
`cbtorrent/portmap.py`, then `PcpGatewayTests` in `tests/test_portmap.py`.

**Try yourself:** Start `python -m cbtorrent download ... --port 6881` behind
your router and check the report's `port_mapping.method` - `pcp`, `natpmp` or
`upnp` tells you which protocol your gateway answered.
## [#54 - Support uTP over IPv6 and dual-stack sockets](https://github.com/frogscooper/cbtorrent/pull/54)

**What changed:** uTP no longer forces an IPv4 socket. With IPv6 enabled, the
downloader and the seeder listener bind `::` and serve both families from one
UDP socket.

**How it works:** `UtpEndpoint` remembers the socket family, sets
`IPV6_V6ONLY=0` on IPv6, maps IPv4 peers to `::ffff:a.b.c.d` before `sendto`,
and strips that prefix from received addresses so the rest of the client keeps
plain IPv4 identities. The old "address family mismatch" check now only
rejects IPv6 peers when the socket really is IPv4-only.

**Tradeoff:** a platform that refuses to disable `V6ONLY` (or the Windows
Proactor fallback socket) may stay IPv6-only for uTP; TCP still covers IPv4
there.

**Read first:** `_peer_address` and `_socket_address` in `cbtorrent/utp.py`,
then the two new tests at the top of `UtpStreamTests` in `tests/test_utp.py`.

**Try yourself:** Run the IPv6 test with `--no-ipv6` in a small download and
compare the uTP socket's `sockname` (`0.0.0.0` vs `::`).

## [#57 - Download v2-only torrents from metainfo files](https://github.com/frogscooper/cbtorrent/pull/57)

**What changed:** A BEP 52 torrent with no v1 `pieces` now downloads when
opened from a `.torrent` file, not just hybrid torrents over their v1 pieces.

**How it works:** The v2 file tree maps into a piece address space where each
file starts on a piece boundary. A short last piece leaves a gap, represented
as a padding `TorrentFile` that storage skips on write and reads back as zeros.
Piece hashes come from `piece layers`, or from the file's Merkle root when the
file fits in one piece. `Torrent.matches_piece` checks SHA-256 Merkle roots for
v2-only torrents and SHA-1 elsewhere. The 20-byte wire identity is the
truncated v2 info hash.

**Tradeoff:** The native store stays off for v2-only torrents until its Zig
verification can hash Merkle roots, and v2 magnets need the hash request
extension because `piece layers` is outside the info dictionary.

**Read first:** `_v2_layout` and `matches_piece` in `cbtorrent/metainfo.py`,
then `v2_torrent` in `tests/test_v2.py`.

**Try yourself:** Change one byte of a piece in `test_single_file_v2_only_loads_and_verifies`
and watch `matches_piece` reject it.

## [#56 - Run the test suite on macOS in CI](https://github.com/frogscooper/cbtorrent/pull/56)

**What changed:** macOS joins Linux and Windows in the CI matrix, so the last
supported platform without automated coverage now has some.

**How it works:** `test` runs the full suite on macOS with Python 3.11 and
3.13. The macOS step does not set `CBTORRENT_REQUIRE_GUI_TESTS`, because macOS
runners have no virtual display - GUI cases skip themselves when Tk cannot open
a window. The qBittorrent interop job stays Linux-only.

**Tradeoff:** two more runners per PR, and macOS failures can only be debugged
through CI. Keeping GUI tests non-required avoids red runs that are only about
a missing display. The native core is left out of the macOS matrix for now:
Zig 0.15.2 fails to link its build runner against the current macOS SDK
(undefined libSystem symbols), so it needs a Zig upgrade or SDK workaround
first.

**Read first:** `.github/workflows/tests.yml`.

**Try yourself:** Compare the skip counts in the macOS and Linux job logs -
the difference should be exactly the GUI and xvfb-dependent cases.

## [#58 - Fetch v2 magnet piece hashes with BEP 52 hash requests](https://github.com/frogscooper/cbtorrent/pull/58)

**What changed:** A `btmh` magnet can now finish a v2-only download: after the
metadata arrives without piece layers, the client asks peers for the file
Merkle hashes it is missing.

**How it works:** Core messages 21/22/23 carry a pieces root, layer, index,
range length and proof depth, all strictly bounded. The seeder rebuilds a
file's Merkle layers from verified payload on demand (bounded LRU cache) and
returns the requested range plus uncle hashes. The magnet fetches aligned
power-of-two ranges, folds each answer up with its proof, and compares the
result to the file's pieces root before accepting any hash; only then does it
rebuild the piece layers and hand off to `download()`. Metadata is verified
with SHA-256 when the magnet carries a v2 hash.

**Tradeoff:** Only leaf and piece layers are served, as BEP 52 requires. A
peer that lies is abandoned, but the fetch is per-file and can be slow on many
small files.

**Read first:** `parse_hashes` in `cbtorrent/wire.py`, `hash_block` in
`cbtorrent/seeder.py`, then `fetch_piece_layers` in `cbtorrent/magnet.py`.

**Try yourself:** Run `test_v2_magnet_download_from_a_local_seeder` and log
each range request - the indexes step through power-of-two blocks.

## [#60 - FlowNet v2 and Tier 1 WAN speed upgrades](https://github.com/frogscooper/cbtorrent/pull/60)

**What changed:** Fixed five online learning bugs in FlowNet, upgraded it to a
wide-and-deep multi-task network (Zig ABI 14), and added five WAN speed
features: Happy Eyeballs TCP/uTP racing, reciprocity-aware dynamic upload slots
with `TCP_NOTSENT_LOWAT`, magnet-to-download warm peer handoff, FlowNet
predictive endgame, and BEP 55 `ut_holepunch`.

**How it works:** `OnlineFlowNet` now concatenates a direct 12-feature linear
skip with 8 nonlinear hidden units (`phi` length 21), trains the rate head with
heteroscedastic prior-anchored RLS so forgetting never stalls, and updates the
encoder via a 4-step mini-batch replay buffer with multi-task hazard/window
gradients and hidden-only drift inflation. On the wire, `client.py` races TCP
and uTP after a 200 ms stagger, adopts handshaken `WarmPeer` connections from
`magnet.py`, coordinates BEP 55 holepunch over active uTP relays, and launches
immediate endgame races when a ready helper cuts a slow owner's predicted ETA.

**Tradeoff:** Bumps native `ABI_VERSION` to 14 (requires rebuilding the Zig
library), and warm magnet handoff only applies to plaintext/auto TCP connections
so `encryption=require` and `transport=utp` never bypass MSE or uTP.

**Read first:** `OnlineFlowNet` in `cbtorrent/neural.py` (mirrored in
`native/src/flownet.zig`), `_connect_happy_eyeballs` in `cbtorrent/client.py`,
`cbtorrent/holepunch.py`, and `tests/test_policy.py` + `tests/test_tier1.py`.

**Try yourself:** Run `python -m unittest tests/test_tier1.py -v` and inspect
`test_download_magnet_reuses_warm_peer_without_reconnecting` to see one TCP
connection carry both BEP 9 metadata and payload pieces without reconnecting.

## [#62 - Tier 2 native data-plane upgrades (ABI 15)](https://github.com/frogscooper/cbtorrent/pull/62)

**What changed:** Cut per-block Python wakeups and cold-RAM SHA-1 passes in the
native Zig data plane: streaming incremental SHA-1 inside `PieceState`, a
16 MiB write-through LRU upload cache, POSIX `posix_fallocate` preallocation,
BDP-scaled async write queues, and GIL-free steady-state auto-step on the Zig
reactor thread.

**How it works:** As `PieceState.accept()` copies each 16 KiB block into RAM,
it immediately hashes contiguous blocks with SHA-NI (or portable fallback) while
the bytes are hot in L1/L2 cache, passing the 20-byte digest to `AsyncWriter`
so disk workers verify in nanoseconds without re-reading the piece. When Python
waits in `_download_stream_native`, `Conn.reactorAutoStep()` pumps, hashes,
refills `REQUEST`s, and flushes straight from the reactor thread, waking Python
only on piece completion, control frames, dry slots, backpressure, or every 16
blocks. Freshly verified writes also warm active upload cache windows directly.

**Tradeoff:** Bumps native `ABI_VERSION` to 15 (requiring a Zig rebuild). Raced
pieces always bypass streaming prehash and reactor auto-step so multi-owner
`CANCEL`s and full hash verification remain untouched.

**Read first:** `sha1.zig` (`updateBlocks`/`finish`), `PieceState.accept` and
`Conn.reactorAutoStep` in `native/src/conn.zig`, `store.zig` (`cacheWriteThrough`),
and `Tier2NativeDataPlaneTests` in `tests/test_native.py`.

**Try yourself:** Run `CBTORRENT_NATIVE=require python -m unittest tests/test_native.py -k Tier2 -v`
and trace `test_reactor_auto_step_drains_hashes_and_refills_gil_free` to watch
blocks 2 and 3 get requested while Python's waiter stays asleep.

## [#64 — Home-router safety: dial pacing, bounded uTP races, DHT pacing & test isolation](https://github.com/frogscooper/cbtorrent/pull/64)

**What changed:** Fixed both the live-WAN connection floods and the test-suite
router/WAN leaks that could knock out household internet: added WAN dial/DHT
pacing, bounded Happy Eyeballs uTP races, deeper FlowNet bufferbloat backoff, a
`local_only` guard in `client.py`, and full isolation across `tests/` and
`benchmark.py`.

**How it works:** `DialPacer` paces non-loopback peer dials in `client.py` and
`magnet.py` to `10/sec` (burst `4`), while `FlowNetPolicy.dial_concurrency`
caps half-open dials (`10` cold-start, `4–6` steady, `2` congested).
`_connect_happy_eyeballs` raises the stagger to `0.35 s` and limits speculative
uTP races to `4` concurrent attempts (preserving immediate uTP fallback on TCP
error). `DhtNode` paces WAN UDP queries to `12/sec` (`4` in-flight/family).
`FlowNetPolicy` backs `congestion_scale` down to `0.35`, disables upward
`probe_window` doubling while congested, and trims upload slots to `2`.
`client.download()` now detects loopback-only sessions (`local_only`) and skips
`PortMapper` (UPnP/PCP/NAT-PMP) and LAN `LsdDiscovery`; every test and
benchmark call now disables DHT/LSD/port-mapping, enforced by an AST guard.

**Tradeoff:** WAN cold-start ramps over 1–2 s instead of firing 40+ SYNs at
once; loopback bypasses all pacers so local benchmarks keep full speed.

**Read first:** `DialPacer` and `local_only` in `cbtorrent/client.py`,
`_check_shared_bottleneck` in `cbtorrent/neural.py`, `_pace_outbound` in
`cbtorrent/dht.py`, and `tests/test_router_safety.py`.

**Try yourself:** Run `python -m unittest tests/test_router_safety.py -v` and
inspect `test_suite_never_leaks_router_or_wan_discovery` to see how the AST
guard prevents future tests from hitting your router or public DHT.

## [#63 — Tier 3A FlowNet scheduling: locality affinity, RFC 8382 SBD & large-piece splitting](https://github.com/frogscooper/cbtorrent/pull/63)

**What changed:** Upgraded FlowNet scheduling and congestion control with
extent-aligned contiguous piece runs for proven peers, RFC 8382 cross-peer
queuing-delay correlation for shared-bottleneck detection, and mid-download
back-half splitting of stalled large pieces (`>= 512 KiB`).

**How it works:** Inside the winning rarity bucket, `_pick_piece_from_mask`
keeps proven healthy peers stepping sequentially (`last_piece + 1` or same
extent) while steering fresh claims away from other peers' active extents so
disk writes and the 16 MiB write-through upload cache stay sequential.
`_check_shared_bottleneck` tracks per-epoch BDP-adjusted excess queuing per peer
and computes the exact O(P·M) average pairwise Pearson correlation across peers:
synchronized waves (`r >= 0.55`, excess `> 20 ms`) throttle `congestion_scale`
globally, while uncorrelated remote congestion (`r < 0.20`) only damps and
deprioritizes the affected peer (`isolated_congestion`). When a slow or
high-hazard peer holds a large piece with `>= 50%` unrequested tail,
`should_split_piece` lets a faster helper co-download from the back without
duplicating requests.

**Tradeoff:** Rarest-first always takes precedence over locality, and
mid-download splitting only targets genuine slow large-piece stragglers so
healthy fast peers retain Tier 2 streaming SHA-1 and GIL-free reactor auto-step.

**Read first:** `_check_shared_bottleneck`, `prefer_contiguous`, and
`should_split_piece` in `cbtorrent/neural.py`, `_pick_piece_from_mask` and
`find_stealable_piece` in `cbtorrent/client.py`, and `tests/test_tier3a.py`.

**Try yourself:** Run `python -m unittest tests/test_tier3a.py -v` and inspect
`test_uncorrelated_remote_congestion_does_not_throttle_globally` versus
`test_synchronized_moderate_queue_wave_triggers_rfc8382_sbd` to see how
cross-peer delay correlation separates local ISP bufferbloat from remote stalls.

## [#65 — Tier 3B native core: Zig BEP 29 uTP, GIL-free upload serving & Windows NTFS preallocation (ABI 16)](https://github.com/frogscooper/cbtorrent/pull/65)

**What changed:** Moved BEP 29 uTP framing, SACK, RACK fast retransmit, LEDBAT
congestion control, and batched UDP I/O into `native/src/utp.zig`; added
GIL-free steady-state upload serving (`Conn.reactorAutoServe`) on the Zig
reactor thread; and closed the Windows disk-preallocation parity gap with NTFS
`SetFileInformationByHandle(FileAllocationInfo + FileEndOfFileInfo)`.

**How it works:** `UtpMux` runs one dedicated Zig I/O thread per UDP socket
(`epoll` + `recvmmsg`/`sendmmsg` on Linux, `WSAPoll` on Windows, `poll` on
macOS/BSD) and wakes Python over a coalesced `store.notifyPair` pipe only at
stream read/write/accept boundaries. On plaintext unchoked upload connections,
`Reactor.handleReady` invokes `Conn.reactorAutoServe` directly after `pump()` to
serve `REQUEST`s from `store.zig`'s 16 MiB LRU cache and flush `PIECE` frames
without waking Python (harvesting exact byte stats via `drainAutoServe`, and
disarming safely before `NativeStore.close`). `storage._preallocate` calls
`cb_file_preallocate` on Windows so NTFS reserves contiguous extents like
Linux's `posix_fallocate`.

**Tradeoff:** Bumps native `ABI_VERSION` to 16 (requiring a Zig rebuild). uTP
endpoints with custom test `drop_hook`s or clocks still run the pure-Python
engine in `cbtorrent/utp.py`, keeping deterministic packet-fault tests intact.

**Read first:** `native/src/utp.zig`, `Conn.reactorAutoServe` in
`native/src/conn.zig`, `preallocateFile` in `native/src/store.zig`, and
`Tier3BNativeTests` in `tests/test_native.py`.

**Try yourself:** Run `CBTORRENT_NATIVE=require python -m unittest tests/test_native.py -k Tier3B -v`
and inspect `test_reactor_auto_serve_uploads_gil_free_and_store_close_is_safe`
to see 64 KiB served from `NativeStore` while Python's waiter stays asleep.

## [#66 - Windows CI: temp-dir handles and ephemeral uTP bind](https://github.com/frogscooper/cbtorrent/pull/66)

**What changed:** Windows test jobs failed for two independent reasons. Rate-limit
and sequential tests deleted a TemporaryDirectory while FileSource still held the
seed file open. Separately, SeedServer could bind TCP to an ephemeral port that
Windows then refused for UDP with WinError 10013.

**How it works:** Those tests now register TemporaryDirectory cleanup first, then
close the seeder and FileSource, so the handle is gone before the directory is
removed. When listen port is 0 and both TCP and uTP are enabled, SeedServer asks
UDP to bind port 0 first, then binds TCP to that port. Windows can give TCP an
ephemeral port that UDP may not use, and TCP-first retries can stay inside that
reserved cluster. An explicit port still fails immediately. UtpEndpoint also
retries a port 0 bind if Windows rejects the chosen UDP port.

**Read first:** `SeedServer.start` in `cbtorrent/seeder.py`, then
`tests/test_ratelimit.py`, `tests/test_sequential.py`, and the retry tests in
`tests/test_upload.py`.

**Try yourself:** Open a FileSource on a temp file, leave it open, and try to
delete the directory. On Windows that raises WinError 32. Close the source first
and the delete succeeds.
