# FlowNet neural streaming policy: held-out results

`--policy neural` (`NeuralPolicy` / `OnlineFlowNet` in `cbtorrent/neural.py`)
compared head-to-head against the default `heuristic`, `adaptive`, `wide-static`,
and `learned` across four held-out local-TCP benchmark reports.

| Report | What | Pairs |
| --- | --- | ---: |
| [neural-baseline-20261128.json](neural-baseline-20261128.json) | Standard `baseline` suite (`mixed`, `uniform`, `corrupt-peer`, seed 2026) | 9 |
| [neural-validation-20261128.json](neural-validation-20261128.json) | Held-out `validation` suite (8 scenarios × 5 trials, 1.5 MiB, seed 941) | 40 |
| [neural-swarm-sim-20261104.json](neural-swarm-sim-20261104.json) | 30-peer WAN loopback sim, Opus's held-out seed `20261104` | 5 |
| [neural-swarm-sim-heldout-20261128.json](neural-swarm-sim-heldout-20261128.json) | 30-peer WAN loopback sim, fresh held-out seed `20261128` | 5 |
| [live-neural-vs-learned-20261128.json](live-neural-vs-learned-20261128.json) | Live public swarms v1 (Debian 13.8, Arch 2026.11.01, Kali 2026.3), 3 rounds | 8 (9 attempted) |
| [live-neural-v2-vs-learned-20261128.json](live-neural-v2-vs-learned-20261128.json) | Live public swarms v2 (same 3 swarms, seed `20261129`, 3 rounds) | 9 |
| [live-neural-v3-vs-learned-20261128.json](live-neural-v3-vs-learned-20261128.json) | Live public swarms v3 (same 3 swarms, seed `20261130`, 3 rounds) | 9 |

All **227/227** local-TCP downloads completed and passed SHA-1 and byte-for-byte
verification. On live public swarms, **17/18** v1, **18/18** v2, and **18/18**
v3 downloads completed and verified.

## What changed over `learned`

`learned` uses isolated per-peer scalar EWMAs, a fixed `1.5 s` request queue, a
fixed `max_pieces=3` buffer per stream, and no connection-cap eviction. That
creates four structural bottlenecks:

1. **Connection-cap exploration trap:** With `max_connections=16` and 30 peers
   (or 200 on public swarms), `learned` stays on the first ~15 connected peers
   (`rotations = 0`) and never probes the rest of the swarm.
2. **RTT/bandwidth conflation:** Measuring `piece_size / piece_time` only at
   piece completion underestimates high-RTT fast peers early and waits seconds
   to spot slow peers.
3. **Fixed queue-time windowing & piece hoarding:** `rate * 1.5s` over-queues
   low-RTT peers and holds up to 3 pieces per slow peer, causing severe tail
   regressions on short heterogeneous swarms (`mixed`, `wide-mix`).
4. **No cross-peer learning:** Each peer's scalar rate learns nothing from
   swarm-wide relationships between RTT, queuing inflation, jitter, availability,
   concurrency load, and realized throughput.

`neural` addresses all four in pure Python stdlib without pretraining:

- **Block-level RTT/bandwidth deconvolution:** Rolling inter-block arrival
  windows cancel initial RTT to estimate true drain bandwidth within 2–3 blocks.
- **Physics-anchored residual neural network (`OnlineFlowNet`):** A 12→16 MLP
  with a Bayesian last layer (exponentially-forgotten Sherman-Morrison RLS) and
  Huber-clipped online Adam encoder updates, trained **strictly on SHA-1
  verified pieces**. The residual head initializes at zero so short downloads
  start at the exact physics prior without random-weight noise.
- **Kleinrock-power BDP windowing + dynamic `max_pieces`:** Sizes per-peer
  pipelines from `BDP * exp(headroom_head)` and caps unproven/slow/tail peers to
  one in-flight piece.
- **Weitzman Pandora's Box swarm exploration:** Uses an Empirical Bayes
  Normal-Inverse-Gamma posterior over observed log-rates and closed-form
  log-normal call-option pricing (`E[max(0, R - r_min)]`) to evict bottom-tier
  peers and probe unexplored addresses only while expected gain exceeds probe
  cost.

## 1. Standard baseline suite (seed 2026, 3 trials)

```bash
python -m cbtorrent benchmark --suite baseline --policies heuristic,learned,neural \
  --trials 3 --seed 2026 --report benchmarks/neural-baseline-20261128.json
```

| Scenario | heuristic | learned | neural | neural / learned | Waste (L / N) |
| --- | ---: | ---: | ---: | ---: | ---: |
| mixed | 0.547 s | 0.668 s | **0.463 s** | **0.69×** | 0 / 0 B |
| uniform | 0.661 s | 0.434 s | **0.433 s** | 1.00× | 0 / 0 B |
| corrupt-peer | 0.832 s | 0.829 s | **0.817 s** | 0.98× | 32 / 32 KiB |

`neural` eliminates the `mixed` regression (15% faster than `heuristic` and 31%
faster than `learned`) with zero extra wasted bytes.

## 2. Held-out validation suite (seed 941, 8 scenarios × 5 trials, 1.5 MiB)

```bash
python -m cbtorrent benchmark --suite validation --policies heuristic,adaptive,learned,neural \
  --trials 5 --seed 941 --size-mib 1.5 --report benchmarks/neural-validation-20261128.json
```

| Scenario | heuristic | adaptive | learned | neural | neural / learned |
| --- | ---: | ---: | ---: | ---: | ---: |
| wide-mix | 0.726 s | 0.727 s | 1.249 s | **0.445 s** | **0.36×** |
| narrow-mix | 0.922 s | 0.917 s | **0.512 s** | 0.516 s | 1.01× |
| equal-peers | 1.016 s | 1.015 s | **0.495 s** | 0.502 s | 1.01× |
| delayed-swap | 1.078 s | 1.078 s | 0.635 s | **0.464 s** | **0.73×** |
| recovering-peer | 1.438 s | 1.444 s | 0.900 s | **0.767 s** | **0.85×** |
| double-slowdown | 1.478 s | 1.320 s | 1.081 s | **0.568 s** | **0.52×** |
| corrupt-fast-peer | 0.925 s | 0.925 s | 1.079 s | **0.738 s** | **0.68×** |
| high-delay | 1.107 s | 1.105 s | 1.071 s | **0.922 s** | **0.86×** |

All 160 runs succeeded. Wasted payload was identical between `learned` and
`neural` in every scenario (`0 B`, except `64 KiB` for the single banned corrupt
piece in `corrupt-fast-peer`).

## 3. Simulated 30-peer WAN swarms (held out, 48 MiB, 256 KiB pieces)

```bash
python benchmarks/run_swarm_sim.py --trials 5 --seed 20261104 \
  --configs heuristic,wide-static,learned,neural --report benchmarks/neural-swarm-sim-20261104.json
python benchmarks/run_swarm_sim.py --trials 5 --seed 20261128 \
  --configs heuristic,wide-static,learned,neural --report benchmarks/neural-swarm-sim-heldout-20261128.json
```

### Seed 20261104 (5 trials)

| Config | Median | Ratio vs heuristic | Per-trial seconds | Med. waste | Med. conns | Med. peers learned |
| --- | ---: | ---: | --- | ---: | ---: | ---: |
| heuristic | 33.46 s | 1.000 | 27.72, 43.16, 24.01, 40.06, 33.46 | 0 B | 20 | — |
| wide-static | 18.08 s | 0.540 | 13.79, 22.59, 13.73, 21.93, 18.08 | 0 B | 20 | — |
| learned | 10.96 s | 0.364 | 6.83, 16.38, 10.38, 10.96, 12.16 | 464 KiB | 29 | 15 / 30 |
| **neural** | **7.84 s** | **0.220** | **5.82, 9.52, 7.84, 5.73, 8.51** | 848 KiB | 50 | **30 / 30** |

`neural` beat `learned` in **5/5 trials** (median `neural / learned = 0.700`,
range `0.523–0.852`).

### Fresh held-out seed 20261128 (5 trials)

| Config | Median | Ratio vs heuristic | Per-trial seconds | Med. waste | Med. conns | Med. peers learned |
| --- | ---: | ---: | --- | ---: | ---: | ---: |
| heuristic | 26.78 s | 1.000 | 26.78, 19.90, 35.86, 34.83, 18.39 | 0 B | 21 | — |
| wide-static | 11.31 s | 0.502 | 11.31, 9.90, 20.36, 17.48, 9.50 | 0 B | 21 | — |
| learned | 9.97 s | 0.401 | 9.97, 7.99, 14.17, 15.16, 9.28 | 208 KiB | 30 | 15 / 30 |
| **neural** | **6.03 s** | **0.262** | **6.03, 5.41, 8.60, 13.61, 4.83** | 608 KiB | 47 | **30 / 30** |

`neural` beat `learned` in **5/5 trials** (median `neural / learned = 0.607`,
range `0.520–0.898`). Combined across both seeds: **10/10 wins vs `learned`**
and **10/10 wins vs `heuristic` and `wide-static`**.

## 4. Live public swarms (3 torrents × 3 rounds, `learned` vs `neural`)

```bash
python benchmarks/run_live.py \
  --torrent debian-13.8.0-amd64-netinst.iso.torrent \
  --torrent archlinux-2026.11.01-x86_64.iso.torrent \
  --torrent kali-linux-2026.3-installer-netinst-amd64.iso.torrent \
  --policies learned,neural --rounds 3 --seed 20261128 --deadline 600 \
  --report benchmarks/live-neural-vs-learned-20261128.json
```

Three public Linux swarms, interleaved in a balanced seeded random order (`4`
`learned`-first, `5` `neural`-first), Linux, Python 3.14, 2026-11-28:

- `debian-13.8.0-amd64-netinst.iso` (758 MiB, HTTP tracker + DHT + PEX)
- `archlinux-2026.11.01-x86_64.iso` (1.23 GiB, trackerless — DHT + PEX only)
- `kali-linux-2026.3-installer-netinst-amd64.iso` (712 MiB, HTTP/HTTPS/UDP trackers + DHT + PEX)

| Torrent | Round | First | `learned` (Opus) | `neural` (`FlowNet`) | Ratio (`N / L`) |
| --- | ---: | --- | ---: | ---: | ---: |
| Debian 13.8 | 1 | `learned` | 147.1 s | **60.4 s** | **0.411** |
| Debian 13.8 | 2 | `neural` | **77.8 s** | 111.8 s | 1.437 |
| Debian 13.8 | 3 | `learned` | 149.4 s | failed (0 peers, 10 s) | — |
| Arch 2026.11.01 | 1 | `neural` | **152.9 s** | 157.2 s | 1.029 |
| Arch 2026.11.01 | 2 | `learned` | 149.7 s | **99.7 s** | **0.666** |
| Arch 2026.11.01 | 3 | `neural` | **102.2 s** | 147.6 s | 1.444 |
| Kali 2026.3 | 1 | `neural` | 34.7 s | **21.5 s** | **0.620** |
| Kali 2026.3 | 2 | `learned` | **40.6 s** | 52.6 s | 1.296 |
| Kali 2026.3 | 3 | `neural` | 50.9 s | **34.4 s** | **0.676** |

Per-torrent medians across completed runs:

| Torrent | `learned` median | `neural` median | Completed (`L` / `N`) |
| --- | ---: | ---: | --- |
| Debian 13.8 (758 MiB) | 147.1 s | **86.1 s** | 3/3 vs 2/3 |
| Arch 2026.11.01 (1.23 GiB) | 149.7 s | **147.6 s** | 3/3 vs 3/3 |
| Kali 2026.3 (712 MiB) | 40.6 s | **34.4 s** | 3/3 vs 3/3 |

Across the **8 completed pairs**: `neural` won **4/8 pairs** with an overall
**median paired ratio of `0.852×`** (range `0.411–1.444`), and achieved higher
peak sustained throughput (up to **50.7 MB/s** on Kali and **41.9 MB/s** on
Arch, vs `36.0 MB/s` and `29.7 MB/s` for `learned`). However, swarm variance
between back-to-back trials was large (up to `2.4×`), so 8 pairs are not
statistically decisive on their own.

### What live `policy_diagnostics` revealed

1. **Discovery failure on Debian R3:** `neural` exited after 10 s with
   `conns = 0`, `dht_peers = 0`, and `net_updates = 0` because both tracker and
   DHT returned zero peers on that attempt—unrelated to policy decisions.
2. **Sparse-swarm over-cutting (`explorer_cuts`):** On trackerless Arch (where
   ~200 DHT addresses failed `connect`), `neural` triggered `10–21`
   `explorer_cuts` without first checking that all transfer slots were full,
   closing scarce live peers while empty slots were still waiting on dead DHT
   addresses.
3. **Hot-loop CPU on large torrents:** `wire.py` calls `pipeline_for()` on
   every 16 KiB block (~80,000 calls on Arch), pushing `neural` CPU to
   `19.8–30.2 s` vs `12.9–21.8 s` for `learned` on the single-threaded event
   loop. Caching per-peer window decisions and gating `explorer_cuts` on full
   slots are clear next improvements.

### Follow-up live run after v2 optimizations (seed `20261129`, 3 rounds)

Applying all four fixes from v1 diagnostics (`len(active) >= concurrency` guard
on `explorer_cuts`, cached per-peer `pipeline_for()` + `predict_rate_fast()`,
stalled-peer exclusion in `_faster_goodput()`, and `>= 0.15 s` verified-window
denoising in `observe()`) produced a **9/9 clean sweep** across all three live
swarms (`18/18` completed and SHA-1 verified, including catching and banning a
live corrupt peer on Debian R3):

```bash
python benchmarks/run_live.py \
  --torrent debian-13.8.0-amd64-netinst.iso.torrent \
  --torrent archlinux-2026.11.01-x86_64.iso.torrent \
  --torrent kali-linux-2026.3-installer-netinst-amd64.iso.torrent \
  --policies learned,neural --rounds 3 --seed 20261129 --deadline 600 \
  --report benchmarks/live-neural-v2-vs-learned-20261128.json
```

| Torrent | Round | First | `learned` (Opus) | `neural` v2 (`FlowNet`) | Ratio (`N / L`) |
| --- | ---: | --- | ---: | ---: | ---: |
| Debian 13.8 (758 MiB) | 1 | `neural` | 251.9 s | **87.7 s** | **0.348** |
| Debian 13.8 | 2 | `neural` | 123.2 s | **88.7 s** | **0.720** |
| Debian 13.8 | 3 | `learned` | 268.8 s | **104.8 s** | **0.390** |
| Arch 2026.11.01 (1.23 GiB) | 1 | `learned` | 102.7 s | **68.6 s** | **0.668** |
| Arch 2026.11.01 | 2 | `neural` | 154.7 s | **109.5 s** | **0.708** |
| Arch 2026.11.01 | 3 | `neural` | 126.1 s | **75.2 s** | **0.596** |
| Kali 2026.3 (712 MiB) | 1 | `learned` | 59.8 s | **32.7 s** | **0.547** |
| Kali 2026.3 | 2 | `learned` | 44.4 s | **37.1 s** | **0.837** |
| Kali 2026.3 | 3 | `neural` | 62.2 s | **36.2 s** | **0.582** |

| Torrent | `learned` median | `neural` v2 median | Med. conns (`L` / `N`) | Med. waste (`L` / `N`) |
| --- | ---: | ---: | ---: | ---: |
| Debian 13.8 | 251.9 s | **88.7 s** | 148 / **73** | 144 / 272 KiB |
| Arch 2026.11.01 | 126.1 s | **75.2 s** | 90 / **55** | 0 / 416 KiB |
| Kali 2026.3 | 59.8 s | **36.2 s** | 86 / 87 | 96 / **64 KiB** |

- **Paired comparison (9/9 pairs):** `neural` v2 won **9 of 9 pairs** (`4/4`
  when `learned` went first, `5/5` when `neural` went first), with an overall
  **median paired ratio of `0.596×`** (40.4% faster than `learned`, range
  `0.348–0.837`).
- **Diagnostics confirmed all four fixes:** median live CPU dropped from
  `23.5–30.2 s` (v1) to **`16.36 s`** (`14.39 s` for `learned`), `explorer_cuts`
  on sparse Arch dropped from `10–21` to **`0`**, `net_ema_log_error` dropped to
  `0.34–0.67`, and Pandora's Box evictions/rotations activated cleanly once
  slots filled (`evictions: 4, rotations: 4` on Arch R1; `2 / 2` on Kali R3).

### Follow-up live run after v3 upgrades (seed `20261130`, 3 rounds)

Adding adaptive TCP connect (`2.0–3.5 s`) and unchoke (`8–12 s`) timeouts,
`p_live`-scaled dial-ahead, the scheduler-level tail silence watchdog, the
`120`-block BDP ceiling (`max_pieces` up to 6), the 3rd logistic stall-hazard
head, the O(1) `DiscoveryBandit`, and role-aware piece assignment produced a
second **9/9 clean sweep** (**18/18** combined across v2 + v3) and nearly
tripled real-world speed over `learned`:

```bash
python benchmarks/run_live.py \
  --torrent debian-13.8.0-amd64-netinst.iso.torrent \
  --torrent archlinux-2026.11.01-x86_64.iso.torrent \
  --torrent kali-linux-2026.3-installer-netinst-amd64.iso.torrent \
  --policies learned,neural --rounds 3 --seed 20261130 --deadline 600 \
  --report benchmarks/live-neural-v3-vs-learned-20261128.json
```

| Torrent | Round | First | `learned` (Opus) | `neural` v3 (`FlowNet`) | Ratio (`N / L`) | Peak (`L` / `N`) |
| --- | ---: | --- | ---: | ---: | ---: | --- |
| Debian 13.8 (758 MiB) | 1 | `neural` | 212.5 s | **38.6 s** | **0.182** | 14.3 / **54.5 MB/s** |
| Debian 13.8 | 2 | `learned` | 118.0 s | **47.2 s** | **0.400** | 9.4 / **50.7 MB/s** |
| Debian 13.8 | 3 | `neural` | 88.4 s | **48.8 s** | **0.553** | 13.1 / **40.8 MB/s** |
| Arch 2026.11.01 (1.23 GiB) | 1 | `neural` | 168.8 s | **41.0 s** | **0.243** | 20.3 / **54.5 MB/s** |
| Arch 2026.11.01 | 2 | `learned` | 198.0 s | **50.6 s** | **0.256** | 10.0 / **73.5 MB/s** |
| Arch 2026.11.01 | 3 | `learned` | 150.1 s | **51.2 s** | **0.341** | 31.1 / **43.6 MB/s** |
| Kali 2026.3 (712 MiB) | 1 | `learned` | 30.1 s | **25.3 s** | **0.838** | 37.3 / **44.6 MB/s** |
| Kali 2026.3 | 2 | `neural` | 80.8 s | **33.6 s** | **0.415** | 25.3 / **48.4 MB/s** |
| Kali 2026.3 | 3 | `neural` | 91.2 s | **22.7 s** | **0.249** | 31.9 / **51.7 MB/s** |

| Torrent | `learned` median | `neural` v3 median | Speedup | Med. waste (`L` / `N`) |
| --- | ---: | ---: | ---: | ---: |
| Debian 13.8 (758 MiB) | 118.0 s | **47.2 s** | **2.50×** | 48 / 48 KiB |
| Arch 2026.11.01 (1.23 GiB) | 168.8 s | **50.6 s** | **3.34×** | 48 / 528 KiB |
| Kali 2026.3 (712 MiB) | 80.8 s | **25.3 s** | **3.20×** | 16 / 112 KiB |

- **Overall v3 paired result (9/9 pairs):** `neural` v3 won **9 of 9 pairs**
  (`4/4` when `learned` went first, `5/5` when `neural` went first) with a
  **median paired ratio of `0.341×`** (**2.93× faster than `learned`**, range
  `0.182–0.838`), hitting up to **73.5 MB/s (~588 Mbps)** on trackerless Arch
  and catching/banning a live corrupt peer on Debian (`verify: 1`).
- **Telemetry & CPU confirmed lightweight:** Adaptive `connect_timeout_s`
  converged to `2.00–2.19 s`, zero-byte tail stalls dropped to **`0` across all
  9 runs** (with `tail_stalls = 1` cleanly rescuing Debian R2 and Kali R2),
  Pandora's Box learned `17–25` live peers (vs `3–13` for `learned`), and median
  live CPU stayed low at **`17.72 s`** vs `13.75 s` for `learned` (and lower
  than `learned` on Arch R2: `16.07 s` vs `17.04 s`).

## Tradeoffs and limits

- **Waste & connections on simulated dense swarms:** Discovering all 30 peers
  behind a 16-connection cap uses more TCP setups on `swarm-sim` (median 47–50
  vs 29–30) and early slow-probe abandons waste `544–848 KiB` per `48 MiB`
  (`1.1–1.7%`). On live v3 swarms, median waste stayed under `0.04%` of payload
  (`48 KiB` on Debian, `528 KiB` on 1.23 GiB Arch, `112 KiB` on Kali).
- **CPU cost:** Median live CPU overhead across 0.7–1.2 GiB downloads is
  ~`4 s` (`17.72 s` vs `13.75 s` for `learned`), while cutting wall-clock time
  by 60–80%.
- **Scope:** These live runs cover three Linux ISO swarms from one network on
  one evening. `heuristic` remains the default policy and `neural` stays opt-in
  via `--policy neural`.
