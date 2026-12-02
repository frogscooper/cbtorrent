"""Downloader CPU outside the data plane: loopback profile and paired benchmark.

A swarm-shaped loopback fixture: full seeders, partial seeders that gain pieces
over time and announce HAVE, and dead addresses (closed ports) in the peer
list. All seeders run in one separate process with the native core when it is
built. The downloader uses CLI-like scheduling (FlowNet, concurrency=4,
max_connections=64), so its Python scheduling, bookkeeping, and asyncio
wakeups show up next to framing and hashing.

Profile one download in this process (CBTORRENT_NATIVE picks the core):

    CBTORRENT_NATIVE=require python benchmarks/profile_download.py profile --top 40

Paired, interleaved comparison of two source trees (each download in a fresh
process; the baseline tree is any checkout, e.g. a `git worktree` of the base):

    python benchmarks/profile_download.py compare --baseline /path/to/base/tree \\
        --trials 5 --report benchmarks/download-cpu-NAME.json

Partial seeders are reset to their starting pieces before every download.
--rate-kib throttles each seeder connection (with --delay-ms as a round-trip
stand-in) so the download is network-bound like a public swarm; 0 is
unthrottled and CPU-bound. Loopback never stands in for public-swarm speed.
"""
import argparse
import json
import os
import platform
import random
import statistics
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

SEEDER = r"""
import asyncio, copy, random, sys
from pathlib import Path
from cbtorrent.metainfo import Torrent
from cbtorrent.seeder import FileSource, SeedServer
async def main(tpath, src, full, partial, share, have_interval, seed, rate, delay):
    torrent = Torrent.load(Path(tpath)); source = FileSource(torrent, Path(src))
    rng = random.Random(int(seed)); count = len(torrent.hashes)
    limits = dict(rate=float(rate), delay=float(delay))
    servers, growing = [], []
    for _ in range(int(full)):
        servers.append(SeedServer(torrent, source, max_clients=64, **limits))
    for _ in range(int(partial)):
        part = copy.copy(source)
        part.verified = set(rng.sample(range(count), int(count * float(share))))
        server = SeedServer(torrent, part, max_clients=64, **limits)
        servers.append(server)
        growing.append((server, part, frozenset(part.verified)))
    ports = [await s.start() for s in servers]
    print(" ".join(map(str, ports)), flush=True)
    async def grow():
        # Partial seeders keep finishing pieces, so the downloader sees HAVE traffic.
        while True:
            await asyncio.sleep(float(have_interval))
            for server, part, _ in growing:
                if len(part.verified) < count:
                    index = rng.choice([i for i in range(count) if i not in part.verified])
                    part.verified.add(index)
                    await server.have(index)
    task = asyncio.create_task(grow()) if growing and float(have_interval) > 0 else None
    loop = asyncio.get_running_loop()
    # One line per download: restore every partial seeder to its starting pieces,
    # so each trial sees the same swarm rather than one that filled up earlier.
    while await loop.run_in_executor(None, sys.stdin.readline):
        for _, part, initial in growing:
            part.verified.clear()
            part.verified.update(initial)
        print("reset", flush=True)
    if task: task.cancel()
asyncio.run(main(*sys.argv[1:]))
"""

LEECHER = r"""
import asyncio, json, sys, time
from pathlib import Path
from cbtorrent import native
from cbtorrent.client import download
from cbtorrent.metainfo import Torrent
tpath, out, ports, dead = sys.argv[1], Path(sys.argv[2]), [int(p) for p in sys.argv[3].split(",")], sys.argv[4]
dead = [int(p) for p in dead.split(",")] if dead else []
torrent = Torrent.load(Path(tpath))
peers = [("127.0.0.1", p) for p in ports] + [("127.0.0.1", p) for p in dead]
async def main():
    c0, w0 = time.process_time(), time.perf_counter()
    report = await download(torrent, peers, out, use_trackers=False, use_dht=False, use_pex=False,
                            timeout=10, piece_timeout=60)
    wall, cpu = time.perf_counter() - w0, time.process_time() - c0
    return dict(package=str(Path(native.__file__).resolve().parent.parent),
                native=native.active(), complete=report["complete"], wall_seconds=wall, cpu_seconds=cpu,
                protocol_overhead_bytes=report["protocol_overhead_bytes"],
                wasted_payload_bytes=report["wasted_payload_bytes"],
                policy_seconds=report.get("policy_seconds"), connections=report.get("connections"))
if len(sys.argv) > 5:
    import cProfile, pstats
    profiler = cProfile.Profile()
    result = profiler.runcall(asyncio.run, main())
    profiler.dump_stats(sys.argv[5])
else:
    result = asyncio.run(main())
print(json.dumps(result))
"""


def dead_ports(count):
    """Loopback ports with nothing listening (bound then closed, so refused)."""
    import socket
    ports, socks = [], []
    for _ in range(count):
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        socks.append(sock)
        ports.append(sock.getsockname()[1])
    for sock in socks:
        sock.close()
    return ports


class Fixture:
    def __init__(self, args, root, env, piece_kib, rate_kib):
        sys.path.insert(0, str(ROOT))
        from cbtorrent.metainfo import create
        self.src = root / "src.bin"
        self.src.write_bytes(random.Random(args.seed).randbytes(args.size_mib << 20))
        self.torrent = root / f"t-{piece_kib}.torrent"
        create(self.src, self.torrent, piece_length=piece_kib << 10)
        self.seeder = subprocess.Popen(
            [sys.executable, "-c", SEEDER, str(self.torrent), str(self.src), str(args.full),
             str(args.partial), str(args.share), str(args.have_interval), str(args.seed),
             str(rate_kib * 1024), str(args.delay_ms / 1000)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
            env=dict(env, PYTHONPATH=str(ROOT), CBTORRENT_NATIVE="auto"))
        self.ports = self.seeder.stdout.readline().split()
        if len(self.ports) != args.full + args.partial:
            self.close()
            raise SystemExit("seeder process failed to start")
        self.dead = [str(p) for p in dead_ports(args.dead)]

    def leech(self, tree, out, mode, env, profile=None):
        self.seeder.stdin.write("reset\n")
        self.seeder.stdin.flush()
        if self.seeder.stdout.readline().strip() != "reset":
            raise SystemExit("seeder process stopped")
        argv = [sys.executable, "-c", LEECHER, str(self.torrent), str(out), ",".join(self.ports),
                ",".join(self.dead)]
        if profile is not None:
            argv.append(str(profile))
        # `python -c` puts the working directory first on sys.path, so run in
        # the tree itself; otherwise this checkout's package would shadow it.
        proc = subprocess.run(argv, capture_output=True, text=True, timeout=600, cwd=str(tree),
                              env=dict(env, PYTHONPATH=str(tree), CBTORRENT_NATIVE=mode))
        if proc.returncode != 0:
            return None, (proc.stderr.strip().splitlines() or ["exit %d" % proc.returncode])[-1]
        result = json.loads(proc.stdout.strip().splitlines()[-1])
        if Path(result.pop("package")) != Path(tree).resolve():
            raise SystemExit(f"downloader imported cbtorrent from the wrong tree, not {tree}")
        result["bytes_match"] = out.read_bytes() == self.src.read_bytes()
        out.unlink()
        return result, None

    def close(self):
        self.seeder.stdin.close()
        self.seeder.wait(10)


def profile(args):
    import pstats
    env = dict(os.environ)
    mode = env.get("CBTORRENT_NATIVE", "auto")
    with tempfile.TemporaryDirectory(prefix="cbtorrent-profile-") as tmp:
        root = Path(tmp)
        fixture = Fixture(args, root, env, args.piece_kib, args.rate_kib)
        try:
            dump = (args.dump or root / "profile.pstats").resolve()
            result, error = fixture.leech(Path(args.tree).resolve(), root / "out.bin", mode, env, profile=dump)
        finally:
            fixture.close()
        if error:
            raise SystemExit(error)
        print(json.dumps(result))
        print(f"{1000 * result['cpu_seconds'] / args.size_mib:.2f} ms CPU per MiB (profiled)")
        stats = pstats.Stats(str(dump))
        stats.sort_stats(args.sort).print_stats(args.top)
        by_file = {}
        for (filename, _, _), (_, _, tottime, _, _) in stats.stats.items():
            key = filename.rsplit("/", 1)[-1] if "cbtorrent" in filename else (
                "asyncio" if "asyncio" in filename else ("builtins" if filename == "~" else "other stdlib"))
            by_file[key] = by_file.get(key, 0.0) + tottime
        total = sum(by_file.values())
        for key, seconds in sorted(by_file.items(), key=lambda kv: -kv[1])[:12]:
            print(f"{seconds:7.3f}s {100 * seconds / total:5.1f}%  {key}")


def compare(args):
    if args.report.exists():
        raise SystemExit(f"{args.report} exists; reports are exclusive writes")
    env = dict(os.environ)
    trees = dict(baseline=Path(args.baseline).resolve(), candidate=ROOT)
    modes = dict(python="off", native="require")
    rows, failures = [], []
    scenarios = [(rate, piece) for rate in args.rate_kib for piece in args.piece_kib]
    for rate_kib, piece_kib in scenarios:
        with tempfile.TemporaryDirectory(prefix="cbtorrent-dlcpu-") as tmp:
            root = Path(tmp)
            fixture = Fixture(args, root, env, piece_kib, rate_kib)
            try:
                for trial in range(args.trials):
                    order = [(arm, mode) for mode in modes for arm in trees]
                    random.Random(f"{args.seed}-{rate_kib}-{piece_kib}-{trial}").shuffle(order)
                    for arm, mode in order:
                        row = dict(rate_kib=rate_kib, piece_kib=piece_kib, trial=trial, arm=arm, mode=mode)
                        result, error = fixture.leech(trees[arm], root / f"out-{trial}-{arm}-{mode}.bin",
                                                      modes[mode], env)
                        if error or not result["complete"] or not result["bytes_match"]:
                            failures.append(dict(row, error=error or "incomplete or mismatched output"))
                            print(f"{rate_kib} KiB/s {piece_kib} KiB trial {trial} {arm:9s} {mode:6s} "
                                  f"FAILED: {error}", flush=True)
                            continue
                        if (mode == "native") != result["native"]:
                            raise SystemExit(f"{arm}: native core state does not match mode {mode}")
                        rows.append(dict(row, **result))
                        print(f"{rate_kib} KiB/s {piece_kib} KiB trial {trial} {arm:9s} {mode:6s} "
                              f"{result['wall_seconds']:.2f}s wall "
                              f"{result['cpu_seconds']:.2f}s cpu", flush=True)
            finally:
                fixture.close()
    summary = []
    for rate_kib, piece_kib, mode in ((r, k, m) for r, k in scenarios for m in modes):
        scenario = dict(rate_kib=rate_kib, piece_kib=piece_kib, mode=mode)
        for arm in trees:
            subset = [r for r in rows if r["rate_kib"] == rate_kib and r["piece_kib"] == piece_kib
                      and r["arm"] == arm and r["mode"] == mode]
            if not subset:
                continue
            cpu = [r["cpu_seconds"] for r in subset]
            wall = [r["wall_seconds"] for r in subset]
            summary.append(dict(
                **scenario, arm=arm, successes=len(subset), trials=args.trials,
                median_cpu_seconds=statistics.median(cpu), min_cpu_seconds=min(cpu), max_cpu_seconds=max(cpu),
                median_cpu_ms_per_mib=1000 * statistics.median(cpu) / args.size_mib,
                median_wall_seconds=statistics.median(wall), min_wall_seconds=min(wall),
                max_wall_seconds=max(wall),
                protocol_overhead_bytes=sorted({r["protocol_overhead_bytes"] for r in subset}),
                wasted_payload_bytes=sorted({r["wasted_payload_bytes"] for r in subset})))
        pairs = []
        for trial in range(args.trials):
            pair = {r["arm"]: r for r in rows if r["rate_kib"] == rate_kib and r["piece_kib"] == piece_kib
                    and r["trial"] == trial and r["mode"] == mode}
            if len(pair) == 2:
                pairs.append(pair["candidate"]["cpu_seconds"] / pair["baseline"]["cpu_seconds"])
        if pairs:
            summary.append(dict(**scenario, arm="candidate/baseline", pairs=len(pairs),
                                median_cpu_ratio=statistics.median(pairs),
                                min_cpu_ratio=min(pairs), max_cpu_ratio=max(pairs)))
    baseline_rev = subprocess.run(["git", "-C", str(trees["baseline"]), "rev-parse", "HEAD"],
                                  capture_output=True, text=True).stdout.strip() or None
    report = dict(
        schema_version=1, size_mib=args.size_mib, piece_kib=args.piece_kib, rate_kib=args.rate_kib,
        trials=args.trials, seed=args.seed,
        fixture=dict(full_seeders=args.full, partial_seeders=args.partial, partial_share=args.share,
                     have_interval_seconds=args.have_interval, dead_addresses=args.dead,
                     delay_ms=args.delay_ms, rate_kib_note="per seeder connection; 0 is unthrottled",
                     reset="partial seeders restored to their starting pieces before every download"),
        baseline_revision=baseline_rev,
        python=platform.python_version(), platform=platform.platform(), cpu_count=os.cpu_count(),
        note=("Loopback; seeders in one separate process (native core), throttled per connection when "
              "rate_kib > 0. Each download runs in a fresh process with FlowNet, concurrency=4, "
              "max_connections=64. Arm and mode order is shuffled per trial. cpu_seconds is the downloader "
              "process only (process_time). Measures per-block, per-piece, and per-wakeup overhead, not "
              "public-swarm speed."),
        summary=summary, failures=failures, runs=rows)
    with args.report.open("x") as stream:
        json.dump(report, stream, indent=2)
        stream.write("\n")
    for item in summary:
        if "median_cpu_ratio" in item:
            print(f"{item['rate_kib']:5d} KiB/s {item['piece_kib']:4d} KiB {item['mode']:6s} candidate/baseline CPU ratio median {item['median_cpu_ratio']:.3f} "
                  f"({item['min_cpu_ratio']:.3f}-{item['max_cpu_ratio']:.3f}, {item['pairs']} pairs)")
        else:
            print(f"{item['rate_kib']:5d} KiB/s {item['piece_kib']:4d} KiB {item['mode']:6s} {item['arm']:9s} {item['successes']}/{item['trials']} ok  "
                  f"cpu {item['median_cpu_seconds']:.2f}s ({item['median_cpu_ms_per_mib']:.1f} ms/MiB)  "
                  f"wall {item['median_wall_seconds']:.2f}s")
    if failures:
        print(f"{len(failures)} failed runs recorded in the report")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("profile", "compare"):
        p = sub.add_parser(name)
        p.add_argument("--size-mib", type=int, default=256)
        if name == "profile":
            p.add_argument("--piece-kib", type=int, default=64)
            p.add_argument("--rate-kib", type=int, default=0, help="per-connection seeder rate, 0 = unthrottled")
        else:
            p.add_argument("--rate-kib", type=int, nargs="+", default=[0, 512],
                           help="per-connection seeder rates to run, 0 = unthrottled")
            p.add_argument("--piece-kib", type=int, nargs="+", default=[64, 256])
        p.add_argument("--full", type=int, default=4, help="full seeders")
        p.add_argument("--partial", type=int, default=28, help="partial seeders")
        p.add_argument("--share", type=float, default=0.5, help="pieces each partial seeder starts with")
        p.add_argument("--have-interval", type=float, default=0.05,
                       help="seconds between each partial seeder's new HAVE (0 disables)")
        p.add_argument("--dead", type=int, default=200, help="closed loopback ports in the peer list")
        p.add_argument("--delay-ms", type=float, default=0.0, help="per-request reply delay (RTT stand-in)")
        p.add_argument("--seed", type=int, default=2026)
        if name == "profile":
            p.add_argument("--top", type=int, default=40)
            p.add_argument("--sort", default="tottime")
            p.add_argument("--dump", type=Path, help="also keep the raw pstats file here")
            p.add_argument("--tree", default=str(ROOT), help="source tree whose downloader is profiled")
        else:
            p.add_argument("--baseline", required=True, help="source tree to compare against")
            p.add_argument("--trials", type=int, default=5)
            p.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    (profile if args.command == "profile" else compare)(args)


if __name__ == "__main__":
    main()
