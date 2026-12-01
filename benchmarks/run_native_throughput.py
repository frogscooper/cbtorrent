"""CPU-bound downloader throughput: Zig data plane vs pure Python.

Unthrottled loopback, so the downloader's CPU (not an injected rate limit) is
the bottleneck. Four seeders run in one separate process with identical
settings for every trial; only the downloader's CBTORRENT_NATIVE changes.
Modes alternate order per trial, and each download runs in a fresh process.
Also times a resume rehash of the finished file in each mode. With
--encryption require, every connection uses MSE/PE RC4 on both sides.

    python benchmarks/run_native_throughput.py --report benchmarks/native-throughput-NAME.json

Localhost throughput says nothing about public swarms, where the network is
usually the bottleneck; it measures per-byte and per-block overhead.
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
import asyncio, sys
from pathlib import Path
from cbtorrent.metainfo import Torrent
from cbtorrent.seeder import FileSource, SeedServer
async def main(tpath, src, n, encryption):
    torrent = Torrent.load(Path(tpath)); source = FileSource(torrent, Path(src))
    servers = [SeedServer(torrent, source, max_clients=64, encryption=encryption) for _ in range(int(n))]
    ports = [await s.start() for s in servers]
    print(" ".join(map(str, ports)), flush=True)
    await asyncio.get_running_loop().run_in_executor(None, sys.stdin.read)
asyncio.run(main(*sys.argv[1:]))
"""

LEECHER = r"""
import asyncio, json, shutil, sys, time
from pathlib import Path
from cbtorrent import native
from cbtorrent.client import download
from cbtorrent.metainfo import Torrent
from cbtorrent.storage import Storage
tpath, out, ports = sys.argv[1], Path(sys.argv[2]), [int(p) for p in sys.argv[3].split(",")]
encryption = sys.argv[4]
torrent = Torrent.load(Path(tpath))
async def main():
    c0, w0 = time.process_time(), time.perf_counter()
    report = await download(torrent, [("127.0.0.1", p) for p in ports], out, concurrency=4,
                            use_trackers=False, use_dht=False, use_pex=False, timeout=10, piece_timeout=60,
                            encryption=encryption)
    wall, cpu = time.perf_counter() - w0, time.process_time() - c0
    resume_out = out.with_name(out.name + ".resume")
    part = resume_out.with_name(resume_out.name + ".part")
    shutil.copyfile(out, part)
    w1 = time.perf_counter()
    storage = Storage(torrent, resume_out, resume=True)
    rehash = time.perf_counter() - w1
    verified = len(storage.verified)
    storage.close()
    part.unlink()
    print(json.dumps(dict(native=native.active(), complete=report["complete"], wall_seconds=wall,
                          cpu_seconds=cpu, rehash_seconds=rehash, rehash_verified=verified,
                          protocol_overhead_bytes=report["protocol_overhead_bytes"],
                          wasted_payload_bytes=report["wasted_payload_bytes"])))
asyncio.run(main())
"""


def run(args):
    env = dict(os.environ, PYTHONPATH=str(ROOT))
    rows, failures = [], []
    with tempfile.TemporaryDirectory(prefix="cbtorrent-throughput-") as tmp:
        root = Path(tmp)
        sys.path.insert(0, str(ROOT))
        from cbtorrent.metainfo import create
        for piece_kib in args.piece_kib:
            src = root / f"src-{piece_kib}.bin"
            src.write_bytes(random.Random(args.seed + piece_kib).randbytes(args.size_mib << 20))
            torrent_path = root / f"t-{piece_kib}.torrent"
            torrent = create(src, torrent_path, piece_length=piece_kib << 10)
            seeder = subprocess.Popen([sys.executable, "-c", SEEDER, str(torrent_path), str(src), "4",
                                       args.encryption],
                                      stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
                                      env=dict(env, CBTORRENT_NATIVE="auto"))
            try:
                ports = seeder.stdout.readline().split()
                if len(ports) != 4:
                    raise SystemExit("seeder process failed to start")
                for trial in range(args.trials):
                    for mode in (("off", "auto") if trial % 2 == 0 else ("auto", "off")):
                        out = root / f"out-{piece_kib}-{trial}-{mode}.bin"
                        proc = subprocess.run(
                            [sys.executable, "-c", LEECHER, str(torrent_path), str(out), ",".join(ports),
                             args.encryption],
                            capture_output=True, text=True, timeout=600,
                            env=dict(env, CBTORRENT_NATIVE=mode))
                        row = dict(piece_kib=piece_kib, trial=trial, mode="native" if mode == "auto" else "python")
                        if proc.returncode != 0:
                            failures.append(dict(row, error=proc.stderr.strip().splitlines()[-1:]))
                            continue
                        result = json.loads(proc.stdout.strip().splitlines()[-1])
                        if mode == "auto" and not result["native"]:
                            raise SystemExit("native mode requested but libcbcore did not load; build it first")
                        result["bytes_match"] = out.read_bytes() == src.read_bytes()
                        out.unlink()
                        rows.append(dict(row, **result))
                        print(f"{piece_kib:5d} KiB  trial {trial}  {row['mode']:6s}  "
                              f"{result['wall_seconds']:.2f}s wall  {result['cpu_seconds']:.2f}s cpu", flush=True)
            finally:
                seeder.stdin.close()
                seeder.wait(10)
            del torrent
    summary = []
    for piece_kib in args.piece_kib:
        for mode in ("python", "native"):
            subset = [r for r in rows if r["piece_kib"] == piece_kib and r["mode"] == mode and r["complete"]]
            if not subset:
                continue
            wall = [r["wall_seconds"] for r in subset]
            summary.append(dict(
                piece_kib=piece_kib, mode=mode, successes=len(subset), trials=args.trials,
                median_wall_seconds=statistics.median(wall), min_wall_seconds=min(wall), max_wall_seconds=max(wall),
                median_mib_per_second=args.size_mib / statistics.median(wall),
                median_cpu_seconds=statistics.median(r["cpu_seconds"] for r in subset),
                median_rehash_seconds=statistics.median(r["rehash_seconds"] for r in subset),
                protocol_overhead_bytes=sorted({r["protocol_overhead_bytes"] for r in subset}),
                wasted_payload_bytes=sorted({r["wasted_payload_bytes"] for r in subset}),
                all_bytes_match=all(r["bytes_match"] for r in subset)))
    return dict(
        schema_version=2, size_mib=args.size_mib, trials=args.trials, seed=args.seed,
        encryption=args.encryption,
        python=platform.python_version(), platform=platform.platform(), cpu_count=os.cpu_count(),
        note=("Unthrottled loopback, 4 seeders in one separate process (native), downloader in a fresh "
              "process per trial with concurrency=4. Measures per-byte/per-block overhead, not swarm speed. "
              "cpu_seconds is the downloader process only; rehash is a resume of the finished file."),
        summary=summary, failures=failures, runs=rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--size-mib", type=int, default=512)
    parser.add_argument("--piece-kib", type=int, nargs="+", default=[64, 256, 1024])
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument("--encryption", choices=("off", "require"), default="off",
                        help="MSE/PE on every connection (seeders and downloader)")
    args = parser.parse_args()
    if args.report.exists():
        raise SystemExit(f"{args.report} exists; reports are exclusive writes")
    report = run(args)
    with args.report.open("x") as stream:
        json.dump(report, stream, indent=2)
        stream.write("\n")
    for item in report["summary"]:
        print(f"{item['piece_kib']:5d} KiB {item['mode']:6s} {item['successes']}/{item['trials']} ok  "
              f"{item['median_mib_per_second']:.0f} MiB/s  cpu {item['median_cpu_seconds']:.2f}s  "
              f"rehash {item['median_rehash_seconds']:.2f}s")
    if report["failures"]:
        print(f"{len(report['failures'])} failed runs recorded in the report")


if __name__ == "__main__":
    main()
