"""Seeder-side upload cost: CPU seconds and MiB/s of one SeedServer process.

Unthrottled loopback. Each run starts a fresh seeder process (one SeedServer,
CBTORRENT_NATIVE set per arm) and several downloader processes that each fetch
the whole payload from it at the same time. The downloaders always use the
same settings (native core when built), so only the seeder changes between
arms. Arms are the product of seeder mode (python/native) and encryption
(off/require); their order rotates every trial so drift is spread evenly.

The seeder reports its own process CPU time (user + system, every thread)
between the moment the downloaders are started and the moment the last one
exits, so start-up hashing of the payload is excluded. Throughput is
downloaders x payload / (last downloader end - first downloader start), with
both times taken inside the downloader processes around download().

    python benchmarks/run_upload_throughput.py --report benchmarks/upload-throughput-NAME.json

With --baseline-root DIR (a checkout of other code, e.g. a `git worktree` of
the base branch with its native library built), every arm also runs with the
seeder imported from DIR, interleaved with the current code in the same
trials, so before/after numbers share one machine state. Downloaders always
run the current code.

With --profile DIR, each seeder writes a cProfile dump there instead (slower;
for finding hot spots, not for the numbers). Localhost results measure
per-block and per-byte overhead, not public-swarm upload speed.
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
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

SEEDER = r"""
import asyncio, json, resource, sys, time
from pathlib import Path
from cbtorrent import native
from cbtorrent.metainfo import Torrent
from cbtorrent.seeder import FileSource, SeedServer
tpath, src, encryption, profile = sys.argv[1:5]
async def main():
    torrent = Torrent.load(Path(tpath)); source = FileSource(torrent, Path(src))
    server = SeedServer(torrent, source, max_clients=64, encryption=encryption)
    port = await server.start()
    loop = asyncio.get_running_loop()
    print(json.dumps(dict(port=port, native=native.active(),
                          package=str(Path(native.__file__).resolve().parent))), flush=True)
    await loop.run_in_executor(None, sys.stdin.readline)  # "go"
    r0 = resource.getrusage(resource.RUSAGE_SELF)
    await loop.run_in_executor(None, sys.stdin.readline)  # "done"
    r1 = resource.getrusage(resource.RUSAGE_SELF)
    user, system = r1.ru_utime - r0.ru_utime, r1.ru_stime - r0.ru_stime
    print(json.dumps(dict(cpu_seconds=user + system, user_seconds=user, system_seconds=system,
                          uploaded_bytes=server.metrics.uploaded_bytes,
                          wire_sent_bytes=server.metrics.wire_sent_bytes, errors=server.errors)), flush=True)
    await server.close(); source.close()
if profile != "-":
    import cProfile
    cProfile.run("asyncio.run(main())", profile)
else:
    asyncio.run(main())
"""

LEECHER = r"""
import asyncio, json, sys, time
from pathlib import Path
from cbtorrent.client import download
from cbtorrent.metainfo import Torrent
tpath, out, port, encryption = sys.argv[1], Path(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
torrent = Torrent.load(Path(tpath))
async def main():
    start = time.time()
    report = await download(torrent, [("127.0.0.1", port)], out, concurrency=1,
                            use_trackers=False, use_dht=False, use_pex=False, timeout=20,
                            piece_timeout=120, encryption=encryption)
    print(json.dumps(dict(start=start, end=time.time(), complete=report["complete"])))
asyncio.run(main())
"""


def one_run(args, root, torrent_path, src, mode, encryption, tag, env, seeder_root):
    profile = str(args.profile / f"seeder-{tag}.prof") if args.profile else "-"
    seeder = subprocess.Popen([sys.executable, "-c", SEEDER, str(torrent_path), str(src), encryption, profile],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                              cwd=seeder_root,  # `python -c` puts the cwd first on sys.path
                              env=dict(env, PYTHONPATH=str(seeder_root),
                                       CBTORRENT_NATIVE="require" if mode == "native" else "off"))
    leechers = []
    try:
        hello = json.loads(seeder.stdout.readline() or "null") if seeder.poll() is None else None
        if not hello:
            raise RuntimeError("seeder failed to start: " + seeder.stderr.read().strip()[-300:])
        if hello["native"] != (mode == "native"):
            raise RuntimeError("seeder native mode does not match the arm")
        if Path(hello["package"]).resolve() != (Path(seeder_root) / "cbtorrent").resolve():
            raise RuntimeError(f"seeder imported {hello['package']}, not {seeder_root}")
        seeder.stdin.write("go\n")
        seeder.stdin.flush()
        outs = [root / f"out-{tag}-{i}.bin" for i in range(args.downloaders)]
        leechers = [subprocess.Popen([sys.executable, "-c", LEECHER, str(torrent_path), str(out),
                                      str(hello["port"]), encryption],
                                     stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, cwd=ROOT,
                                     env=dict(env, CBTORRENT_NATIVE="auto"))
                    for out in outs]
        results, errors = [], []
        for proc in leechers:
            stdout, stderr = proc.communicate(timeout=900)
            if proc.returncode != 0:
                errors.append((stderr.strip().splitlines() or ["?"])[-1])
            else:
                results.append(json.loads(stdout.strip().splitlines()[-1]))
        seeder.stdin.write("done\n")
        seeder.stdin.flush()
        stats = json.loads(seeder.stdout.readline())
        seeder.stdin.close()
        seeder.wait(30)
        match = all(out.read_bytes() == src.read_bytes() for out in outs if out.exists()) and not errors
        for out in outs:
            out.unlink(missing_ok=True)
        if errors or not all(r["complete"] for r in results):
            return None, dict(errors=errors[:4], seeder_errors=stats["errors"][:4])
        wall = max(r["end"] for r in results) - min(r["start"] for r in results)
        total_mib = args.downloaders * args.size_mib
        return dict(wall_seconds=wall, mib_per_second=total_mib / wall,
                    seeder_cpu_seconds=stats["cpu_seconds"],
                    seeder_user_seconds=stats["user_seconds"], seeder_system_seconds=stats["system_seconds"],
                    seeder_cpu_seconds_per_gib=stats["cpu_seconds"] / (total_mib / 1024),
                    uploaded_bytes=stats["uploaded_bytes"], wire_sent_bytes=stats["wire_sent_bytes"],
                    seeder_errors=len(stats["errors"]), bytes_match=match), None
    finally:
        for proc in leechers:
            if proc.poll() is None:
                proc.kill()
        if seeder.poll() is None:
            seeder.kill()
        seeder.wait()


def run(args):
    env = dict(os.environ, PYTHONPATH=str(ROOT))
    codes = {"current": ROOT}
    if args.baseline_root:
        codes["baseline"] = args.baseline_root.resolve()
    arms = [(code, mode, enc) for enc in args.encryption for mode in args.modes for code in codes]
    rows, failures = [], []
    with tempfile.TemporaryDirectory(prefix="cbtorrent-upload-") as tmp:
        root = Path(tmp)
        sys.path.insert(0, str(ROOT))
        from cbtorrent.metainfo import create
        src = root / "src.bin"
        src.write_bytes(random.Random(args.seed).randbytes(args.size_mib << 20))
        torrent_path = root / "t.torrent"
        create(src, torrent_path, piece_length=args.piece_kib << 10)
        for trial in range(args.trials):
            shift = trial % len(arms)
            for code, mode, enc in arms[shift:] + arms[:shift]:
                row = dict(trial=trial, code=code, seeder=mode, encryption=enc)
                tag = f"{trial}-{code}-{mode}-{enc}"
                try:
                    result, failure = one_run(args, root, torrent_path, src, mode, enc, tag, env, codes[code])
                except (RuntimeError, subprocess.TimeoutExpired, json.JSONDecodeError) as error:
                    result, failure = None, dict(errors=[str(error)[:300]])
                if result is None:
                    failures.append(dict(row, **failure))
                    print(f"trial {trial}  {code:8s} {mode:6s} {enc:7s}  FAILED {failure}", flush=True)
                    continue
                rows.append(dict(row, **result))
                print(f"trial {trial}  {code:8s} {mode:6s} {enc:7s}  {result['mib_per_second']:7.0f} MiB/s  "
                      f"seeder cpu {result['seeder_cpu_seconds']:.2f}s "
                      f"(user {result['seeder_user_seconds']:.2f} sys {result['seeder_system_seconds']:.2f})", flush=True)
    summary = []
    for code, mode, enc in arms:
        subset = [r for r in rows if r["code"] == code and r["seeder"] == mode and r["encryption"] == enc]
        if not subset:
            continue
        rate = [r["mib_per_second"] for r in subset]
        cpu = [r["seeder_cpu_seconds_per_gib"] for r in subset]
        summary.append(dict(
            code=code, seeder=mode, encryption=enc, successes=len(subset), trials=args.trials,
            median_mib_per_second=statistics.median(rate), min_mib_per_second=min(rate),
            max_mib_per_second=max(rate),
            median_seeder_cpu_seconds_per_gib=statistics.median(cpu),
            min_seeder_cpu_seconds_per_gib=min(cpu), max_seeder_cpu_seconds_per_gib=max(cpu),
            median_seeder_user_seconds_per_gib=statistics.median(
                r["seeder_user_seconds"] / (r["uploaded_bytes"] / 2**30) for r in subset),
            median_seeder_system_seconds_per_gib=statistics.median(
                r["seeder_system_seconds"] / (r["uploaded_bytes"] / 2**30) for r in subset),
            median_wall_seconds=statistics.median(r["wall_seconds"] for r in subset),
            all_bytes_match=all(r["bytes_match"] for r in subset),
            seeder_errors=sum(r["seeder_errors"] for r in subset)))
    return dict(
        schema_version=1, size_mib=args.size_mib, piece_kib=args.piece_kib, downloaders=args.downloaders,
        trials=args.trials, seed=args.seed, label=args.label, git=_git_head(ROOT),
        baseline_git=_git_head(args.baseline_root) if args.baseline_root else None,
        python=platform.python_version(), platform=platform.platform(), cpu_count=os.cpu_count(),
        note=("Unthrottled loopback. One fresh SeedServer process per run (CBTORRENT_NATIVE per arm) "
              "serves `downloaders` concurrent downloader processes (native when built), each fetching "
              "the whole payload over one connection. seeder_cpu_seconds is the seeder process's "
              "user+system CPU (getrusage, all threads) while the downloaders ran (start-up hashing excluded). mib_per_second is "
              "downloaders*size / (last end - first start). Arms (code x seeder mode x encryption) rotate order per trial. Measures "
              "per-block/per-byte upload overhead, not public-swarm speed."),
        summary=summary, failures=failures, runs=rows)


def _git_head(root):
    try:
        return subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=root, capture_output=True,
                              text=True, timeout=10).stdout.strip() or None
    except OSError:
        return None


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--label", default="", help="free-form note stored in the report (e.g. before/after)")
    parser.add_argument("--size-mib", type=int, default=256)
    parser.add_argument("--piece-kib", type=int, default=256)
    parser.add_argument("--downloaders", type=int, default=4)
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument("--modes", nargs="+", choices=("python", "native"), default=["python", "native"])
    parser.add_argument("--encryption", nargs="+", choices=("off", "require"), default=["off", "require"])
    parser.add_argument("--baseline-root", type=Path,
                        help="also run every arm with the seeder imported from this checkout")
    parser.add_argument("--profile", type=Path, help="write one cProfile dump per seeder run into this directory")
    args = parser.parse_args()
    if args.report.exists():
        raise SystemExit(f"{args.report} exists; reports are exclusive writes")
    if args.profile:
        args.profile.mkdir(parents=True, exist_ok=True)
    started = time.time()
    report = run(args)
    report["elapsed_seconds"] = time.time() - started
    with args.report.open("x") as stream:
        json.dump(report, stream, indent=2)
        stream.write("\n")
    for item in report["summary"]:
        print(f"{item['code']:8s} {item['seeder']:6s} {item['encryption']:7s} {item['successes']}/{item['trials']} ok  "
              f"{item['median_mib_per_second']:.0f} MiB/s  "
              f"seeder {item['median_seeder_cpu_seconds_per_gib']:.2f} cpu-s/GiB "
              f"(user {item['median_seeder_user_seconds_per_gib']:.2f}, "
              f"sys {item['median_seeder_system_seconds_per_gib']:.2f})")
    if report["failures"]:
        print(f"{len(report['failures'])} failed runs recorded in the report")


if __name__ == "__main__":
    main()
