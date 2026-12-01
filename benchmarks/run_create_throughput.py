"""Torrent creation (`cbtorrent create`) speed: old sequential hashing vs new.

Arms, each run in a fresh process:
    legacy  frozen pre-change metainfo.create (tests/legacy_create.py), Python
    python  current create with CBTORRENT_NATIVE=off (hashlib thread pool)
    native  current create with CBTORRENT_NATIVE=require (Zig workers, SHA-NI)

Scenarios: one large file, and a tree of many small files plus a few larger
ones. Each (scenario, piece length, cache) cell runs every arm per trial in a
rotated order. "cold" drops the payload's pages with posix_fadvise(DONTNEED)
right before timing (no root needed; a best effort, not a full cache drop);
"warm" reads the payload once first. Every arm's .torrent must be byte-identical
to legacy's, or the run is recorded as a failure.

    python benchmarks/run_create_throughput.py --report benchmarks/create-throughput-NAME.json

The payload is written below --workdir (default ~/.cache), which should be a
real disk, not tmpfs, for the cold numbers to mean anything. It is deleted
afterwards. Local disk numbers say nothing about other machines' disks.
"""
import argparse
import hashlib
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
ARMS = ("legacy", "python", "native")

CHILD = r"""
import json, os, resource, sys, time
from pathlib import Path
sys.path.insert(0, sys.argv[5])
arm, source, out, plen, cache = sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3]), int(sys.argv[4]), sys.argv[6]
from cbtorrent import native
from cbtorrent.metainfo import create
from legacy_create import legacy_create
files = [source] if source.is_file() else [Path(d) / n for d, _, ns in os.walk(source) for n in ns]
for path in files:
    fd = os.open(path, os.O_RDONLY)
    try:
        if cache == "cold":
            os.fsync(fd)
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
        else:
            while os.read(fd, 1 << 22):
                pass
    finally:
        os.close(fd)
fn = legacy_create if arm == "legacy" else create
c0, w0 = resource.getrusage(resource.RUSAGE_SELF), time.perf_counter()
fn(source, out, piece_length=plen)
wall = time.perf_counter() - w0
c1 = resource.getrusage(resource.RUSAGE_SELF)
# ru_maxrss survives exec on Linux (it would report the parent's peak); VmHWM does not.
hwm = None
try:
    with open("/proc/self/status") as status:
        hwm = next(int(line.split()[1]) for line in status if line.startswith("VmHWM:"))
except (OSError, StopIteration):
    pass
print(json.dumps(dict(native=native.active(), wall_seconds=wall,
                      cpu_seconds=(c1.ru_utime + c1.ru_stime) - (c0.ru_utime + c0.ru_stime),
                      peak_rss_kib=hwm)))
"""


def make_single(root, size, rng):
    path = root / "single.bin"
    with path.open("wb") as stream:
        left = size
        while left:
            n = min(left, 16 << 20)
            stream.write(rng.randbytes(n))
            left -= n
    return path, 1, size


def make_tree(root, count, rng):
    tree = root / "tree"
    total = 0
    for i in range(count):
        sub = tree / f"d{i % 37:02d}" / f"e{i % 5}"
        sub.mkdir(parents=True, exist_ok=True)
        # Mostly 0-128 KiB, a few empty files, plus a handful of 8-32 MiB files.
        if i % 1000 == 999:
            size = rng.randrange(8 << 20, 32 << 20)
        elif i % 97 == 0:
            size = 0
        else:
            size = rng.randrange(1, 128 << 10)
        (sub / f"f{i:05d}.dat").write_bytes(rng.randbytes(size))
        total += size
    return tree, count, total


def fs_type(path):
    try:
        out = subprocess.run(["stat", "-f", "-c", "%T", str(path)], capture_output=True, text=True, timeout=10)
        return out.stdout.strip() or None
    except (OSError, subprocess.SubprocessError):
        return None


def summary(values):
    return dict(n=len(values), median=statistics.median(values), min=min(values), max=max(values),
                mean=statistics.fmean(values)) if values else dict(n=0)


def run(args):
    workdir = Path(args.workdir).expanduser()
    workdir.mkdir(parents=True, exist_ok=True)
    env_base = dict(os.environ, PYTHONPATH=str(ROOT))
    rng = random.Random(args.seed)
    rows, failures = [], []
    sys.path.insert(0, str(ROOT))
    from cbtorrent import native
    status = native.status()
    if not status["active"]:
        raise SystemExit(f"native core required for this benchmark: {status['error']}")
    with tempfile.TemporaryDirectory(prefix="cbtorrent-create-", dir=workdir) as tmp:
        root = Path(tmp)
        scenarios = []
        if args.single_gib:
            path, nfiles, size = make_single(root, int(args.single_gib * (1 << 30)), rng)
            scenarios.append(("single", path, nfiles, size))
        if args.tree_files:
            path, nfiles, size = make_tree(root, args.tree_files, rng)
            scenarios.append(("tree", path, nfiles, size))
        os.sync()
        pieces = [int(p) for p in args.piece_lengths.split(",")]
        caches = args.caches.split(",")
        for name, source, nfiles, size in scenarios:
            for plen in pieces:
                for cache in caches:
                    for trial in range(args.trials):
                        order = ARMS[trial % 3:] + ARMS[:trial % 3]
                        digests = {}
                        for arm in order:
                            out = root / f"{name}-{plen}-{cache}-{trial}-{arm}.torrent"
                            mode = "off" if arm in ("legacy", "python") else "require"
                            env = dict(env_base, CBTORRENT_NATIVE=mode)
                            cell = dict(scenario=name, files=nfiles, bytes=size, piece_length=plen,
                                        cache=cache, trial=trial, arm=arm)
                            proc = subprocess.run(
                                [sys.executable, "-c", CHILD, arm, str(source), str(out), str(plen),
                                 str(ROOT / "tests"), cache],
                                env=env, capture_output=True, text=True, timeout=args.timeout)
                            if proc.returncode != 0:
                                failures.append(dict(cell, error=proc.stderr.strip()[-2000:]))
                                print(f"FAIL {cell}: {proc.stderr.strip()[-300:]}", file=sys.stderr)
                                continue
                            result = json.loads(proc.stdout.strip().splitlines()[-1])
                            digests[arm] = hashlib.sha256(out.read_bytes()).hexdigest()
                            out.unlink()
                            result.update(cell, torrent_sha256=digests[arm],
                                          mib_per_s=size / (1 << 20) / result["wall_seconds"])
                            rows.append(result)
                            print(f"{name} {plen >> 10}KiB {cache} t{trial} {arm}: "
                                  f"{result['wall_seconds']:.3f}s {result['mib_per_s']:.0f} MiB/s "
                                  f"cpu {result['cpu_seconds']:.2f}s", file=sys.stderr)
                        if len(set(digests.values())) > 1:
                            failures.append(dict(scenario=name, piece_length=plen, cache=cache, trial=trial,
                                                 error="torrent bytes differ between arms", digests=digests))
        fs = fs_type(root)
    cells = {}
    for row in rows:
        key = (row["scenario"], row["piece_length"], row["cache"], row["arm"])
        cells.setdefault(key, []).append(row)
    table = []
    for (scenario, plen, cache, arm), group in sorted(cells.items()):
        legacy = cells.get((scenario, plen, cache, "legacy"), [])
        entry = dict(scenario=scenario, piece_length=plen, cache=cache, arm=arm,
                     wall_seconds=summary([r["wall_seconds"] for r in group]),
                     cpu_seconds=summary([r["cpu_seconds"] for r in group]),
                     mib_per_s_median=statistics.median(r["mib_per_s"] for r in group),
                     peak_rss_kib_max=max((r["peak_rss_kib"] or 0) for r in group))
        if legacy:
            entry["speedup_vs_legacy_median"] = (statistics.median(r["wall_seconds"] for r in legacy)
                                                 / entry["wall_seconds"]["median"])
        table.append(entry)
    return dict(
        benchmark="create_throughput", seed=args.seed, trials=args.trials,
        arms=list(ARMS), caches=caches, piece_lengths=pieces,
        scenarios=[dict(name=n, files=f, bytes=b) for n, _, f, b in scenarios],
        host=dict(platform=platform.platform(), python=sys.version.split()[0], cpus=os.cpu_count(),
                  workdir_fs=fs, sha1_accelerated=status["sha1_accelerated"],
                  openssl=__import__("ssl").OPENSSL_VERSION),
        cold_cache_method="posix_fadvise(POSIX_FADV_DONTNEED) on every payload file before timing",
        hash_threads=max(1, min(8, os.cpu_count() or 1)),
        summary=table, failures=failures, rows=rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument("--single-gib", type=float, default=2.0)
    parser.add_argument("--tree-files", type=int, default=6000)
    parser.add_argument("--piece-lengths", default=f"{256 << 10},{4 << 20}")
    parser.add_argument("--caches", default="warm,cold")
    parser.add_argument("--workdir", default="~/.cache")
    parser.add_argument("--timeout", type=float, default=900)
    args = parser.parse_args()
    report = run(args)
    with args.report.open("x") as stream:  # exclusive: never overwrite evidence
        json.dump(report, stream, indent=1)
        stream.write("\n")
    for entry in report["summary"]:
        print(f"{entry['scenario']:6} {entry['piece_length'] >> 10:5} KiB {entry['cache']:4} {entry['arm']:6} "
              f"median {entry['wall_seconds']['median']:.3f}s  {entry['mib_per_s_median']:.0f} MiB/s  "
              f"x{entry.get('speedup_vs_legacy_median', 1):.2f}")
    print(f"failures: {len(report['failures'])}")


if __name__ == "__main__":
    main()
