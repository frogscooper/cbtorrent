"""Paired magnet start-up benchmark: time to verified metadata and to the first
verified payload piece, against loopback swarms with slow, unresponsive,
rejecting, lying, and non-BEP 9 peers.

Run from the checkout:
    python benchmarks/run_magnet.py --trials 5 --report benchmarks/NEW.json \
        --variant before=/path/to/old/checkout --variant after=.

Each trial runs in a fresh subprocess that imports `cbtorrent` from the given
variant's checkout, so two implementations are compared on identical fixtures
in a randomized, interleaved order. The scripted peers come from this checkout's
tests/magnet_peers.py. These are accelerated local fixtures, not a claim about
public swarms.
"""
import argparse
import asyncio
import json
import os
import platform
import random
import statistics
import subprocess
import sys
import tempfile
from pathlib import Path
from time import perf_counter

HERE = Path(__file__).resolve().parent.parent

# Peer list order is the dial order: bad peers first is the worst case for a
# fetcher that tries peers one at a time.
SCENARIOS = {
    "clean": ["seed", "seed", "seed"],
    "unresponsive-first": ["silent"] * 5 + ["seed"],
    "slow-metadata-first": ["slow"] * 3 + ["seed"],
    "stalled-first": ["mute"] * 3 + ["seed"],
    "no-bep9-first": ["no-bep9"] * 4 + ["seed"],
    "rejecting-first": ["reject"] * 3 + ["seed"],
    "lying-first": ["lie", "lie", "seed", "seed"],
    "mixed": ["silent", "mute", "lie", "no-bep9", "slow", "reject", "seed", "seed"],
}
SLOW_DELAY = 0.75  # seconds per metadata block from a "slow" peer


async def trial(scenario):
    sys.path.insert(0, str(HERE / "tests"))
    from magnet_peers import FakeMetadataPeer, make_large_info_source
    from cbtorrent import native
    from cbtorrent.client import DownloadError
    from cbtorrent.magnet import Magnet, download_magnet
    from cbtorrent.metainfo import create
    from cbtorrent.seeder import FileSource, SeedServer

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        source_dir = make_large_info_source(root)
        torrent = create(source_dir, root / "many.torrent", piece_length=16384)
        source = FileSource(torrent, source_dir)
        closers, peers = [], []
        try:
            for kind in SCENARIOS[scenario]:
                if kind == "seed":
                    seeder = SeedServer(torrent, source)
                    port = await seeder.start("127.0.0.1", 0)
                    closers.append(seeder.close)
                    peers.append(("127.0.0.1", port))
                else:
                    mode, delay = ("honest", SLOW_DELAY) if kind == "slow" else (kind, 0.0)
                    fake = FakeMetadataPeer(torrent.info_bytes, torrent.info_hash, mode, delay=delay,
                                            num_pieces=len(torrent.hashes))
                    await fake.start()
                    closers.append(fake.close)
                    peers.append(fake.address)
            magnet = Magnet.parse(f"magnet:?xt=urn:btih:{torrent.info_hash.hex()}&dn=bench")
            first = []
            started = perf_counter()

            def progress(done, total):
                if done and not first:
                    first.append(perf_counter() - started)

            row = dict(scenario=scenario, native=native.active(), metadata_size=len(torrent.info_bytes))
            try:
                report = await download_magnet(
                    magnet, peers, root / "out", metadata_timeout=60.0, timeout=15.0,
                    piece_timeout=30.0, use_trackers=False, listen_host="127.0.0.1",
                    progress=progress)
                ok = all((root / "out" / p.name).read_bytes() == p.read_bytes() for p in source_dir.iterdir())
                row.update(complete=bool(report["complete"]) and ok,
                           error=None if ok else "payload differs from fixture")
            except DownloadError as error:
                report = error.report
                row.update(complete=False, error=str(error)[:300])
            metadata = report.get("metadata", {})
            row.update(
                metadata_seconds=metadata.get("elapsed_seconds"),
                first_piece_seconds=first[0] if first else None,
                completion_seconds=report.get("completion_seconds"),
                metadata_connections=metadata.get("connections"),
                metadata_wire_received_bytes=metadata.get("wire_received_bytes"),
                metadata_wire_sent_bytes=metadata.get("wire_sent_bytes"),
                metadata_hash_failures=metadata.get("hash_failures"),
                metadata_banned=metadata.get("metadata_banned"),
                metadata_duplicate_blocks=metadata.get("metadata_duplicate_blocks"),
            )
            return row
        finally:
            for close in reversed(closers):
                await close()
            source.close()


def run_child(variant_root, scenario):
    env = dict(os.environ, PYTHONPATH=str(Path(variant_root).resolve()))
    done = subprocess.run([sys.executable, __file__, "--child", scenario], env=env,
                          capture_output=True, text=True, timeout=180)
    if done.returncode:
        return dict(scenario=scenario, complete=False, error=done.stderr.strip()[-300:])
    return json.loads(done.stdout.strip().splitlines()[-1])


def summarize(values):
    values = [v for v in values if v is not None]
    if not values:
        return None
    return dict(n=len(values), median=statistics.median(values), min=min(values), max=max(values))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--child", help=argparse.SUPPRESS)
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--seed", type=int, default=20261201)
    parser.add_argument("--variant", action="append", default=[], metavar="NAME=CHECKOUT")
    parser.add_argument("--scenario", action="append", choices=sorted(SCENARIOS))
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    if args.child:
        print(json.dumps(asyncio.run(trial(args.child))))
        return
    variants = dict(v.split("=", 1) for v in args.variant) or {"current": str(HERE)}
    scenarios = args.scenario or list(SCENARIOS)
    rng = random.Random(args.seed)
    rows = []
    for scenario in scenarios:
        for number in range(args.trials):
            order = list(variants)
            rng.shuffle(order)
            for name in order:
                row = run_child(variants[name], scenario)
                row.update(variant=name, trial=number)
                rows.append(row)
                print(f"{scenario:22} {name:8} #{number} complete={row.get('complete')} "
                      f"metadata={row.get('metadata_seconds')} first_piece={row.get('first_piece_seconds')}",
                      file=sys.stderr)
    summary = {}
    for scenario in scenarios:
        for name in variants:
            sample = [r for r in rows if r["scenario"] == scenario and r["variant"] == name]
            summary[f"{scenario}/{name}"] = dict(
                trials=len(sample), failures=sum(not r.get("complete") for r in sample),
                metadata_seconds=summarize([r.get("metadata_seconds") for r in sample]),
                first_piece_seconds=summarize([r.get("first_piece_seconds") for r in sample]),
                completion_seconds=summarize([r.get("completion_seconds") for r in sample]),
                metadata_wire_received_bytes=summarize([r.get("metadata_wire_received_bytes") for r in sample]),
                metadata_connections=summarize([r.get("metadata_connections") for r in sample]))
    def revision(checkout):
        done = subprocess.run(["git", "-C", checkout, "rev-parse", "HEAD"], capture_output=True, text=True)
        dirty = subprocess.run(["git", "-C", checkout, "status", "--porcelain", "--", "cbtorrent"],
                               capture_output=True, text=True).stdout.strip()
        return done.stdout.strip() + ("+uncommitted" if dirty else "")
    report = dict(schema_version=1, benchmark="magnet-startup", seed=args.seed, trials=args.trials,
                  variants={name: revision(path) for name, path in variants.items()}, scenarios={s: SCENARIOS[s] for s in scenarios},
                  slow_delay_seconds=SLOW_DELAY, python=platform.python_version(),
                  platform=platform.platform(), native_mode=os.environ.get("CBTORRENT_NATIVE", "auto"),
                  summary=summary, rows=rows)
    text = json.dumps(report, indent=2)
    if args.report:
        with open(args.report, "x") as handle:  # exclusive: never overwrite a report
            handle.write(text + "\n")
    else:
        print(text)


if __name__ == "__main__":
    main()
