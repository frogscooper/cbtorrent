"""Loopback BEP 29 uTP throughput and CPU: baseline vs candidate code, TCP for context.

One seeder process and one downloader process per run, both fresh, so the CPU
time of each side is measured separately (`time.process_time()` around the
transfer in the downloader; from listener start to shutdown in the seeder).
The "lossy" network runs every uTP datagram through a separate relay process
that drops each datagram with probability --loss and delays it by --delay-ms
(each direction, seeded RNG). The "reorder" network drops nothing but delays
each datagram by --delay-ms plus a uniform 0..--jitter-ms, so later datagrams
overtake earlier ones. TCP is only measured on the clean network.

Arms are interleaved: every trial runs each arm once, in a rotated order.
With --baseline-root the same uTP arms also run against another checkout
(for example `git worktree add /tmp/base origin/improvements`).

    python benchmarks/run_utp_throughput.py --baseline-root /tmp/base \
        --report benchmarks/utp-throughput-NAME.json

Loopback says nothing about public swarms: it measures per-packet overhead and
congestion-control behaviour under a fixed, artificial loss pattern.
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
import asyncio, json, sys, time
from pathlib import Path
from cbtorrent.metainfo import Torrent
from cbtorrent.seeder import FileSource, SeedServer
async def main(tpath, src, transport):
    torrent = Torrent.load(Path(tpath)); source = FileSource(torrent, Path(src))
    utp = transport == "utp"
    server = SeedServer(torrent, source, max_clients=8, enable_utp=utp, enable_tcp=not utp)
    port = await server.start("127.0.0.1", 0)
    c0 = time.process_time()
    print(port, flush=True)
    await asyncio.get_running_loop().run_in_executor(None, sys.stdin.read)
    cpu = time.process_time() - c0
    await server.close()
    print(json.dumps(dict(cpu_seconds=cpu)), flush=True)
asyncio.run(main(*sys.argv[1:]))
"""

LEECHER = r"""
import asyncio, json, sys, time
from pathlib import Path
from cbtorrent import native, utp
from cbtorrent.client import download
from cbtorrent.metainfo import Torrent
tpath, out, port, transport = sys.argv[1], Path(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
torrent = Torrent.load(Path(tpath))
async def main():
    c0, w0 = time.process_time(), time.perf_counter()
    report = await download(torrent, [("127.0.0.1", port)], out, concurrency=1,
                            use_trackers=False, use_dht=False, use_pex=False, timeout=10,
                            piece_timeout=120, transport=transport)
    wall, cpu = time.perf_counter() - w0, time.process_time() - c0
    stats = report["transport_stats"].get(transport, {})
    print(json.dumps(dict(utp_module=utp.__file__, native=native.active(), complete=report["complete"], wall_seconds=wall,
                          cpu_seconds=cpu, wire_received_bytes=stats.get("wire_received_bytes"),
                          wire_sent_bytes=stats.get("wire_sent_bytes"),
                          wasted_payload_bytes=report["wasted_payload_bytes"])))
asyncio.run(main())
"""

# A UDP relay that forwards client<->server datagrams with seeded loss and delay.
RELAY = r"""
import asyncio, random, sys
target_port, loss, delay, jitter, seed = (int(sys.argv[1]), float(sys.argv[2]), float(sys.argv[3]),
                                          float(sys.argv[4]), int(sys.argv[5]))
rng = random.Random(seed)
stats = dict(forwarded=0, dropped=0)
async def main():
    loop = asyncio.get_running_loop()
    state = {"client": None}
    class Front(asyncio.DatagramProtocol):
        def connection_made(self, t): self.t = t
        def datagram_received(self, data, addr):
            state["client"] = addr
            relay(back_t, data, ("127.0.0.1", target_port))
    class Back(asyncio.DatagramProtocol):
        def datagram_received(self, data, addr):
            if state["client"] is not None:
                relay(front_t, data, state["client"])
    def relay(t, data, addr):
        if rng.random() < loss:
            stats["dropped"] += 1
            return
        stats["forwarded"] += 1
        wait = delay + (rng.random() * jitter if jitter > 0 else 0.0)
        if wait > 0:
            loop.call_later(wait, t.sendto, data, addr)
        else:
            t.sendto(data, addr)
    front_t, _ = await loop.create_datagram_endpoint(Front, local_addr=("127.0.0.1", 0))
    back_t, _ = await loop.create_datagram_endpoint(Back, local_addr=("127.0.0.1", 0))
    print(front_t.get_extra_info("sockname")[1], flush=True)
    await loop.run_in_executor(None, sys.stdin.read)
    print(stats["forwarded"], stats["dropped"], flush=True)
asyncio.run(main())
"""


def run_one(args, root, torrent_path, src, arm, trial, env):
    code_root = args.baseline_root if arm["code"] == "baseline" else ROOT
    penv = dict(env, PYTHONPATH=str(code_root), CBTORRENT_NATIVE=args.native)
    # `python -c` puts the working directory first on sys.path, ahead of
    # PYTHONPATH, so each arm must also run from its own checkout.
    seeder = subprocess.Popen([sys.executable, "-c", SEEDER, str(torrent_path), str(src), arm["transport"]],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=penv,
                              cwd=code_root)
    relay = None
    row = dict(arm=arm["name"], code=arm["code"], transport=arm["transport"], network=arm["network"], trial=trial)
    try:
        port = int(seeder.stdout.readline())
        if arm["network"] != "clean":
            loss, jitter = (args.loss, 0.0) if arm["network"] == "lossy" else (0.0, args.jitter_ms)
            relay = subprocess.Popen([sys.executable, "-c", RELAY, str(port), str(loss),
                                      str(args.delay_ms / 1000), str(jitter / 1000), str(args.seed + trial)],
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env)
            port = int(relay.stdout.readline())
        out = root / f"out-{arm['name']}-{trial}.bin"
        proc = subprocess.run([sys.executable, "-c", LEECHER, str(torrent_path), str(out), str(port),
                               arm["transport"]],
                              capture_output=True, text=True, timeout=args.run_timeout, env=penv,
                              cwd=code_root)
        if proc.returncode != 0:
            return dict(row, error=proc.stderr.strip().splitlines()[-1:]), None
        result = json.loads(proc.stdout.strip().splitlines()[-1])
        module = Path(result["utp_module"]).resolve()
        if not module.is_relative_to(Path(code_root).resolve()):
            return dict(row, error=[f"{arm['code']} arm imported uTP from outside its checkout"]), None
        result["utp_module"] = module.relative_to(Path(code_root).resolve()).as_posix()
        result["bytes_match"] = out.exists() and out.read_bytes() == src.read_bytes()
        if out.exists():
            out.unlink()
        row.update(result)
    except subprocess.TimeoutExpired:
        return dict(row, error=["timeout"]), None
    finally:
        seeder.stdin.close()
        try:
            seeder_out = seeder.stdout.read().strip().splitlines()
            seeder.wait(10)
            row["seeder_cpu_seconds"] = json.loads(seeder_out[-1])["cpu_seconds"] if seeder_out else None
        except (ValueError, subprocess.TimeoutExpired):
            seeder.kill()
        if relay is not None:
            relay.stdin.close()
            counts = relay.stdout.read().split()
            relay.wait(10)
            if len(counts) == 2:
                row["relay_forwarded"], row["relay_dropped"] = int(counts[0]), int(counts[1])
    return None, row


def run(args):
    env = dict(os.environ)
    arms = [dict(code="candidate", transport="tcp", network="clean")]
    for network in ("clean", "lossy", "reorder"):
        for code in (("baseline", "candidate") if args.baseline_root else ("candidate",)):
            arms.append(dict(code=code, transport="utp", network=network))
    for arm in arms:
        arm["name"] = f"{arm['code']}-{arm['transport']}-{arm['network']}"
    rows, failures = [], []
    sizes = dict(clean=args.size_mib, lossy=args.lossy_size_mib, reorder=args.lossy_size_mib)
    with tempfile.TemporaryDirectory(prefix="cbtorrent-utp-") as tmp:
        root = Path(tmp)
        sys.path.insert(0, str(ROOT))
        from cbtorrent.metainfo import create
        files = {}
        for network, size in sizes.items():
            src = root / f"src-{network}.bin"
            src.write_bytes(random.Random(args.seed + size).randbytes(size << 20))
            torrent_path = root / f"t-{network}.torrent"
            create(src, torrent_path, piece_length=args.piece_kib << 10)
            files[network] = (torrent_path, src)
        for trial in range(args.trials):
            shift = trial % len(arms)
            for arm in arms[shift:] + arms[:shift]:
                torrent_path, src = files[arm["network"]]
                failure, row = run_one(args, root, torrent_path, src, arm, trial, env)
                if failure:
                    failures.append(failure)
                    print(f"trial {trial} {arm['name']:28s} FAILED {failure.get('error')}", flush=True)
                    continue
                row["mib"] = sizes[arm["network"]]
                rows.append(row)
                print(f"trial {trial} {arm['name']:28s} {row['wall_seconds']:6.2f}s wall  "
                      f"dl cpu {row['cpu_seconds']:.2f}s  seed cpu {row.get('seeder_cpu_seconds') or 0:.2f}s",
                      flush=True)
    summary = []
    for arm in arms:
        subset = [r for r in rows if r["arm"] == arm["name"] and r["complete"]]
        if not subset:
            summary.append(dict(arm=arm["name"], successes=0, trials=args.trials))
            continue
        wall = [r["wall_seconds"] for r in subset]
        mib = sizes[arm["network"]]
        seeder_cpu = [r["seeder_cpu_seconds"] for r in subset if r.get("seeder_cpu_seconds") is not None]
        summary.append(dict(
            arm=arm["name"], code=arm["code"], transport=arm["transport"], network=arm["network"],
            mib=mib, successes=len(subset), trials=args.trials,
            median_wall_seconds=statistics.median(wall), min_wall_seconds=min(wall), max_wall_seconds=max(wall),
            median_mib_per_second=mib / statistics.median(wall),
            median_downloader_cpu_seconds=statistics.median(r["cpu_seconds"] for r in subset),
            median_seeder_cpu_seconds=statistics.median(seeder_cpu) if seeder_cpu else None,
            median_downloader_cpu_seconds_per_mib=statistics.median(r["cpu_seconds"] / mib for r in subset),
            median_seeder_cpu_seconds_per_mib=(statistics.median(c / mib for c in seeder_cpu)
                                               if seeder_cpu else None),
            median_wire_received_bytes=statistics.median(r["wire_received_bytes"] or 0 for r in subset),
            all_bytes_match=all(r["bytes_match"] for r in subset)))
    return dict(
        schema_version=1, size_mib=args.size_mib, lossy_size_mib=args.lossy_size_mib, piece_kib=args.piece_kib,
        trials=args.trials, seed=args.seed, loss=args.loss, delay_ms=args.delay_ms, jitter_ms=args.jitter_ms,
        native=args.native,
        baseline=(args.baseline_label or args.baseline_root.name) if args.baseline_root else None,
        python=platform.python_version(), platform=platform.platform(), cpu_count=os.cpu_count(),
        note=("Loopback, one seeder and one downloader process per run (concurrency=1, one connection). "
              "cpu_seconds are per process: downloader around download(), seeder from listen to shutdown. "
              "lossy = separate UDP relay process with seeded per-datagram loss and one-way delay; "
              "reorder = the same relay with no loss and delay + uniform jitter per datagram. "
              "wire bytes are BitTorrent stream bytes; uTP headers/ACKs are not counted there."),
        summary=summary, failures=failures, runs=rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--baseline-root", type=Path, help="checkout to run as the baseline uTP arms")
    parser.add_argument("--baseline-label", help="name for the baseline in the report (default: directory name)")
    parser.add_argument("--size-mib", type=int, default=64)
    parser.add_argument("--lossy-size-mib", type=int, default=16, help="file size on the lossy and reorder networks")
    parser.add_argument("--piece-kib", type=int, default=256)
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--loss", type=float, default=0.01)
    parser.add_argument("--delay-ms", type=float, default=5.0)
    parser.add_argument("--jitter-ms", type=float, default=4.0, help="extra uniform delay on the reorder network")
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument("--native", choices=("off", "auto"), default="off",
                        help="CBTORRENT_NATIVE for both processes (uTP itself is always Python)")
    parser.add_argument("--run-timeout", type=float, default=600)
    args = parser.parse_args()
    if args.report.exists():
        raise SystemExit(f"{args.report} exists; reports are exclusive writes")
    report = run(args)
    with args.report.open("x") as stream:
        json.dump(report, stream, indent=2)
        stream.write("\n")
    for item in report["summary"]:
        if not item["successes"]:
            print(f"{item['arm']:28s} 0/{item['trials']} ok")
            continue
        print(f"{item['arm']:28s} {item['successes']}/{item['trials']} ok  "
              f"{item['median_mib_per_second']:6.1f} MiB/s  dl cpu {item['median_downloader_cpu_seconds']:.2f}s  "
              f"seed cpu {item['median_seeder_cpu_seconds'] or 0:.2f}s")
    if report["failures"]:
        print(f"{len(report['failures'])} failed runs recorded in the report")


if __name__ == "__main__":
    main()
