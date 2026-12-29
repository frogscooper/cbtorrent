import argparse
import asyncio
import json
import sys
from pathlib import Path

from .benchmark import run_benchmark
from .client import DownloadError, download, loopback_host
from .dht import DhtDiscovery
from .dht_cache import DhtCache, default_dht_cache_path
from .lsd import LsdDiscovery
from .diagnostics import describe_error, install_reset_filter
from .metainfo import Torrent, create
from .magnet import Magnet, load_source, download_magnet
from .metrics import Metrics
from .policy import FlowNetPolicy
from .priors import NetworkPriors, default_network_priors_path
from .ratelimit import RateLimiter
from .seeder import FileSource, SeedServer
from .portmap import PortMapper
from .tracker import announce


def piece_length_arg(value):
    if value == "auto":
        return value
    try:
        return int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("piece length must be a byte count or 'auto'") from None


def endpoint(value):
    try:
        host, port = value.rsplit(":", 1)
        port = int(port)
        if not host or not 1 <= port <= 65535:
            raise ValueError
        return host.strip("[]"), port
    except ValueError:
        raise argparse.ArgumentTypeError("peer must be HOST:PORT (IPv6: [ADDRESS]:PORT)")


async def seed_file(args):
    torrent = Torrent.load(args.torrent)
    source = FileSource(torrent, args.file)
    metrics = Metrics()
    metrics.start()
    ul_limiter = RateLimiter(args.max_upload_rate) if args.max_upload_rate else None
    server = SeedServer(torrent, source, metrics=metrics, max_clients=args.max_clients,
                        encryption=args.encryption, enable_utp=(args.transport != "tcp"),
                        upload_limiter=ul_limiter)
    started = set()
    next_updates = {}
    port = 0
    discovery = mapper = lsd = None

    async def update(url, event):
        try:
            result = await announce(url, torrent.info_hash, server.peer_id, port=port,
                                    uploaded=metrics.uploaded_bytes, event=event)
            started.add(url)
            next_updates[url] = asyncio.get_running_loop().time() + result.interval
        except (OSError, ValueError, asyncio.TimeoutError) as error:
            print(f"Tracker: {url}: {describe_error(error)}", file=sys.stderr)
            next_updates[url] = asyncio.get_running_loop().time() + 60

    install_reset_filter()
    try:
        port = await server.start(args.listen_host, args.port)
        if not args.no_port_mapping and not loopback_host(args.listen_host):
            def mapped(mapping):
                nonlocal port
                port = mapping.external_port
                if discovery is not None:
                    discovery.port = port
                print(f"Port mapping: {mapping.method} external port {port}", flush=True)
            mapper = PortMapper(port, on_mapped=mapped)
            mapper.start()
        if not args.no_dht and not torrent.private:
            dht_cache = None if args.no_dht_cache else DhtCache(default_dht_cache_path())
            discovery = DhtDiscovery(torrent, port, metrics,
                                     bootstrap=args.dht_bootstrap, bind_host=args.listen_host,
                                     cache=dht_cache)
            discovery.start()
        if not args.no_lsd and not torrent.private:
            interface = None if args.listen_host in ("", "0.0.0.0", "::") or ":" in args.listen_host else args.listen_host
            lsd = LsdDiscovery(torrent, port, metrics, interface=interface)
            lsd.start()
        print(f"Seeding {torrent.name} on {args.listen_host}:{port}", flush=True)
        urls = torrent.trackers[:8] if not args.no_trackers else ()
        await asyncio.gather(*(update(url, "started") for url in urls))
        while True:
            await asyncio.sleep(1)
            for url in urls:
                if next_updates[url] <= asyncio.get_running_loop().time():
                    await update(url, "" if url in started else "started")
    finally:
        if discovery is not None:
            await discovery.close()
        if lsd is not None:
            await lsd.close()
        await server.close()
        if mapper is not None:
            await mapper.close()
        source.close()
        if started:
            await asyncio.gather(*(update(url, "stopped") for url in tuple(started)))


HEADLESS_COMMANDS = frozenset({"download", "seed", "create", "inspect", "verify", "benchmark", "gui"})


def normalize_argv(argv):
    """Rewrite argv so GUI is the default launch path.

    Empty argv → gui (idle). Bare torrent path → gui with that torrent.
    Explicit headless commands and -h/--help are left unchanged.
    """
    argv = list(argv)
    if not argv:
        return ["gui"]
    if argv[0] in ("-h", "--help"):
        return argv
    if argv[0] not in HEADLESS_COMMANDS and not argv[0].startswith("-"):
        return ["gui"] + argv
    return argv


def parse_rate(value):
    """Parse a byte/s rate like '500000', '512K', '5M', or '2MiB' (0 = unlimited)."""
    text = value.strip()
    if not text:
        raise argparse.ArgumentTypeError("empty rate")
    multipliers = (
        ("gib", 1 << 30), ("mib", 1 << 20), ("kib", 1 << 10),
        ("gb", 10 ** 9), ("mb", 10 ** 6), ("kb", 10 ** 3),
        ("g", 1 << 30), ("m", 1 << 20), ("k", 1 << 10), ("b", 1),
    )
    low = text.lower()
    mult = 1
    num = text
    for suffix, factor in multipliers:
        if low.endswith(suffix):
            mult = factor
            num = text[:-len(suffix)].strip()
            break
    try:
        rate = float(num) * mult
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"invalid rate: {value!r}") from error
    if rate < 0:
        raise argparse.ArgumentTypeError("rate must be >= 0")
    return rate


def parse_file_selection(value):
    """Parse 0-based file indices/ranges like '0,2-4' into a sorted list of ints."""
    selected = set()
    for part in value.split(","):
        token = part.strip()
        if not token:
            continue
        if "-" in token:
            lo_s, hi_s = token.split("-", 1)
            lo, hi = int(lo_s.strip()), int(hi_s.strip())
            if lo < 0 or hi < lo:
                raise argparse.ArgumentTypeError(f"invalid file range: {token!r}")
            selected.update(range(lo, hi + 1))
        else:
            idx = int(token)
            if idx < 0:
                raise argparse.ArgumentTypeError(f"invalid file index: {token!r}")
            selected.add(idx)
    if not selected:
        raise argparse.ArgumentTypeError("empty file selection")
    return sorted(selected)


def build_parser():
    parser = argparse.ArgumentParser(
        description=(
        "Desktop GUI is the default (run with no arguments).\n"
        "Use a subcommand for headless/CLI: download, seed, create, inspect, verify, benchmark, gui."))
    commands = parser.add_subparsers(dest="command", required=False)
    get = commands.add_parser("download", help="download and share verified pieces")
    get.add_argument("torrent", help=".torrent path or quoted v1 magnet URI")
    get.add_argument("--metadata-timeout", type=float, default=60.0)
    get.add_argument("--metadata-cache-dir", type=Path, help="verified magnet metadata cache directory")
    get.add_argument("--no-metadata-cache", action="store_true", help="fetch magnet metadata each run")
    get.add_argument("--peer", type=endpoint, action="append", default=[])
    get.add_argument("--output", type=Path, required=True,
                     help="destination file, or new root directory for a multi-file torrent")
    get.add_argument("--select-files", type=parse_file_selection, default=None,
                     help="0-based file indices or ranges to download (e.g. '0,2-4'; see 'inspect')")
    get.add_argument("--max-download-rate", type=parse_rate, default=0.0,
                     help="download cap in bytes/s (e.g. '5M', '500K'; 0 = unlimited)")
    get.add_argument("--max-upload-rate", type=parse_rate, default=0.0,
                     help="upload cap in bytes/s (e.g. '2M', '250K'; 0 = unlimited)")
    get.add_argument("--sequential", action="store_true",
                     help="download pieces in ascending order (streaming/preview friendly)")
    get.add_argument("--bind", dest="bind_host", default=None,
                     help="IPv4/IPv6 literal to bind listeners to (overrides --listen-host)")
    get.add_argument("--timeout", type=float, default=15.0)
    get.add_argument("--piece-timeout", type=float, default=120.0)
    get.add_argument("--pipeline", type=int, default=8)
    get.add_argument("--concurrency", type=int, default=4)
    get.add_argument("--max-connections", type=int, default=64)
    get.add_argument("--peer-retries", type=int, default=2,
                     help="reconnections per peer after temporary failures (0..8)")
    get.add_argument("--retry-delay", type=float, default=0.5,
                     help="initial retry backoff in seconds")
    get.add_argument("--no-endgame", action="store_true")
    get.add_argument("--no-pex", action="store_true", help="disable peer exchange discovery")
    get.add_argument("--no-webseeds", action="store_true", help="disable BEP 19 HTTP(S) webseed downloads")
    get.add_argument("--endgame-delay", type=float, default=1.0,
                     help="seconds without block progress before a tail helper")
    get.add_argument("--endgame-budget", type=int, default=2 * 1024 * 1024,
                     help="maximum reserved helper-request bytes per download")
    get.add_argument("--policy", choices=("flownet",), default="flownet")
    get.add_argument("--network-priors", action="store_true",
                     help="load and save opt-in non-identifying local link priors for FlowNet")
    get.add_argument("--network-priors-path", type=Path,
                     help="custom JSON file for --network-priors")
    get.add_argument("--encryption", choices=("off", "auto", "prefer", "require"), default="auto",
                     help="MSE/PE protocol encryption mode (default: auto)")
    get.add_argument("--transport", choices=("tcp", "auto", "utp"), default="auto",
                     help="peer transport: tcp, auto (TCP with BEP 29 uTP fallback), or utp")
    get.add_argument("--resume", action="store_true")
    get.add_argument("--no-trackers", action="store_true")
    get.add_argument("--listen-host", default="0.0.0.0")
    get.add_argument("--no-ipv6", action="store_true",
                     help="IPv4 only: no IPv6 listener, DHT, tracker announces, or discovered IPv6 peers")
    get.add_argument("--port", type=int, default=0)
    get.add_argument("--progress", action="store_true")
    get.add_argument("--report", type=Path)
    seed = commands.add_parser("seed", help="verify and seed a file or directory until Ctrl+C")
    seed.add_argument("torrent", type=Path)
    seed.add_argument("--file", type=Path, required=True,
                      help="complete file, or root directory containing the torrent files")
    seed.add_argument("--listen-host", default="0.0.0.0")
    seed.add_argument("--port", type=int, default=6881)
    seed.add_argument("--max-clients", type=int, default=32)
    seed.add_argument("--max-upload-rate", type=parse_rate, default=0.0,
                      help="upload cap in bytes/s (e.g. '2M', '250K'; 0 = unlimited)")
    seed.add_argument("--encryption", choices=("off", "auto", "require"), default="auto",
                      help="inbound MSE/PE encryption policy (default: auto)")
    seed.add_argument("--transport", choices=("tcp", "auto"), default="auto",
                      help="listen on tcp only or tcp + BEP 29 uTP (default: auto)")
    seed.add_argument("--no-trackers", action="store_true")
    make = commands.add_parser("create", help="create v1 torrent metadata from a file or directory")
    make.add_argument("file", type=Path)
    make.add_argument("--output", type=Path, required=True)
    make.add_argument("--tracker", action="append", default=[])
    make.add_argument("--node", type=endpoint, action="append", default=[],
                      help="include a DHT bootstrap HOST:PORT in the torrent (repeatable)")
    make.add_argument("--piece-length", type=piece_length_arg, default=256 * 1024,
                      help="bytes per piece, or 'auto' (power of two >= 256 KiB, <= ~2000 pieces); "
                           "default 262144")
    info = commands.add_parser("inspect", help="show torrent metadata")
    info.add_argument("torrent", type=Path)
    check = commands.add_parser(
        "verify", help="read-only hash check of a completed download (exit 0 ok, 1 bad/missing, 2 error)")
    check.add_argument("torrent", type=Path)
    check.add_argument("--file", type=Path, required=True,
                       help="downloaded file, or root directory containing the torrent files")
    check.add_argument("--json", action="store_true", help="print the full JSON report")
    check.add_argument("--report", type=Path, help="also save the JSON report (new file only)")
    check.add_argument("--progress", action="store_true", help="print hashing progress to stderr")
    bench = commands.add_parser("benchmark", help="paired local-TCP heuristic/bandit trials")
    bench.add_argument("--trials", type=int, default=3)
    bench.add_argument("--size-mib", type=float, default=1)
    bench.add_argument("--seed", type=int, default=2026)
    bench.add_argument("--suite", choices=("baseline", "development", "validation", "throughput",
                                         "recovery-development", "recovery-validation", "time-validation"), default="baseline")
    bench.add_argument("--policies", default="flownet")
    bench.add_argument("--report", type=Path)
    gui = commands.add_parser("gui", help="open the desktop progress window (default when no command)")
    gui.add_argument("torrent", type=lambda value: value if value.lower().startswith("magnet:") else Path(value), nargs="?")
    gui.add_argument("--metadata-timeout", type=float, default=None,
                     help="override the saved magnet wait (seconds) for this run")
    gui.add_argument("--peer", type=endpoint, action="append", default=[])
    gui.add_argument("--output", type=Path)
    gui.add_argument("--policy", choices=("flownet",), default="flownet")
    gui.add_argument("--timeout", type=float, default=15.0)
    gui.add_argument("--piece-timeout", type=float, default=120.0)
    gui.add_argument("--pipeline", type=int, default=8)
    gui.add_argument("--concurrency", type=int, default=4)
    gui.add_argument("--max-connections", type=int, default=None,
                     help="override the saved connection limit for this run")
    gui.add_argument("--resume", action="store_true")
    gui.add_argument("--no-trackers", action="store_true")
    gui.add_argument("--listen-host", default="0.0.0.0")
    gui.add_argument("--port", type=int, default=None,
                     help="override the saved listening port for this run")
    for command in (get, seed, gui):
        command.add_argument("--no-port-mapping", action="store_true",
                             help="do not ask the router (NAT-PMP/UPnP) to forward the listen port")
        command.add_argument("--no-dht", action="store_true", help="disable IPv4 DHT discovery and announcements")
        command.add_argument("--no-dht-cache", action="store_true", help="do not read or save persistent DHT routing contacts")
        command.add_argument("--dht-bootstrap", type=endpoint, action="append", default=None,
                             help="DHT bootstrap HOST:PORT (repeatable; replaces built-in bootstrap nodes)")
        command.add_argument("--no-lsd", action="store_true",
                             help="disable BEP 14 Local Service Discovery (LAN multicast; never used for private torrents)")
    return parser


def write_report(path, report):
    if path:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("x", encoding="utf-8") as stream:
            json.dump(report, stream, indent=2)
            stream.write("\n")


def run_verify(args):
    """Exit 0 when complete and correct, 1 for bad or missing pieces, 2 for usage/IO errors."""
    from .verify import format_report, stderr_progress, verify_payload
    try:
        if args.report is not None and (args.report.exists() or args.report.is_symlink()):
            raise FileExistsError(f"report already exists: {args.report}")
        torrent = Torrent.load(args.torrent)
        report = verify_payload(torrent, args.file,
                                progress=stderr_progress if args.progress else None)
        if args.report is not None:
            # Exclusive create; unlike other reports, never create parent directories.
            with args.report.open("x", encoding="utf-8") as stream:
                json.dump(report, stream, indent=2)
                stream.write("\n")
    except (OSError, ValueError, OverflowError) as error:
        print(f"verify: {describe_error(error)}", file=sys.stderr)
        return 2
    print(json.dumps(report, indent=2) if args.json else format_report(report))
    return 0 if report["complete"] else 1


def main(argv=None):
    argv = normalize_argv(sys.argv[1:] if argv is None else argv)
    args = build_parser().parse_args(argv)
    if not args.command:
        args = build_parser().parse_args(["gui"])
    if args.command == "verify":
        return run_verify(args)
    try:
        report_path = getattr(args, "report", None)
        if report_path and report_path.exists():
            raise FileExistsError(f"report already exists: {report_path}")
        if args.command == "gui":
            from .gui import run as run_gui
            return run_gui(
                # Flags override saved Preferences for this run; None keeps the saved value.
                args.torrent, args.output, peers=args.peer, resume=args.resume,
                use_trackers=False if args.no_trackers else None, listen_host=args.listen_host,
                use_dht=False if args.no_dht else None, dht_bootstrap=args.dht_bootstrap,
                use_lsd=False if args.no_lsd else None, listen_port=args.port, timeout=args.timeout,
                piece_timeout=args.piece_timeout, pipeline=args.pipeline,
                concurrency=args.concurrency, max_connections=args.max_connections,
                policy_name=args.policy, metadata_timeout=args.metadata_timeout,
                port_mapping=False if args.no_port_mapping else None,
                use_dht_cache=not args.no_dht_cache)
        if args.command == "download":
            torrent = load_source(args.torrent)
            args.output.parent.mkdir(parents=True, exist_ok=True)
            priors = (NetworkPriors(args.network_priors_path or default_network_priors_path())
                      if args.network_priors or args.network_priors_path else None)
            policy = FlowNetPolicy(priors=priors)
            def progress(done, total):
                print(f"{done}/{total} verified bytes", file=sys.stderr)
            from .bans import PeerBans, default_ban_path
            runner = download_magnet if isinstance(torrent, Magnet) else download
            extra = {"metadata_timeout": args.metadata_timeout} if isinstance(torrent, Magnet) else {}
            if isinstance(torrent, Magnet) and not args.no_metadata_cache:
                from .metadata_cache import MetadataCache, default_cache_path
                extra["metadata_cache"] = MetadataCache(args.metadata_cache_dir or default_cache_path())
            if not args.no_dht and not args.no_dht_cache and not isinstance(torrent, Magnet):
                extra["dht_cache"] = DhtCache(default_dht_cache_path())
            if args.select_files is not None and not isinstance(torrent, Magnet):
                extra["selected_files"] = args.select_files
            extra["max_download_rate"] = args.max_download_rate
            extra["max_upload_rate"] = args.max_upload_rate
            extra["sequential"] = args.sequential
            if args.bind_host:
                extra["bind_host"] = args.bind_host
            report = asyncio.run(runner(
                torrent, args.peer, args.output, timeout=args.timeout, piece_timeout=args.piece_timeout,
                pipeline=args.pipeline, concurrency=args.concurrency, max_connections=args.max_connections,
                resume=args.resume, policy=policy, use_trackers=not args.no_trackers,
                use_dht=not args.no_dht, dht_bootstrap=args.dht_bootstrap,
                peer_retries=args.peer_retries, retry_delay=args.retry_delay,
                endgame=not args.no_endgame, endgame_delay=args.endgame_delay,
                endgame_budget=args.endgame_budget,
                use_pex=not args.no_pex, use_lsd=not args.no_lsd, port_mapping=not args.no_port_mapping,
                use_webseeds=not args.no_webseeds,
                encryption=args.encryption, transport=args.transport,
                listen_host=args.listen_host, listen_port=args.port, ipv6=not args.no_ipv6,
                bans=PeerBans(default_ban_path()),
                progress=progress if args.progress else None, **extra))
        elif args.command == "seed":
            asyncio.run(seed_file(args))
            return 0
        elif args.command == "create":
            torrent = create(args.file, args.output, piece_length=args.piece_length,
                             trackers=args.tracker, nodes=args.node)
            print(f"Created {args.output} ({torrent.info_hash.hex()})")
            return 0
        elif args.command == "inspect":
            torrent = Torrent.load(args.torrent)
            report = dict(name=torrent.name, length=torrent.length, piece_length=torrent.piece_length,
                          pieces=len(torrent.hashes), info_hash=torrent.info_hash.hex(), trackers=torrent.trackers,
                          private=torrent.private, nodes=torrent.nodes)
            if torrent.multi_file:
                report["files"] = [
                    dict(index=idx, path="/".join(f.path), length=f.length, offset=f.offset,
                         padding=bool(f.padding))
                    for idx, f in enumerate(torrent.files)
                ]
        else:
            def progress(scenario, trial, policy, metrics):
                print(f"{scenario} trial {trial} {policy}: {metrics['elapsed_seconds']:.3f}s", file=sys.stderr)
            report = asyncio.run(run_benchmark(trials=args.trials, size=int(args.size_mib * 1024 * 1024),
                                              seed=args.seed, progress=progress, suite=args.suite,
                                              policies=tuple(args.policies.split(","))))
        write_report(report_path, report)
        print(json.dumps(report["summary"] if args.command == "benchmark" and report_path else report, indent=2))
        return 0
    except DownloadError as error:
        try:
            write_report(getattr(args, "report", None), error.report)
        except OSError as report_error:
            print(f"Could not save report: {report_error}", file=sys.stderr)
        print(json.dumps(error.report, indent=2))
        print(str(error), file=sys.stderr)
        return 1
    except (OSError, ValueError, OverflowError) as error:
        print(str(error), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
