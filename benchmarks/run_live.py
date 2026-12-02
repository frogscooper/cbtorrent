"""Paired live-swarm comparison of download policies.

Run from the checkout:
    python benchmarks/run_live.py --torrent A.torrent --torrent B.torrent \
        --policies heuristic,adaptive --rounds 3 --report benchmarks/live-NEW.json

`--native-modes off,require` runs every policy once per CBTORRENT_NATIVE mode
(variants such as `flownet@python` and `flownet@native`), paired against the
first mode, to compare the pure-Python and Zig data planes on real swarms.

`--arm NAME=ARGS` (repeatable) adds named argument sets, paired against the
first arm: `--arm dual= --arm ipv4=--no-ipv6` compares dual-stack with
IPv4-only (variants `flownet#dual`, `flownet#ipv4`).

Each trial is a separate `python -m cbtorrent download` process with a hard
wall-clock deadline, writing into a fresh temporary directory that is deleted
afterwards. Within each round the policies run back to back in a seeded random
order, so slow drift in the swarm affects every policy alike. Every attempt is
kept, including timeouts and crashes.

This uses the public Internet: trackers, DHT, and real peers. Only use torrents
you are allowed to download and share. It is not a CI test, and results describe
these swarms at this time from this network, not public swarms in general.
"""
import argparse
import json
import os
import platform
import random
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
POLICIES = ("flownet",)
KEPT_METRICS = ("complete", "completion_seconds", "elapsed_seconds", "cpu_seconds",
                "verified_bytes", "payload_received_bytes", "wasted_payload_bytes",
                "wire_sent_bytes", "wire_received_bytes", "protocol_overhead_bytes",
                "uploaded_bytes", "connections", "peer_failures", "peer_retries",
                "hash_failures", "peers_banned", "endgame_duplicate_bytes",
                "tracker_requests", "tracker_failures", "dht_requests", "dht_failures",
                "dht_peers", "pex_peers", "policy_seconds", "peer_failure_phases",
                "incoming_peers", "policy_diagnostics", "transport_stats", "family_stats",
                "native_core")
NATIVE_MODES = ("off", "auto", "require")
MODE_LABEL = {"off": "python", "auto": "auto", "require": "native"}


def variant_name(policy, mode, arm=None):
    name = policy if mode is None else f"{policy}@{MODE_LABEL[mode]}"
    return name if arm is None else f"{name}#{arm}"


ADDRESS = re.compile(r"\[[0-9A-Fa-f:.]+\](:\d+)?|\b(?:\d{1,3}\.){3}\d{1,3}(:\d+)?\b"
                     r"|(?<![\w:])[0-9A-Fa-f]{0,4}(?::[0-9A-Fa-f]{0,4}){2,7}(?![\w:])")


def redact(text):
    """Hide peer and node addresses; reports may be published."""
    return ADDRESS.sub("<address>", text)


def label(torrent):
    """A .torrent file's name, never the local path; magnets are kept as given."""
    text = str(torrent)
    return text if text.startswith("magnet:") else Path(text).name


def plan(torrents, policies, rounds, seed, native_modes=(None,), arms=None):
    """Return trials in run order: per round, per torrent, variants shuffled."""
    rng = random.Random(seed)
    trials = []
    arm_names = list(arms) if arms else [None]
    variants = [(policy, mode, arm) for policy in policies for mode in native_modes for arm in arm_names]
    for round_index in range(rounds):
        for torrent in torrents:
            order = list(variants)
            rng.shuffle(order)
            for position, (policy, mode, arm) in enumerate(order):
                trial = dict(round=round_index, torrent=torrent, policy=policy,
                             native_mode=mode, variant=variant_name(policy, mode, arm),
                             position=position)
                if arm is not None:
                    trial.update(arm=arm, arm_args=list(arms[arm]))
                trials.append(trial)
    return trials


def download_command(torrent, policy, output, report, extra_args):
    return [sys.executable, "-m", "cbtorrent", "download", str(torrent),
            "--output", str(output), "--policy", policy, "--report", str(report),
            "--no-metadata-cache", *extra_args]


def run_trial(trial, deadline, extra_args, command=download_command):
    """Run one download in a fresh directory; never raises for download failure."""
    work = Path(tempfile.mkdtemp(prefix="cbtorrent-live-"))
    report_path = work / "report.json"
    argv = command(trial["torrent"], trial["policy"], work / "data", report_path,
                   [*extra_args, *trial.get("arm_args", ())])
    started = time.monotonic()
    outcome, stderr_tail, exit_code = "ok", "", None
    try:
        env = None
        if trial.get("native_mode") is not None:
            env = dict(os.environ, CBTORRENT_NATIVE=trial["native_mode"])
        process = subprocess.run(argv, cwd=ROOT, capture_output=True, text=True,
                                 errors="replace", timeout=deadline, env=env)
        exit_code = process.returncode
        stderr_tail = process.stderr[-2000:]
        if exit_code != 0:
            outcome = "failed"
    except subprocess.TimeoutExpired as error:
        outcome = "deadline"
        stderr = error.stderr or b""
        stderr_tail = (stderr.decode("utf-8", "replace") if isinstance(stderr, bytes) else stderr)[-2000:]
    wall = time.monotonic() - started
    metrics = None
    try:
        report = json.loads(report_path.read_text(encoding="utf-8"))
        metrics = {key: report.get(key) for key in KEPT_METRICS}
        metrics["dht_errors"] = [redact(str(e)) for e in (report.get("dht_errors") or [])[:10]]
        mapping = report.get("port_mapping")
        if isinstance(mapping, dict):
            mapping = dict(mapping, errors=[redact(str(e)) for e in mapping.get("errors", [])])
        metrics["port_mapping"] = mapping
    except (OSError, ValueError):
        if outcome == "ok":
            outcome = "no-report"
    finally:
        shutil.rmtree(work, ignore_errors=True)
    complete = bool(metrics and metrics.get("complete")) and outcome == "ok"
    return dict(trial, torrent=label(trial["torrent"]), outcome=outcome, complete=complete,
                exit_code=exit_code, wall_seconds=round(wall, 3), metrics=metrics,
                stderr_tail=redact(stderr_tail) if not complete else "")


def median(values):
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def transport_totals(metrics_list, field="transport_stats"):
    """Sum per-transport (or per-family) connections and wire bytes over completed runs."""
    totals = {}
    for m in metrics_list:
        for name, entry in (m.get(field) or {}).items():
            slot = totals.setdefault(name, dict(connections=0, wire_received_bytes=0, wire_sent_bytes=0))
            for key, value in entry.items():
                slot[key] = slot.get(key, 0) + value
    return totals


def summarize(rows, variants):
    """Per torrent and variant: counts, medians over completed runs, failures."""
    summary = []
    for torrent in dict.fromkeys(r["torrent"] for r in rows):
        for variant in variants:
            runs = [r for r in rows if r["torrent"] == torrent and r.get("variant", r["policy"]) == variant]
            done = [r["metrics"] for r in runs if r["complete"]]
            phases = {}
            for r in runs:
                for phase, count in ((r["metrics"] or {}).get("peer_failure_phases") or {}).items():
                    phases[phase] = phases.get(phase, 0) + count
            summary.append(dict(
                torrent=torrent, variant=variant, attempts=len(runs), completed=len(done),
                outcomes={o: sum(r["outcome"] == o for r in runs)
                          for o in dict.fromkeys(r["outcome"] for r in runs)},
                median_completion_seconds=median(m["completion_seconds"] for m in done),
                completion_seconds=[round(m["completion_seconds"], 3) for m in done],
                median_wire_received_bytes=median(m["wire_received_bytes"] for m in done),
                median_wasted_payload_bytes=median(m["wasted_payload_bytes"] for m in done),
                median_connections=median(m["connections"] for m in done),
                median_cpu_seconds=median(m.get("cpu_seconds") for m in done),
                cpu_seconds=[round(m["cpu_seconds"], 2) for m in done if m.get("cpu_seconds") is not None],
                transport_totals=transport_totals(done),
                family_totals=transport_totals(done, "family_stats"),
                peer_failure_phases_total=phases))
    return summary


def paired_ratios(rows, baseline, variants, key="completion_seconds"):
    """Per round and torrent, each variant's `key` divided by the baseline's."""
    ratios = {}
    for variant in variants:
        if variant == baseline:
            continue
        values = []
        for r in rows:
            if r.get("variant", r["policy"]) != variant or not r["complete"]:
                continue
            base = [b for b in rows if b.get("variant", b["policy"]) == baseline and b["complete"]
                    and b["round"] == r["round"] and b["torrent"] == r["torrent"]]
            if base and r["metrics"].get(key) is not None and base[0]["metrics"].get(key):
                values.append(r["metrics"][key] / base[0]["metrics"][key])
        ratios[variant] = dict(pairs=len(values), median_ratio=median(values),
                               ratios=[round(v, 3) for v in values])
    return ratios


def git_commit():
    try:
        out = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True,
                             text=True, timeout=10)
        dirty = subprocess.run(["git", "status", "--porcelain", "--", "cbtorrent"], cwd=ROOT,
                               capture_output=True, text=True, timeout=10).stdout.strip()
        return out.stdout.strip() + ("-dirty" if dirty else "")
    except (OSError, subprocess.SubprocessError):
        return None


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--torrent", action="append", required=True,
                        help=".torrent path or quoted magnet (repeatable)")
    parser.add_argument("--policies", default="flownet")
    parser.add_argument("--native-modes", default="",
                        help="comma-separated CBTORRENT_NATIVE modes (off,auto,require) to pair")
    parser.add_argument("--arm", action="append", default=[], metavar="NAME=ARGS",
                        help="named extra download arguments, paired against the first arm")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--deadline", type=float, default=1800.0,
                        help="wall-clock seconds before a trial is killed")
    parser.add_argument("--seed", type=int, default=20261103)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--note", default="", help="free text: network, time of day, etc.")
    parser.add_argument("extra", nargs=argparse.REMAINDER,
                        help="after --, extra arguments for cbtorrent download")
    args = parser.parse_args(argv)
    policies = tuple(p.strip() for p in args.policies.split(",") if p.strip())
    unknown = set(policies) - set(POLICIES)
    if unknown or not policies:
        parser.error(f"unknown policies: {sorted(unknown)}")
    modes = tuple(m.strip() for m in args.native_modes.split(",") if m.strip()) or (None,)
    if any(m is not None and m not in NATIVE_MODES for m in modes) or len(set(modes)) != len(modes):
        parser.error(f"--native-modes must be distinct values from {NATIVE_MODES}")
    arms = {}
    for spec in args.arm:
        name, separator, rest = spec.partition("=")
        if not separator or not re.fullmatch(r"[A-Za-z0-9_-]+", name) or name in arms:
            parser.error(f"--arm must be NAME=ARGS with a distinct name: {spec!r}")
        arms[name] = rest.split()
    variants = [variant_name(p, m, a) for p in policies for m in modes for a in (arms or [None])]
    if args.rounds < 1 or args.deadline <= 0:
        parser.error("--rounds and --deadline must be positive")
    if args.report.exists():
        parser.error(f"report already exists: {args.report}")
    extra = args.extra[1:] if args.extra[:1] == ["--"] else args.extra

    started = datetime.now(timezone.utc).isoformat(timespec="seconds")
    rows = []
    trials = plan(args.torrent, policies, args.rounds, args.seed, modes, arms or None)
    for index, trial in enumerate(trials, 1):
        row = run_trial(trial, args.deadline, extra)
        rows.append(row)
        seconds = (row["metrics"] or {}).get("completion_seconds")
        print(f"[{index}/{len(trials)}] round {trial['round'] + 1} {Path(str(trial['torrent'])).name} "
              f"{trial['variant']}: {row['outcome']}"
              + (f" {seconds:.1f}s" if seconds else f" ({row['wall_seconds']:.0f}s)"), flush=True)

    report = dict(
        schema_version=2, suite="live-swarm", started_utc=started,
        finished_utc=datetime.now(timezone.utc).isoformat(timespec="seconds"),
        code_commit=git_commit(), python=platform.python_version(),
        platform=platform.platform(), policies=list(policies),
        native_modes=[m for m in modes if m is not None], variants=variants, rounds=args.rounds,
        deadline_seconds=args.deadline, seed=args.seed, extra_args=extra, note=args.note,
        arms=arms,
        caveat=("Public swarms at one time from one network. Swarm state changes between "
                "trials; interleaving reduces but does not remove that drift. Small samples."),
        summary=summarize(rows, variants),
        paired_vs_baseline=paired_ratios(rows, variants[0], variants),
        paired_cpu_vs_baseline=paired_ratios(rows, variants[0], variants, key="cpu_seconds"),
        trials=rows)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    with args.report.open("x", encoding="utf-8") as stream:
        json.dump(report, stream, indent=2)
    print(json.dumps(dict(summary=report["summary"], paired_vs_baseline=report["paired_vs_baseline"]),
                     indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
