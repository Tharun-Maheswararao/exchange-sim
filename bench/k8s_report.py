#!/usr/bin/env python3
"""Markdown tables from a benchmark run's results (bench/k8s-bench.sh, chaos/run-k8s.sh).

    k8s_report.py <results dir>     the directory the workflow uploads (bench/, chaos-k8s/, ...)

Sections, each only if its data is there:
- throughput and shard scaling: per shard count and commit mode, the highest offered rate
  whose p99 stayed under the limit, and the latency at every speed tried,
- the batch-size trade-off,
- failover time per lease TTL (scenarios 1 and 10),
- chaos results per scenario.

Results merged from several runs carry a runId on every line; tables that then hold more than
one run get a Run column.
"""
import json
import statistics
import sys
from pathlib import Path


def lines(p: Path):
    return [json.loads(x) for x in p.read_text().splitlines() if x.strip()] if p.exists() else []


def runs(pts):
    """The Run column's header and cell, if the points come from more than one run."""
    if len({p.get("runId") for p in pts}) < 2:
        return "", "", lambda p: ""
    return " Run |", "---|", lambda p: f" {p.get('runId', '')} |"


def ms(v):
    if v is None:
        return ""
    if v >= 1000:
        return f"{v / 1000:.2f} s"
    if v >= 10:
        return f"{v:.0f} ms"
    return f"{v:.1f} ms"


def sweep(root: Path, limit_ms: float):
    pts = lines(root / "bench" / "sweep" / "points.jsonl")
    if not pts:
        return
    print("## Throughput and shard scaling\n")
    print(f"Highest offered rate (paced orders per second, open loop) with p99 under {limit_ms:g} ms and every order answered:\n")
    print("| Shards | Commits | Highest rate under the limit | p50 | p99 | p99.9 | Send lag p99 |")
    print("|---|---|---|---|---|---|---|")
    keys = sorted({(int(p["shards"]), p.get("pipelineCommits", "false")) for p in pts})
    for shards, pipe in keys:
        ok = [p for p in pts if int(p["shards"]) == shards and p.get("pipelineCommits", "false") == pipe
              and (p.get("noResponse") or 0) == 0 and (p.get("p99Ms") or 1e18) <= limit_ms]
        mode = "pipelined" if pipe == "true" else "serial"
        if not ok:
            print(f"| {shards} | {mode} | none | | | | |")
            continue
        b = max(ok, key=lambda p: p["offeredPerSec"])
        print(f"| {shards} | {mode} | {b['offeredPerSec']:,}/s ({float(b['speed']):g}×) | {ms(b.get('p50Ms'))} | "
              f"{ms(b.get('p99Ms'))} | {ms(b.get('p999Ms'))} | {ms(b.get('sendLagP99Ms'))} |")
    print("\nEvery point:\n")
    rh, rs, rc = runs(pts)
    print(f"| Shards | Commits | Speed | Offered | p50 | p99 | p99.9 | Unanswered | Events per shard | Avg commit |{rh}")
    print(f"|---|---|---|---|---|---|---|---|---|---|{rs}")
    for p in sorted(pts, key=lambda p: (p.get("pipelineCommits", "false"), int(p["shards"]), float(p["speed"]))):
        ev = " / ".join(f"{s['events']:,}" for s in p.get("shardStats", []))
        cm = " / ".join(ms(s["avgCommitMs"]) for s in p.get("shardStats", []))
        mode = "pipelined" if p.get("pipelineCommits") == "true" else "serial"
        print(f"| {p['shards']} | {mode} | {float(p['speed']):g}× | {p['offeredPerSec']:,}/s | {ms(p.get('p50Ms'))} | "
              f"{ms(p.get('p99Ms'))} | {ms(p.get('p999Ms'))} | {p.get('noResponse')} | {ev} | {cm} |{rc(p)}")
    print()


def batch(root: Path):
    pts = lines(root / "bench" / "batch" / "points.jsonl")
    if not pts:
        return
    print("## Batch-size trade-off\n")
    rh, rs, rc = runs(pts)
    print(f"| Batch cap | Shards | Speed | Offered | p50 | p99 | p99.9 | Transactions | Events per transaction |{rh}")
    print(f"|---|---|---|---|---|---|---|---|---|{rs}")
    for p in sorted(pts, key=lambda p: (int(p["batchCap"]), p.get("runId", ""))):
        txns = sum(s["txns"] for s in p.get("shardStats", []))
        events = sum(s["events"] for s in p.get("shardStats", []))
        per = f"{events / txns:.0f}" if txns else ""
        print(f"| {p['batchCap']} | {p['shards']} | {float(p['speed']):g}× | {p['offeredPerSec']:,}/s | {ms(p.get('p50Ms'))} | "
              f"{ms(p.get('p99Ms'))} | {ms(p.get('p999Ms'))} | {txns:,} | {per} |{rc(p)}")
    print()


def failover(root: Path):
    pts = lines(root / "bench" / "failover" / "points.jsonl")
    if not pts:
        return
    print("## Failover time by lease TTL\n")
    print("From the fault to the end of the new primary's promotion.\n")
    print("| Lease | Scenario | Runs passed | Median | Min | Max |")
    print("|---|---|---|---|---|---|")
    for lease in sorted({p["leaseMs"] for p in pts}):
        for sc in ("1", "10"):
            runs = [p for p in pts if p["leaseMs"] == lease and p["scenario"] == sc]
            if not runs:
                continue
            f = [p["failoverMs"] / 1000 for p in runs if p["failoverMs"] > 0]
            passed = sum(p["verify"] == "pass" for p in runs)
            name = "SIGKILL the primary" if sc == "1" else "lagging standby, then SIGKILL the primary"
            stats = f"{statistics.median(f):.2f} s | {min(f):.2f} s | {max(f):.2f} s" if f else " | | "
            print(f"| {lease / 1000:g} s | {sc}: {name} | {passed}/{len(runs)} | {stats} |")
    print()


def chaos(root: Path):
    files = sorted((root / "chaos-k8s").glob("*/results.jsonl"), key=lambda p: (len(p.parent.name), p.parent.name))
    if not files:
        return
    print("## Chaos suite\n")
    rh, rs, rc = runs([p for f in files for p in lines(f)])
    print(f"| Scenario | Variant | Result | Failover |{rh}")
    print(f"|---|---|---|---|{rs}")
    for f in files:
        for p in lines(f):
            fo = f"{p['failoverMs'] / 1000:.2f} s" if p.get("failoverMs", -1) > 0 else ""
            print(f"| {p['scenario']} | {p['variant']} | {p['verify']} | {fo} |{rc(p)}")
    print()


if __name__ == "__main__":
    r = Path(sys.argv[1])
    limit = float(sys.argv[2]) if len(sys.argv) > 2 else 250
    sweep(r, limit)
    batch(r)
    failover(r)
    chaos(r)
