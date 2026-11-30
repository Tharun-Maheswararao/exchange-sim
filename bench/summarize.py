#!/usr/bin/env python3
"""Summarizes a bench/sweep.sh output directory as Markdown tables.

For each run (cap-<cap>-x<speed>/): client-observed latency from the replayer's
summary.txt, the per-stage breakdown from both gateways' /stages (merged by
taking the gateway with more samples per stage, since each request is answered
by one gateway), and transactions per primary from the engines' /status.
"""
import json
import re
import sys
from pathlib import Path

STAGES = ["append_ack", "gateway_to_poll", "poll_to_match", "match_to_consume", "consume_to_flush", "internal_total"]


def l1(summary: str):
    m = re.search(r"p50 (\d+)\s+p90 (\d+)\s+p99 (\d+)\s+p99\.9 (\d+)\s+max (\d+)", summary)
    return [int(x) / 1000.0 for x in m.groups()] if m else None  # microseconds -> ms


def paced(summary: str):
    m = re.search(r"paced ([\d,]+) at ([\d.]+)x\) in (\d+) s", summary)
    return (int(m.group(1).replace(",", "")), float(m.group(2))) if m else (0, 0)


def stages(run: Path):
    best = {}
    for f in ("stages-a.json", "stages-b.json"):
        p = run / f
        if not p.exists() or not p.read_text().strip():
            continue
        for k, v in json.loads(p.read_text()).items():
            if k not in best or v["count"] > best[k]["count"]:
                best[k] = v
    return best


def engines(run: Path):
    txns, offsets = 0, 0
    p = run / "engines.jsonl"
    if p.exists():
        for line in p.read_text().splitlines():
            if '"role":"PRIMARY"' in line:
                txns += int(re.search(r'"txns":(\d+)', line).group(1))
                offsets += int(re.search(r'"lastOffset":(-?\d+)', line).group(1)) + 1
    return txns, offsets


def main(root: Path):
    runs = []
    for run in sorted(root.glob("cap-*-x*")):
        if not run.is_dir():
            continue
        m = re.match(r"cap-(\d+)-x([\d.]+)", run.name)
        summary = (run / "summary.txt").read_text() if (run / "summary.txt").exists() else ""
        runs.append((int(m.group(1)), float(m.group(2)), run, summary))
    runs.sort(key=lambda r: (r[1], r[0]))

    print("# Local benchmark results\n")
    print("Client-observed latency (L1) of the paced orders, from intended send time to the exec report, open loop.\n")
    print("| Batch cap | Speed | Paced orders | p50 | p90 | p99 | p99.9 | Transactions | Events per transaction |")
    print("|---|---|---|---|---|---|---|---|---|")
    for cap, speed, run, summary in runs:
        lat = l1(summary)
        n, _ = paced(summary)
        txns, events = engines(run)
        if lat is None:
            print(f"| {cap} | {speed:g}x | failed | | | | | | |")
            continue
        per = f"{events / txns:.1f}" if txns else ""
        print(f"| {cap} | {speed:g}x | {n:,} | {fmt(lat[0])} | {fmt(lat[1])} | {fmt(lat[2])} | {fmt(lat[3])} | {txns:,} | {per} |")

    print("\nWhere the time goes: per-stage p50 / p99 inside the system (gateway view, every request of the run, "
          "fast-forward included).\n")
    print("| Batch cap | Speed | " + " | ".join(STAGES) + " |")
    print("|---|---|" + "---|" * len(STAGES))
    for cap, speed, run, _ in runs:
        st = stages(run)
        cells = [f"{fmt(st[s]['p50'])} / {fmt(st[s]['p99'])}" if s in st and st[s]["count"] else "" for s in STAGES]
        print(f"| {cap} | {speed:g}x | " + " | ".join(cells) + " |")


def fmt(ms: float) -> str:
    if ms >= 1000:
        return f"{ms / 1000:.2f} s"
    if ms >= 10:
        return f"{ms:.0f} ms"
    return f"{ms:.1f} ms"


if __name__ == "__main__":
    main(Path(sys.argv[1]))
