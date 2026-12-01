#!/usr/bin/env python3
"""One benchmark point (bench/k8s-bench.sh) as a JSON line.

Reads a run directory: the replayer's summary.txt and sent.csv, both gateways' /stages,
and every engine's /status. Prints the offered rate of the paced phase, the client-observed
latency (L1), how far the load generator fell behind its own schedule (send lag: if that
grows, the result measures the load generator, not the exchange), transactions per shard,
and the per-stage p50/p99.

    k8s_point.py <run-dir> key=value...   (the key=values are copied into the line)
"""
import csv
import json
import re
import sys
from pathlib import Path


def pct(values, p):
    if not values:
        return None
    values = sorted(values)
    return values[min(len(values) - 1, int(p / 100.0 * len(values)))]


def main(run: Path, extra: dict):
    out = dict(extra)
    summary = (run / "summary.txt").read_text() if (run / "summary.txt").exists() else ""
    m = re.search(r"paced ([\d,]+) at ([\d.]+)x\) in (\d+) s", summary)
    out["pacedOrders"] = int(m.group(1).replace(",", "")) if m else 0
    m = re.search(r"no response: *([\d,]+)", summary)
    out["noResponse"] = int(m.group(1).replace(",", "")) if m else None
    m = re.search(r"p50 (\d+)\s+p90 (\d+)\s+p99 (\d+)\s+p99\.9 (\d+)\s+max (\d+)", summary)
    if m:
        for k, v in zip(["p50Ms", "p90Ms", "p99Ms", "p999Ms", "maxMs"], m.groups()):
            out[k] = int(v) / 1000.0
    minutes, speed = float(extra.get("minutes", 1)), float(extra.get("speed", 1))
    out["offeredPerSec"] = round(out["pacedOrders"] / (minutes * 60 / speed)) if out["pacedOrders"] else 0

    lag = []
    sent = run / "sent.csv"
    if sent.exists():
        with sent.open() as f:
            for row in csv.DictReader(f):
                if row["paced"] == "true":
                    lag.append((int(row["actualNs"]) - int(row["intendedNs"])) / 1e6)
    out["sendLagP99Ms"] = round(pct(lag, 99), 3) if lag else None

    shards = {}
    p = run / "engines.jsonl"
    if p.exists():
        for line in p.read_text().splitlines():
            if '"role":"PRIMARY"' not in line:
                continue
            st = json.loads(line)
            shards[st["shard"]] = {"events": st["lastOffset"] + 1, "txns": st["txns"], "avgCommitMs": st["avgCommitMs"]}
    out["shardStats"] = [shards[k] for k in sorted(shards)]

    best = {}
    for f in ("stages-0.json", "stages-1.json"):
        q = run / f
        if q.exists() and q.read_text().strip():
            for k, v in json.loads(q.read_text()).items():
                if k not in best or v["count"] > best[k]["count"]:
                    best[k] = v
    out["stages"] = {k: [round(v["p50"], 3), round(v["p99"], 3)] for k, v in best.items() if v["count"]}
    print(json.dumps(out))


if __name__ == "__main__":
    main(Path(sys.argv[1]), dict(a.split("=", 1) for a in sys.argv[2:]))
