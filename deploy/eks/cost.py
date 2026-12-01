#!/usr/bin/env python3
"""Immediate cost estimate for one run, from instance-hours (plan section 16).

Cost Explorer lags by about a day, so the teardown records this estimate first. It reads
the run's EKS cluster, EC2 instances and EBS volumes (by the run-id tag) through the AWS
CLI, prices them with prices.json, and counts until now plus `--tail-minutes` for the
deletion still to come. Spot instances are priced at the on-demand rate (an upper bound).

    cost.py --run-id 123 --cluster exsim-123 --region us-east-1 [--tail-minutes 15]
"""
import argparse
import json
import subprocess
from datetime import datetime, timezone
from pathlib import Path


def aws(*args):
    return json.loads(subprocess.check_output(["aws", *args, "--output", "json"]))


def ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--run-id", required=True)
    a.add_argument("--cluster", required=True)
    a.add_argument("--region", required=True)
    a.add_argument("--tail-minutes", type=float, default=15)
    o = a.parse_args()
    prices = json.loads((Path(__file__).parent / "prices.json").read_text())
    end = datetime.now(timezone.utc).timestamp() + o.tail_minutes * 60
    hours = lambda start: max(0.0, (end - start.timestamp()) / 3600)
    lines, total = [], 0.0

    try:
        c = aws("eks", "describe-cluster", "--region", o.region, "--name", o.cluster)["cluster"]
        h = hours(ts(c["createdAt"]))
        cost = h * prices["eksClusterHour"]
        lines.append({"item": "EKS control plane", "hours": round(h, 2), "usd": round(cost, 2)})
        total += cost
    except subprocess.CalledProcessError:
        pass

    res = aws("ec2", "describe-instances", "--region", o.region,
              "--filters", f"Name=tag:run-id,Values={o.run_id}")["Reservations"]
    for inst in (i for r in res for i in r["Instances"]):
        if inst["State"]["Name"] == "terminated":
            continue
        t = inst["InstanceType"]
        h = hours(ts(inst["LaunchTime"]))
        cost = h * (prices["instanceHour"].get(t, 0) + prices["publicIpv4Hour"])
        role = next((x["Value"] for x in inst.get("Tags", []) if x["Key"] == "exsim/role"), "?")
        lines.append({"item": f"{role} {t} {inst.get('InstanceLifecycle', 'on-demand')}", "hours": round(h, 2),
                      "usd": round(cost, 2)})
        total += cost

    vols = aws("ec2", "describe-volumes", "--region", o.region,
               "--filters", f"Name=tag:run-id,Values={o.run_id}")["Volumes"]
    gb_hours = sum(v["Size"] * hours(ts(v["CreateTime"])) for v in vols)
    cost = gb_hours * prices["gp3GbMonth"] / 730
    lines.append({"item": f"EBS gp3 ({len(vols)} volumes)", "gbHours": round(gb_hours), "usd": round(cost, 2)})
    total += cost

    print(json.dumps({"runId": o.run_id, "estimatedUsd": round(total, 2), "pricesFrom": prices["_source"],
                      "lines": lines}, indent=2))


if __name__ == "__main__":
    main()
