"""Verify complete branch reports against local patch artifacts and emit one CSV row per group."""

import argparse
import csv
import hashlib
import json
import sys
from collections import Counter
from pathlib import Path

from compare_branches import fixture, require, schedule, summarize, verify_artifact


def audit_group(directory: Path, group: dict, expected: list[dict], seen: set[str]) -> None:
    intent = json.loads((directory / "intent.json").read_text())
    owner = intent["owner"]
    width = group["count"]
    shared = group["mode"] in ("serialized", "fork")
    ids = [f"{owner}-{i}" for i in range(width)]
    require(intent["ids"] == ids + ([owner + "-parent"] if shared else []))
    require(owner not in seen)
    seen.add(owner)
    require("error" not in group and not group["cleanup_errors"] and group["delivered"] == width)
    markers = set()
    for i, (sid, row) in enumerate(zip(ids, group["candidates"], strict=True)):
        require("error" not in row and row["sandbox_id"] == sid and row["position"] == i)
        data = (directory / f"{i}.json").read_bytes()
        marker = json.loads(data)["marker"]
        require(isinstance(marker, str) and len(marker) == 32)
        markers.add(marker)
        checks = verify_artifact(data, i, marker, expected)
        require(all(row[key] == value for key, value in checks.items()))
    require(len(markers) == (1 if shared else width))


def sample(profile: str, number: int, group: dict) -> dict:
    candidates = group["candidates"]
    arenas = Counter(row.get("arena") for row in candidates)
    parent = group.get("parent", {})
    result = dict(
        profile=profile,
        sequence=number,
        block=group["block"],
        width=group["count"],
        mode=group["mode"],
        delivered=group["delivered"],
        correct=sum(row["correct"] for row in candidates),
        cleanup_pending=len(group["cleanup_errors"]),
        warm_pool=sum(row.get("allocation") == "WARM_POOL" for row in candidates),
        l1=arenas["L1_TMPFS"],
        l2=arenas["L2_NVME"],
        l3=arenas["L3_ARENAFS"],
        parent_create_ms=parent.get("create_ms"),
        parent_prepare_ms=parent.get("prepare_ms"),
    )
    for key in ("create_ms", "index_ms", "prepare_ms", "load_ms", "run_ms", "collect_ms"):
        result["max_" + key] = max((row[key] for row in candidates if key in row), default=None)
    for key in (
        "fork_ms",
        "node_checkpoint_ms",
        "driver_checkpoint_ms",
        "delivery_ms",
        "cleanup_ms",
        "wall_ms",
        "worker_cpu_ms",
        "worker_gib_seconds",
    ):
        result[key] = group.get(key)
    return result


def audit(directory: Path, seen: set[str]) -> list[dict]:
    report = json.loads((directory / "report.json").read_text())
    require(report["status"] == "passed" and not report["errors"])
    config = report["config"]
    command, expected = fixture(config["history"])
    require(config["fixture_sha256"] == hashlib.sha256(command.encode()).hexdigest())
    groups = report["groups"]
    require(report["summary"] == summarize(groups))
    plan = schedule(config["widths"], config["rounds"])
    rows = []
    for index, (key, group) in enumerate(zip(plan, groups, strict=True)):
        require(key == (group["block"], group["count"], group["mode"]))
        audit_group(directory / f"{index:04d}-{group['mode']}", group, expected, seen)
        rows.append(sample(directory.name, index, group))
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directories", type=Path, nargs="+")
    args = parser.parse_args()
    seen = set()
    rows = [row for directory in args.directories for row in audit(directory, seen)]
    writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)


if __name__ == "__main__":
    main()
