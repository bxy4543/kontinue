"""Compare fresh, template, serialized and live-fork code repair groups."""

import argparse
import base64
import hashlib
import json
import math
import os
import secrets
import shlex
import sys
import time
import zlib
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, nullcontext
from http.client import HTTPException
from pathlib import Path

from branches import guest
from branches.kind import Workers
from reporting import cluster_metadata, new_report, utc_now

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "sdk/python"), str(ROOT / "examples/trl_sql_agent")]
from journal import atomic_write  # noqa: E402
from kontinue import APIError, Client, Sandbox  # noqa: E402

MODES = ("fresh", "template", "serialized", "fork")
SOURCES = (
    "benchmark/reporting.py",
    "benchmark/test_reporting.py",
    "benchmark/bench.py",
    "benchmark/handoff/report.py",
)
IMAGE = "ghcr.io/lingdie/kontinue/python-agent:dev"


def millis(start: float) -> float:
    return round((time.perf_counter() - start) * 1000, 3)


def failure(error: Exception) -> str:
    # Response bodies and command exceptions may contain secrets.
    return f"http_{error.status}" if isinstance(error, APIError) else type(error).__name__


def require(condition: bool) -> None:
    if not condition:
        raise ValueError("Unexpected branch evidence or execution identity")


def fixture(history: bool = False) -> tuple[str, list[dict]]:
    files = {name: (ROOT / name).read_text() for name in SOURCES}
    samples = []
    if history:
        archive = json.loads((ROOT / "benchmark/kind-20261205-ms.json").read_text())
        samples = [ms for phase in ("now", "idle") for wave in archive[phase] for ms in wave]
    corpus = base64.b64encode(zlib.compress(json.dumps([files, samples]).encode())).decode()
    program = Path(guest.__file__).read_text()
    command = (
        f"python3 -c {shlex.quote(program)} {corpus} </dev/null >/dev/null 2>&1 &\n"
        "pid=$!\n"
        "until curl -fs --max-time 1 http://127.0.0.1:8181/ready >/dev/null; do "
        'kill -0 "$pid" || exit 1; sleep 0.01; done'
    )
    expected = []
    for i in range(len(guest.FIXES)):
        index = guest.Index(files, samples)
        index.prepare()
        evidence = index.candidate(i)
        # Check the oracle independently of the deliberately mutated code.
        correct = evidence["observed"] == [n for _, n in guest.CASES]
        require(correct == (i == 0))
        expected.append(evidence)
    return command, expected


def rpc(box: Sandbox, path: str, payload: object, row: dict) -> dict:
    start = time.perf_counter()
    reply = box.commands.run(
        f"curl -fsS --max-time 10 --data-binary @- http://127.0.0.1:8181/{path}",
        stdin=json.dumps(payload),
        timeout=12,
    )
    row[path + "_ms"] = millis(start)
    value = json.loads(reply.stdout)
    row["tool_cpu_ns"] = row.get("tool_cpu_ns", 0) + value["cpu_ns"]
    row["tool_peak_rss_kib"] = value["peak_rss_kib"]
    return value["result"]


def identity(info: dict) -> tuple[str, int]:
    return info["lifecycleId"], info["executionId"]


def verify_artifact(data: bytes, position: int, marker: str, expected: list[dict]) -> dict:
    require(len(data) <= 65536)
    actual = json.loads(data)
    reference = expected[position % len(expected)]
    require(actual == dict(reference, position=position, marker=marker))
    return {
        "correct": actual["observed"] == [n for _, n in guest.CASES],
        "artifact_sha256": hashlib.sha256(data).hexdigest(),
        "patch_sha256": hashlib.sha256(actual["diff"].encode()).hexdigest(),
    }


def fork_results(ids: list[str], reply: list[dict]) -> dict[str, dict]:
    # HTTP 207 wraps each child separately. Keep usable siblings even when
    # one activation failed, and never bind results by response order.
    children = {}
    received = set()
    for item in reply:
        sid = item.get("childId", item.get("sandboxId"))
        require(sid in ids and sid not in received)
        received.add(sid)
        if "error" not in item:
            child = item.get("sandbox", item)
            require(child["sandboxId"] == sid)
            children[sid] = child
    require(received == set(ids))
    return children


class Trial:
    """Reserve identities before dispatch. All writes precede the isolation check."""

    def __init__(
        self,
        client: Client,
        template: dict,
        warmup: str,
        expected: list[dict],
        mode: str,
        count: int,
        directory: Path,
    ):
        self.client = client
        self.template = template
        self.warmup = warmup
        self.expected = expected
        self.directory = directory
        self.mode = mode
        self.owner = "trial-" + secrets.token_hex(10)
        self.ids = [f"{self.owner}-{i}" for i in range(count)]
        self.parent = self.owner + "-parent" if mode in ("fork", "serialized") else None
        self.rows = [dict(position=i, sandbox_id=sid) for i, sid in enumerate(self.ids)]
        self.result = dict(mode=mode, count=count, candidates=self.rows)
        self.context = None
        self.instances = {}
        self.forked = {}

    def register(self, info: dict, sid: str, row: dict) -> Sandbox:
        require(info["sandboxId"] == sid and info["metadata"]["trial"] == self.owner)
        require(
            info["state"] == "RUNNING" and bool(info["lifecycleId"]) and info["executionId"] > 0
        )
        require(info["restoreMode"] == ("cold" if self.mode == "fresh" else "memory"))
        self.instances[sid] = identity(info)
        row.update(
            allocation=info.get("poolAllocation"),
            arena=info.get("arenaTier"),
            restore=info.get("restoreMode"),
            node=info["currentNodeId"],
        )
        return Sandbox(self.client, info)

    def create(self, sid: str, row: dict) -> Sandbox:
        start = time.perf_counter()
        source = (
            {"base_image": self.template["baseImage"]}
            if self.mode == "fresh"
            else {"snapshot_id": self.template["goldenSnapshotId"]}
        )
        info = self.client.create_sandbox(
            **source,
            sandbox_id=sid,
            idempotency_key=sid,
            metadata={"trial": self.owner},
            idle_timeout_seconds=180,
        )
        row["create_ms"] = millis(start)
        box = self.register(info, sid, row)
        if self.mode == "fresh":
            start = time.perf_counter()
            box.commands.run(self.warmup, timeout=30)
            row["index_ms"] = millis(start)
        else:
            require(info["activeSnapshotId"] == self.template["goldenSnapshotId"])
        return box

    def prepare(self) -> Sandbox:
        row = self.result["parent"] = {}
        parent = self.create(self.parent, row)
        self.context = rpc(parent, "prepare", {}, row)
        if self.mode == "fork":
            start = time.perf_counter()
            children = [{"sandbox_id": sid} for sid in self.ids]
            # The API persists the fork receipt before dispatching children.
            # A lost reply must replay the same identities and capture.
            for attempt in (1, 2):
                self.result["fork_requests"] = attempt
                try:
                    reply = self.client.fork(
                        self.parent,
                        children=children,
                        idempotency_key=self.owner,
                    )
                    break
                except (OSError, HTTPException, json.JSONDecodeError):
                    if attempt == 2:
                        raise
            self.result["fork_ms"] = millis(start)
            self.forked = fork_results(self.ids, reply)
            snapshots = {r["activeSnapshotId"] for r in self.forked.values()}
            require(len(snapshots) == 1 and self.template["goldenSnapshotId"] not in snapshots)
            self.result["fork_snapshot"] = snapshots.pop()
            require(
                all(
                    info["executionId"] == self.instances[self.parent][1] + 1
                    for info in self.forked.values()
                )
            )
        return parent

    def launch(self, row: dict) -> tuple[Sandbox, str] | None:
        sid = row["sandbox_id"]
        step = "create"
        try:
            if self.mode == "fork":
                if sid not in self.forked:
                    row["error"] = "fork_child_failed"
                    return None
                box = self.register(self.forked[sid], sid, row)
            else:
                box = self.create(sid, row)
            if self.context:
                marker = self.context["marker"]
                if self.mode == "serialized":
                    step = "load"
                    require(
                        rpc(box, "load", self.context, row) == dict(marker=marker, position=None)
                    )
            else:
                step = "prepare"
                marker = rpc(box, "prepare", {}, row)["marker"]
            step = "run"
            require(
                rpc(box, "run", row["position"], row)
                == dict(marker=marker, position=row["position"])
            )
            return box, marker
        except Exception as error:
            row["error"] = step + "_" + failure(error)
            return None

    def collect(self, row: dict, launched: tuple[Sandbox, str] | None) -> None:
        if not launched:
            return
        box, marker = launched
        start = time.perf_counter()
        try:
            require(rpc(box, "state", {}, row) == dict(marker=marker, position=row["position"]))
            data = box.files.read(guest.ARTIFACT, format="bytes")
            checks = verify_artifact(data, row["position"], marker, self.expected)
            self.check_instance(row["sandbox_id"])
            path = self.directory / f"{row['position']}.json"
            atomic_write(path, data.decode())
            row.update(checks)
        except Exception as error:
            row["error"] = "collect_" + failure(error)
        row["collect_ms"] = millis(start)

    def check_instance(self, sid: str) -> None:
        # Require the full response, without merging in the SDK's cached fields.
        info = self.client._request("GET", f"/v1/sandboxes/{sid}")
        require(info["sandboxId"] == sid and info["metadata"]["trial"] == self.owner)
        if sid in self.instances:
            require(identity(info) == self.instances[sid])

    def release(self, sid: str) -> str | None:
        try:
            self.check_instance(sid)
            self.client.delete_sandbox(sid)
            self.check_instance(sid)
            return "still_visible"
        except APIError as error:
            return None if error.status == 404 else failure(error)
        except Exception as error:
            return failure(error)

    def run(self) -> dict:
        self.directory.mkdir()
        ids = self.ids + ([self.parent] if self.parent else [])
        atomic_write(self.directory / "intent.json", json.dumps(dict(owner=self.owner, ids=ids)))
        with ThreadPoolExecutor(max_workers=len(self.rows)) as pool:
            start = time.perf_counter()
            try:
                parent = self.prepare() if self.parent else None
                launched = list(pool.map(self.launch, self.rows))
                # Check every branch only after the last write. A shared file
                # or mutable in-process state must fail the group.
                list(pool.map(self.collect, self.rows, launched))
                if parent:
                    state = rpc(parent, "state", {}, self.result["parent"])
                    require(state == dict(marker=self.context["marker"], position=None))
                    require(not parent.files.exists(guest.ARTIFACT))
                    self.check_instance(self.parent)
            except Exception as error:
                self.result["error"] = failure(error)
            except BaseException:
                # Do not race outstanding launches against deletion on Ctrl-C.
                pool.shutdown(wait=True, cancel_futures=True)
                self.result["error"] = "interrupted"
                raise
            finally:
                self.result["delivery_ms"] = millis(start)
                for row in self.rows:
                    if "artifact_sha256" not in row:
                        row.setdefault("error", "not_delivered")
                    elif "error" in self.result:
                        row.setdefault("error", "group_unverified")
                self.result["delivered"] = sum("error" not in row for row in self.rows)
                cleanup = time.perf_counter()
                if self.result.get("error") == "interrupted":
                    released = map(self.release, ids)
                else:
                    released = pool.map(self.release, ids)
                self.result["cleanup_errors"] = {
                    sid: e for sid, e in zip(ids, released, strict=True) if e
                }
                self.result["cleanup_ms"] = millis(cleanup)
                self.result["wall_ms"] = millis(start)
                atomic_write(
                    self.directory / "result.json", json.dumps(self.result, indent=2) + "\n"
                )
        return self.result


def schedule(widths: list[int], rounds: int) -> list[tuple[int, int, str]]:
    # Rotate the first arm within each matched block to spread refill effects.
    return [
        (r, width, MODES[(i + r + j) % len(MODES)])
        for r in range(rounds)
        for j, width in enumerate(widths)
        for i in range(len(MODES))
    ]


def summarize(groups: list[dict]) -> list[dict]:
    buckets = defaultdict(list)
    for group in groups:
        buckets[group["count"], group["mode"]].append(group)
    output = []
    for (width, mode), runs in sorted(buckets.items()):
        good = [g for g in runs if "error" not in g and g["delivered"] == width]
        delivered = sum(g["delivered"] for g in runs if "error" not in g)
        wall = sum(g["wall_ms"] for g in runs)
        row = dict(
            mode=mode,
            width=width,
            groups=len(runs),
            incomplete=len(runs) - len(good),
            attempted=width * len(runs),
            delivered=delivered,
            cleanup_pending=sum(len(g["cleanup_errors"]) for g in runs),
            scorable_per_s=round(1000 * delivered / wall, 3) if wall else None,
            allocations=dict(
                Counter(c.get("allocation", "unknown") for g in runs for c in g["candidates"])
            ),
            arenas=dict(Counter(c.get("arena", "unknown") for g in runs for c in g["candidates"])),
        )
        for key in (
            "delivery_ms",
            "cleanup_ms",
            "fork_ms",
            "driver_checkpoint_ms",
            "node_checkpoint_ms",
        ):
            values = sorted(g[key] for g in good if key in g)
            if values:
                row[key] = {f"p{p}": values[math.ceil(p * len(values) / 100) - 1] for p in (50, 95)}
        if delivered and all("worker_cpu_ms" in g for g in runs):
            row["worker_cpu_seconds_per_1k"] = round(
                sum(g["worker_cpu_ms"] for g in runs) / delivered, 2
            )
            row["worker_gib_seconds_per_1k"] = round(
                sum(g["worker_gib_seconds"] for g in runs) * 1000 / delivered, 2
            )
        output.append(row)
    return output


def retire(client: Client, template_id: str) -> None:
    try:
        info = client.get_template(template_id)
    except APIError as error:
        if error.status == 404:
            return
        raise
    require(
        info["name"] == template_id and info["version"] == 1 and info["templateId"] == template_id
    )
    client.delete_template(template_id)
    if snapshot := info.get("goldenSnapshotId"):
        client._request("DELETE", f"/v1/snapshots/{snapshot}")


def run(args: argparse.Namespace) -> bool:
    client = Client(timeout=120, retries=0)
    warmup, expected = fixture(args.history)
    image = os.getenv("BASE_IMAGE", IMAGE)
    plan = schedule(args.widths, args.rounds)
    run_id = "branches-" + secrets.token_hex(10)
    config = dict(
        history=args.history,
        widths=args.widths,
        rounds=args.rounds,
        wait_idle=args.wait_idle,
        pin=not args.unpinned,
        image=image,
        fixture_sha256=hashlib.sha256(warmup.encode()).hexdigest(),
    )
    report = new_report(run_id, "branches", config, list(MODES))
    report.pop("cases")
    groups = report["groups"] = []
    args.output.mkdir(mode=0o700, parents=True, exist_ok=False)
    path = args.output / "report.json"

    def save() -> None:
        atomic_write(path, json.dumps(report, indent=2) + "\n")

    report["status"] = "running"
    save()
    with ExitStack() as stack:
        workers = None
        if args.kind:
            context = "kind-" + args.kind
            report["cluster"] = cluster_metadata(context)
            workers = Workers(context, [w["name"] for w in report["cluster"]["workers"]], stack)
        try:
            started = time.perf_counter()
            build_cost = {}
            with workers.measure(build_cost) if workers else nullcontext():
                template = client.create_template(
                    template_id=run_id,
                    name=run_id,
                    base_image=image,
                    warmup_script=warmup,
                    pin_in_l1_tmpfs=not args.unpinned,
                )
            report["build_ms"] = millis(started)
            report["build_cost"] = build_cost
            require(template["phase"] == "Ready")
            for number, (block, width, mode) in enumerate(plan):
                if args.wait_idle:
                    workers.wait_for_pool(
                        args.wait_idle, "" if args.unpinned else template["goldenSnapshotId"]
                    )
                trial = Trial(
                    client,
                    template,
                    warmup,
                    expected,
                    mode,
                    width,
                    args.output / f"{number:04d}-{mode}",
                )
                row = trial.result
                row["block"] = block
                groups.append(row)
                with workers.measure(row) if workers else nullcontext():
                    trial.run()
                if workers and "fork_snapshot" in row:
                    row.update(workers.capture(row["parent"]["node"], row["fork_snapshot"]))
                save()
                print(
                    f"{block + 1} {mode:10} {row['delivered']}/{width} {row['delivery_ms']} ms",
                    flush=True,
                )
                if row["cleanup_errors"]:
                    break
        except Exception as error:
            report["errors"].append(failure(error))
        finally:
            try:
                retire(client, run_id)
            except Exception as error:
                report["errors"].append("cleanup_" + failure(error))
            report["summary"] = summarize([g for g in groups if "wall_ms" in g])
            complete = len(groups) == len(plan) and all("wall_ms" in g for g in groups)
            ok = (
                complete
                and not report["errors"]
                and all(
                    not row["incomplete"] and not row["cleanup_pending"]
                    for row in report["summary"]
                )
            )
            report.update(status="passed" if ok else "failed", finished_at=utc_now())
            save()
    return ok


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--kind", help="Dedicated Kind cluster name for cgroup and trace measurements"
    )
    parser.add_argument("--widths", nargs="+", type=int, default=[1, 4, 16])
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument(
        "--wait-idle", type=int, default=0, help="Wait for N idle Carriers per Kind worker"
    )
    parser.add_argument(
        "--unpinned",
        action="store_true",
        help="Skip cross-node L1 prewarming. Origin can still hit L1",
    )
    parser.add_argument(
        "--history",
        action="store_true",
        help="Locate the rounding error across 639 historical prefixes",
    )
    args = parser.parse_args()
    if not os.getenv("KONTINUE_TENANT_TOKEN"):
        parser.error("Set KONTINUE_TENANT_TOKEN")
    if (
        args.rounds < 1
        or len(args.widths) != len(set(args.widths))
        or not all(1 <= n <= 64 for n in args.widths)
    ):
        parser.error("Expected positive rounds and distinct widths between 1 and 64")
    if args.wait_idle < 0 or (args.wait_idle and not args.kind):
        parser.error("Pool gating requires --kind and a nonnegative target")
    if not run(args):
        parser.exit(
            1, "Incomplete experiment. Inspect report.json before using the measurements.\n"
        )


if __name__ == "__main__":
    main()
