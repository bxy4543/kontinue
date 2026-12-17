"""Optional read-only measurements on a dedicated Kind deployment."""

import json
import os
import select
import subprocess
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from datetime import datetime
from itertools import pairwise
from threading import Event

# Keep one shell per node so the collector does not fork during a timed group.
SAMPLE = """
set -e
while read -r request; do
  read -r key cpu < /sys/fs/cgroup/cpu.stat
  test "$key" = usage_usec
  read -r memory < /sys/fs/cgroup/memory.current
  echo "$cpu $memory"
done
"""


def integrate(samples: list[tuple[float, int, int]]) -> dict:
    seconds = samples[-1][0] - samples[0][0]
    cpu = samples[-1][1] - samples[0][1]
    if seconds <= 0 or cpu < 0:
        raise ValueError("Invalid worker counter interval")
    memory = sum((b[0] - a[0]) * (b[2] + a[2]) / 2 for a, b in pairwise(samples))
    return dict(
        worker_cpu_ms=cpu / 1000,
        worker_gib_seconds=round(memory / 2**30, 5),
        worker_start_bytes=samples[0][2],
        worker_peak_bytes=max(s[2] for s in samples),
        meter_ms=round(seconds * 1000, 3),
    )


class Workers:
    def __init__(self, context: str, nodes: list[str], stack: ExitStack):
        if not nodes:
            raise ValueError("No Kind workers")
        self.context = context
        self.nodes = nodes
        self.shells = []
        for node in nodes:
            label = subprocess.check_output(
                [
                    "docker",
                    "inspect",
                    "--format",
                    '{{ index .Config.Labels "io.x-k8s.kind.cluster" }}',
                    node,
                ],
                text=True,
                timeout=10,
            ).strip()
            if context != "kind-" + label:
                raise ValueError("Worker does not belong to the selected Kind context")
            shell = stack.enter_context(
                subprocess.Popen(
                    ["docker", "exec", "-i", node, "sh", "-c", SAMPLE],
                    text=True,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                )
            )
            stack.callback(shell.stdin.close)
            self.shells.append(shell)
        self.sample()

    def sample(self) -> tuple[float, int, int]:
        for shell in self.shells:
            shell.stdin.write("read\n")
            shell.stdin.flush()
        cpu = memory = 0
        for shell in self.shells:
            if not select.select([shell.stdout], [], [], 5)[0]:
                raise TimeoutError("Worker counter read timed out")
            used, current = map(int, shell.stdout.readline().split())
            cpu += used
            memory += current
        return time.perf_counter(), cpu, memory

    @contextmanager
    def measure(self, row: dict) -> Iterator[None]:
        samples = [self.sample()]
        stop = Event()

        def poll() -> None:
            while not stop.wait(0.1):
                samples.append(self.sample())

        with ThreadPoolExecutor(1) as executor:
            reader = executor.submit(poll)
            try:
                yield
            finally:
                stop.set()
                reader.result()
                samples.append(self.sample())
                row.update(integrate(samples))

    def wait_for_pool(self, target: int, snapshot: str) -> None:
        script = """local out={}
        for i=1,#KEYS,2 do
          table.insert(out,redis.call('SCARD',KEYS[i]))
          local status=redis.call('GET',KEYS[i+1])
          table.insert(out,status or '{}')
        end
        return out"""
        keys = [
            key
            for node in self.nodes
            for key in (f"kt:pool:idle:{node}:default", f"kt:node:status:{node}")
        ]
        cmd = [
            "kubectl",
            "--context",
            self.context,
            "-n",
            "kontinue-system",
            "exec",
            "deploy/kontinue-redis",
            "--",
            "redis-cli",
            "--raw",
            "EVAL_RO",
            script,
            str(len(keys)),
            *keys,
        ]
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            data = subprocess.check_output(cmd, text=True, timeout=12).splitlines()
            if len(data) == len(keys) and all(
                int(data[i]) >= target
                and (not snapshot or snapshot in (json.loads(data[i + 1]).get("l1Snapshots") or []))
                for i in range(0, len(keys), 2)
            ):
                return
            time.sleep(0.25)
        raise TimeoutError("Carrier pool or L1 snapshot did not become ready")

    def capture(self, node: str, snapshot: str) -> dict:
        if not os.getenv("KONTINUE_TRACE_TOKEN"):
            return {}
        if node not in self.nodes:
            raise ValueError("Unknown capture node")
        raw = subprocess.check_output(
            [
                "docker",
                "exec",
                "-i",
                node,
                "curl",
                "-fsS",
                "--max-time",
                "10",
                "-H",
                "@-",
                "http://127.0.0.1:8082/debug/traces?limit=4000",
            ],
            input="Authorization: Bearer " + os.environ["KONTINUE_TRACE_TOKEN"] + "\n",
            text=True,
            timeout=12,
        )
        names = {
            "hydrator.driver_checkpoint": "driver_checkpoint_ms",
            "hydrator.execute_checkpoint": "node_checkpoint_ms",
        }
        timings = {}
        for span in json.loads(raw)["spans"] or []:
            if (
                span["name"] in names
                and (span.get("attributes") or {}).get("snapshot.id") == snapshot
            ):
                elapsed = datetime.fromisoformat(span["endTime"]) - datetime.fromisoformat(
                    span["startTime"]
                )
                timings[names[span["name"]]] = round(elapsed.total_seconds() * 1000, 3)
        return timings
