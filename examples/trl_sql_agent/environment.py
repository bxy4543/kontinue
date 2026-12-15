"""Benchmark questions, independent grading and isolated Kontinue executions."""

import json
import math
import os
import re
import shlex
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from statistics import mean

from kontinue import Client

HERE = Path(__file__).resolve().parent
DATA = HERE.parents[1] / "benchmark/kind-20261205-ms.json"
HELD_OUT = {3, 7, 12, 18}
METRICS = {"minimum": ("MIN", min), "maximum": ("MAX", max), "average": ("AVG", mean)}
IMAGE = "ghcr.io/lingdie/kontinue/python-agent:dev"


@dataclass(frozen=True)
class Task:
    cohort: str
    wave: int
    metric: str
    expected: float

    def _question(self, *, demo: bool) -> str:
        timing = "right after refill" if self.cohort == "now" else "after a quiet period"
        metric = {"minimum": "fastest", "maximum": "slowest", "average": "mean"}[self.metric]
        # Demonstrations name either the table or the statistic directly.
        # Online training must combine both mappings in the same query.
        if demo:
            if self.wave % 2:
                timing = f"of {self.cohort}"
            else:
                metric = self.metric
        return f"For wave {self.wave} {timing}, report the {metric} first-command latency."

    @property
    def question(self) -> str:
        return self._question(demo=False)

    @property
    def demo_question(self) -> str:
        return self._question(demo=True)

    @property
    def demonstration(self) -> str:
        op = METRICS[self.metric][0]
        return f"SELECT {op}(ms) FROM {self.cohort} WHERE wave = {self.wave};"

    @property
    def split(self) -> str:
        return "eval" if self.wave in HELD_OUT else "train"

    def score(self, observation: str, answer: str) -> float:
        if observation in {"invalid", "empty"}:
            return 0.0
        # The tool prints milliseconds to three decimals. Python grades the raw
        # samples independently, allowing either rounding direction at ties.
        if not math.isclose(float(observation), self.expected, abs_tol=0.000500001):
            return 0.25
        return 1.0 if answer.strip() == observation else 0.75


def workload() -> tuple[list[Task], dict]:
    samples = json.loads(DATA.read_text())
    tasks = []
    stores = {"/train": {}, "/eval": {}}
    for cohort in ("now", "idle"):
        for tables in stores.values():
            tables[cohort] = {}
        for wave, row in enumerate(samples[cohort], 1):
            split = "/eval" if wave in HELD_OUT else "/train"
            stores[split][cohort][wave] = row
            for metric, (_, aggregate) in METRICS.items():
                tasks.append(Task(cohort, wave, metric, aggregate(row)))
    return tasks, stores


@dataclass
class Environment:
    client: Client
    template_id: str

    def execute(self, task: Task, sql: str) -> tuple[str, str]:
        # The model controls stdin only. Transport, tool and cleanup errors must
        # abort the run instead of becoming negative examples for the policy.
        with self.client.sandboxes.create(self.template_id, idle_timeout_seconds=120) as box:
            result = box.commands.run(
                f"curl -fsS --max-time 4 --data-binary @- http://127.0.0.1:8000/{task.split}",
                stdin=sql,
                timeout=6,
            )
            observation = result.stdout.strip()
            if result.timed_out or not re.fullmatch(r"invalid|empty|[0-9]+\.[0-9]{3}", observation):
                raise RuntimeError("Missing or malformed SQLite response")
            return box.sandbox_id, observation


@contextmanager
def environment(stores: dict) -> Iterator[Environment]:
    if not os.getenv("KONTINUE_TENANT_TOKEN"):
        raise RuntimeError("Set KONTINUE_TENANT_TOKEN before running the example")
    client = Client(timeout=90)
    program = shlex.quote((HERE / "sql_tool.py").read_text())
    data = shlex.quote(json.dumps(stores, separators=(",", ":")))
    template = client.templates.create(
        name="trl-sql-agent",
        base_image=os.getenv("BASE_IMAGE", IMAGE),
        warmup_script=(
            f"python3 -c {program} {data} </dev/null >/dev/null 2>&1 &\n"
            "curl -fsS --retry 6 --retry-connrefused --retry-delay 1 "
            "--max-time 2 http://127.0.0.1:8000/ready >/dev/null"
        ),
        pin_in_l1_tmpfs=True,
    )
    template_id = template["templateId"]
    try:
        if template["phase"] != "Ready":
            raise RuntimeError(f"Template {template_id} did not become ready")
        yield Environment(client, template_id)
    finally:
        client.delete_template(template_id)
