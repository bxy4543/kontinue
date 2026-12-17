"""In-memory code search and repair fixture. Only built-in patch choices run."""

import ast
import base64
import difflib
import json
import math
import resource
import secrets
import sys
import time
import zlib
from collections import Counter
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

ORIGINAL = "math.ceil(p * len(values) / 100) - 1"
DEFECT = "math.floor(p * len(values) / 100) - 1"
FIXES = (ORIGINAL, "len(values) - 1", "len(values) // 2", "0")
CASES = ((1, 1), (2, 2), (10, 10), (20, 19), (21, 20), (40, 38))
ARTIFACT = "/tmp/candidate.json"


def compile_reporter(function: str):
    # The function comes exclusively from the pinned repository fixture. Never
    # compile text from a request, including a serialized search result.
    scope = {"math": math, "Counter": Counter, "utc_now": lambda: ""}
    exec(compile(function, "reporting.py", "exec"), scope)
    return scope["finalize"]


def replay_history(function: str, history: list[float]) -> list[int]:
    # Find historical prefixes on which this rounding defect changes p95.
    # Transfer only the failing sizes. The archived inputs are already indexed.
    finalize = compile_reporter(function)
    failures = []
    samples = [{"ready_ms": value} for value in history]
    for n in range(2, len(history) + 1):
        case = dict(samples=samples[:n], wall_ms=1, suite="history")
        finalize(dict(cases=[case], suites=["history"], errors=[]))
        reference = sorted(history[:n])[(95 * n - 1) // 100]
        if case["latency_ms"]["ready_ms"]["p95"] != reference:
            failures.append(n)
    return failures


def exercise(function: str) -> list[int]:
    finalize = compile_reporter(function)
    values = []
    for n, _ in CASES:
        samples = [{"ready_ms": value} for value in range(n, 0, -1)]
        samples.append({"error": "failed", "ready_ms": 5000})
        case = dict(samples=samples, wall_ms=1, suite="fixture")
        finalize(dict(cases=[case], suites=["fixture"], errors=[]))
        values.append(case["latency_ms"]["ready_ms"]["p95"])
    return values


class Index:
    def __init__(self, files: dict[str, str], history: list[float]):
        self.history = history
        self.symbols = {}
        for path, source in files.items():
            lines = source.splitlines(keepends=True)
            for node in ast.parse(source).body:
                if isinstance(node, ast.FunctionDef):
                    self.symbols[path, node.name] = "".join(
                        lines[node.lineno - 1 : node.end_lineno]
                    )
        self.context: dict | None = None
        self.position: int | None = None

    def prepare(self) -> dict:
        if self.context is not None:
            raise ValueError("Already prepared")
        matches = [
            (path, source)
            for (path, name), source in self.symbols.items()
            if name == "finalize" and "latency_ms" in source and ORIGINAL in source
        ]
        ((path, source),) = matches
        if source.count(ORIGINAL) != 1:
            raise ValueError("Changed percentile implementation")
        broken = source.replace(ORIGINAL, DEFECT)
        observed = exercise(broken)
        if observed == [expected for _, expected in CASES]:
            raise ValueError("Fixture failed to reproduce the defect")
        self.context = dict(
            path=path,
            source=broken,
            observed=observed,
            failures=replay_history(broken, self.history),
            marker=secrets.token_hex(16),
        )
        return self.context

    def load(self, context: dict) -> None:
        if self.context is not None:
            raise ValueError("Already prepared")
        source = self.symbols[context["path"], "finalize"].replace(ORIGINAL, DEFECT)
        if context["source"] != source:
            raise ValueError("Unexpected search result")
        self.context = dict(context, source=source)

    def candidate(self, position: int) -> dict:
        if (
            not self.context
            or self.position is not None
            or type(position) is not int
            or position < 0
        ):
            raise ValueError("Invalid or repeated candidate")
        self.position = position
        source = self.context["source"]
        replacement = FIXES[position % len(FIXES)]
        fixed = source.replace(DEFECT, replacement)
        path = self.context["path"]
        patch = "".join(
            difflib.unified_diff(
                source.splitlines(True), fixed.splitlines(True), "a/" + path, "b/" + path
            )
        )
        return {
            **self.state(),
            "diff": patch,
            "observed": exercise(fixed),
            "failures": self.context["failures"],
        }

    def state(self) -> dict:
        if not self.context:
            raise ValueError("Task not prepared")
        return dict(marker=self.context["marker"], position=self.position)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        self.send_response(200 if self.path == "/ready" else 404)
        self.end_headers()

    def do_POST(self) -> None:
        start = time.process_time_ns()
        try:
            size = int(self.headers["Content-Length"])
            if not 1 <= size <= 32768:
                raise ValueError("Bad input")
            data = json.loads(self.rfile.read(size))
            if self.path == "/prepare":
                result = index.prepare()
            elif self.path == "/load":
                index.load(data)
                result = index.state()
            elif self.path == "/run":
                artifact = index.candidate(data)
                with Path(ARTIFACT).open("x") as file:
                    json.dump(artifact, file)
                result = index.state()
            elif self.path == "/state":
                result = index.state()
            else:
                self.send_error(404)
                return
        except (KeyError, TypeError, ValueError, OSError):
            self.send_error(409)
            return
        body = json.dumps(
            dict(
                result=result,
                cpu_ns=time.process_time_ns() - start,
                peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            )
        ).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    files, history = json.loads(zlib.decompress(base64.b64decode(sys.argv[1])))
    index = Index(files, history)
    HTTPServer(("127.0.0.1", 8181), Handler).serve_forever()
