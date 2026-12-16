"""Opt-in crash recovery drill. Use a dedicated development deployment."""

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path

from batch import Candidate, run_batch
from environment import HERE, workload
from kontinue import APIError, Client


@unittest.skipUnless(os.getenv("KONTINUE_TEST_LIVE_BATCH") == "1", "requires dedicated Kontinue")
class LiveBatch(unittest.TestCase):
    def test_kill_runner_then_resume_twice(self):
        self.assertTrue(os.getenv("KONTINUE_TENANT_TOKEN"))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            cmd = [sys.executable, str(HERE / "replay.py"), "--output", directory]
            with subprocess.Popen(cmd) as runner:
                try:
                    finished, running = self.wait_for_partial_group(path, runner)
                finally:
                    runner.kill()
                    runner.wait()
            subprocess.run([*cmd, "--resume"], check=True, timeout=180)
            results = path / "results.jsonl"
            data = results.read_bytes()
            rows = [json.loads(line) for line in data.splitlines()]
            tasks = [t for t in workload()[0] if t.split == "eval"]
            self.assertEqual(len(rows), 24)
            for index, task in enumerate(tasks):
                row = rows[index]
                self.assertEqual(row["position"], index)
                self.assertEqual(row["status"], "succeeded")
                self.assertEqual(task.score(row["stdout"], row["stdout"]), 1)
                self.assertFalse(row["cleanup_pending"])
            for before in finished + running:
                self.assertEqual(rows[before["position"]]["sandbox_id"], before["sandbox_id"])
            subprocess.run([*cmd, "--resume"], check=True, timeout=90)
            self.assertEqual(results.read_bytes(), data)

            client = Client(timeout=90)
            snapshot = rows[0]["snapshot_id"]
            try:
                # Drop a successful command response after dispatch. The next
                # request must find its exact marker without issuing a second exec.
                class LostReply(Client):
                    launches = 0

                    def _sandbox_request(
                        self, sandbox_id, access_token, method, path, payload=None
                    ):
                        result = super()._sandbox_request(
                            sandbox_id, access_token, method, path, payload
                        )
                        if path == "/v1/process/exec":
                            self.launches += 1
                            raise TimeoutError("injected lost launch response")
                        return result

                lost = LostReply(timeout=90)
                file = "/tmp/answer.txt"
                item = Candidate(
                    "file", "printf 42 > /tmp/answer.txt && printf ready", "", artifacts=(file,)
                )
                (output,) = run_batch(lost, snapshot, [item], path / "artifact")
                self.assertEqual(lost.launches, 1)
                self.assertEqual(output.stdout, "ready")
                self.assertEqual(output.artifacts[file]["base64"], "NDI=")
                self.assertFalse(output.cleanup_pending)
                # A real timeout must keep the other three observations and
                # leave a separate record for each failed attempt.
                group = [Candidate("duplicate", "printf ok", "")] * 3
                group.append(Candidate("timeout", "sleep 5", "", timeout=1, retry_safe=True))
                partial = run_batch(client, snapshot, group, path / "timeout")
                self.assertEqual([r.stdout for r in partial], ["ok", "ok", "ok", None])
                self.assertEqual((partial[-1].error, partial[-1].attempt), ("timeout", 2))
                self.assertFalse(any(r.cleanup_pending for r in partial))
                for batch in (path, path / "timeout", path / "artifact"):
                    for raw in (batch / "attempts.jsonl").read_text().splitlines():
                        sandbox = json.loads(raw)["sandbox_id"]
                        with self.assertRaises(APIError) as missing:
                            client._request("GET", f"/v1/sandboxes/{sandbox}")
                        self.assertEqual(missing.exception.status, 404)
            finally:
                client._request("DELETE", f"/v1/snapshots/{snapshot}")

    def wait_for_partial_group(
        self, path: Path, runner: subprocess.Popen
    ) -> tuple[list[dict], list[dict]]:
        deadline = time.monotonic() + 120
        db = path / "batch.sqlite3"
        while runner.poll() is None and time.monotonic() < deadline:
            time.sleep(0.005)
            if not db.exists():
                continue
            try:
                with closing(sqlite3.connect(f"{db.as_uri()}?mode=ro", uri=True)) as connection:
                    rows = [
                        json.loads(record)
                        for (record,) in connection.execute("SELECT record FROM attempts")
                    ]
            except sqlite3.OperationalError:
                continue  # The runner may still be initializing the schema.
            done = [r for r in rows if r["status"] == "succeeded"]
            active = [r for r in rows if r["status"] == "executing" and r["pid"]]
            if len(done) >= 4 and active:
                return done, active
        self.fail("No in-flight command observed during the crash drill")
