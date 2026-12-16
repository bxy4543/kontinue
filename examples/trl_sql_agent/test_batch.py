"""Faults at the SDK boundary use the same runner and journal as live rollouts."""

import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from batch import Candidate, run_batch
from journal import exclusive
from kontinue import APIError, CommandResult


class FakeCluster:
    def __init__(self):
        self.snapshot = "snap-one"
        self.live = {}
        self.creates = []
        self.starts = []
        self.deleted = []
        self.outputs = {}
        self.commands = {}
        self.lose_launch = self.forget_process = False
        self.file_size = 3
        self.file_read = MagicMock(return_value=b"abc")
        self.client = MagicMock()
        self.client.create_sandbox.side_effect = self.create
        self.client.connect.side_effect = self.get
        self.client.delete_sandbox.side_effect = self.delete
        self.client._request.side_effect = self.lookup

    def get(self, sandbox_id):
        if sandbox_id not in self.live:
            raise APIError(404, "not_found", "")
        return self.live[sandbox_id]

    def lookup(self, method, path):
        if path.startswith("/v1/snapshots/"):
            return {"snapshotId": self.snapshot}
        return self.get(path.rsplit("/", 1)[1])

    def create(self, *, sandbox_id, metadata, idempotency_key, snapshot_id, **_):
        self.creates.append((sandbox_id, idempotency_key))
        return self.live.setdefault(
            sandbox_id,
            dict(
                sandboxId=sandbox_id,
                metadata=metadata,
                lifecycleId="original",
                executionId=1,
                activeSnapshotId=snapshot_id,
                accessToken="private-access-token",
                state="RUNNING",
            ),
        )

    def delete(self, sandbox_id):
        self.deleted.append(sandbox_id)
        del self.live[sandbox_id]

    def box(self, client, info):
        from kontinue import Sandbox

        box = Sandbox(client, info)

        def start(command, *, stdin, **kwargs):
            self.starts.append(stdin)
            self.outputs[box.sandbox_id] = stdin
            if not self.forget_process:
                self.commands[box.sandbox_id] = [
                    MagicMock(pid=42, command=["/bin/sh", "-c", command])
                ]
            if self.lose_launch:
                raise TimeoutError("lost connection")
            return MagicMock(pid=42)

        def wait(pid, **kwargs):
            data = self.outputs[box.sandbox_id]
            return self.outcome(data)

        box.commands = MagicMock()
        box.commands.run.side_effect = start
        box.commands.list.side_effect = lambda: self.commands.get(box.sandbox_id, [])
        box.commands.wait.side_effect = wait
        box.files = MagicMock()
        box.files.get_info.return_value.size = self.file_size
        box.files.read = self.file_read
        return box

    def outcome(self, data):
        return CommandResult(pid=42, stdout=data, stderr="", exit_code=0)


class BatchTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name)
        self.api = FakeCluster()
        self.enterContext(patch("batch.Sandbox", side_effect=self.api.box))
        self.items = [Candidate(str(n), "cat", str(n), retry_safe=True) for n in range(4)]

    def execute(self, attempts=1):
        return run_batch(
            self.api.client,
            self.api.snapshot,
            self.items,
            self.path,
            max_attempts=attempts,
            workers=4,
        )

    def test_fourth_timeout_preserves_three_observations_and_only_retries_fourth(self):
        success = self.api.outcome

        def fail_last(data):
            if data == "3":
                return CommandResult(pid=42, stdout="", stderr="", exit_code=124, timed_out=True)
            return success(data)

        self.api.outcome = fail_last
        first = self.execute()
        self.assertEqual([r.stdout for r in first], ["0", "1", "2", None])
        self.assertEqual(first[3].error, "timeout")
        self.assertEqual(first[3].failed_step, "executing")
        self.assertEqual(first[3].exit_code, 124)
        self.assertFalse(self.api.live)
        self.api.outcome = success
        self.assertEqual(self.execute(), first)
        second = self.execute(2)
        self.assertEqual([r.stdout for r in second], list("0123"))
        self.assertEqual([r.attempt for r in second], [1, 1, 1, 2])
        self.assertCountEqual(self.api.starts, list("01233"))
        self.assertEqual(self.execute(3), second)
        self.assertEqual(len(self.api.starts), 5)
        for name, count in [("results", 4), ("attempts", 5)]:
            rows = (self.path / f"{name}.jsonl").read_text()
            self.assertEqual(len(rows.splitlines()), count)
            self.assertNotIn("private-access-token", rows)
            self.assertTrue(
                all(json.loads(line)["snapshot_id"] == "snap-one" for line in rows.splitlines())
            )

    def test_lost_create_reply_reuses_the_same_intent(self):
        self.items = self.items[:1]

        def lose_reply(**options):
            created = self.api.create(**options)
            if len(self.api.creates) == 1:
                raise TimeoutError("sensitive details")
            return created

        self.api.client.create_sandbox.side_effect = lose_reply
        (result,) = self.execute()
        self.assertEqual(result.status, "succeeded")
        self.assertEqual(len(self.api.creates), 2)
        self.assertEqual(self.api.creates[0], self.api.creates[1])
        self.assertEqual(self.api.starts, ["0"])

    def test_failed_activation_requires_a_new_sandbox_before_dispatch(self):
        self.items = [Candidate("write", "cat", "once")]

        def failed(**options):
            created = self.api.create(**options)
            if len(self.api.creates) == 1:
                created["state"] = "FAILED"
                raise APIError(503, "worker_unavailable", "")
            return created

        self.api.client.create_sandbox.side_effect = failed
        (row,) = self.execute(2)
        self.assertEqual(row.status, "succeeded")
        self.assertEqual(row.attempt, 2)
        self.assertEqual(self.api.starts, ["once"])
        self.assertEqual(len(set(self.api.deleted)), 2)
        self.assertFalse(self.api.live)

    def test_process_exit_between_dispatch_and_result_resumes_pid(self):
        self.items = self.items[:1]
        self.api.outcome = MagicMock(
            side_effect=[SystemExit, CommandResult(pid=42, stdout="ok", stderr="", exit_code=0)]
        )
        with self.assertRaises(SystemExit):
            self.execute()
        self.assertEqual(len(self.api.live), 1)
        (row,) = self.execute()
        self.assertEqual(row.stdout, "ok")
        self.assertEqual(self.api.starts, ["0"])
        self.assertEqual(row.pid, 42)
        self.assertFalse(self.api.live)

    def test_lost_launch_reply_is_reconciled_by_command_marker(self):
        self.items = [Candidate("write", "cat", "once")]
        self.api.lose_launch = True
        (row,) = self.execute()
        self.assertEqual(row.stdout, "once")
        self.assertEqual(self.api.starts, ["once"])
        self.assertFalse(self.api.live)

    def test_ambiguous_non_repeatable_command_stays_unknown(self):
        self.items = [Candidate("write", "cat", "once")]
        self.api.lose_launch = True
        self.api.forget_process = True
        (row,) = self.execute(3)
        self.assertEqual((row.status, row.error), ("unknown", "launch_unconfirmed"))
        self.assertIsNone(row.stdout)
        self.assertEqual(self.execute(4), [row])
        self.assertEqual(self.api.starts, ["once"])
        self.assertFalse(self.api.live)

    def test_cleanup_failure_cannot_replay_result(self):
        self.items = self.items[:1]
        self.api.client.delete_sandbox.side_effect = TimeoutError("sensitive details")
        (row,) = self.execute()
        self.assertEqual(row.status, "succeeded")
        self.assertTrue(row.cleanup_pending)
        self.assertNotIn(
            "sensitive details", (self.path / "batch.sqlite3").read_bytes().decode(errors="ignore")
        )
        self.api.client.delete_sandbox.side_effect = self.api.delete
        (row,) = self.execute()
        self.assertFalse(row.cleanup_pending)
        self.assertEqual(self.api.starts, ["0"])
        self.assertFalse(self.api.live)

    def test_crash_after_delete_does_not_repeat_scored_work(self):
        self.items = self.items[:1]

        def lost_delete(sandbox_id):
            self.api.delete(sandbox_id)
            raise SystemExit

        self.api.client.delete_sandbox.side_effect = lost_delete
        with self.assertRaises(SystemExit):
            self.execute()
        (row,) = self.execute()
        self.assertEqual(row.stdout, "0")
        self.assertFalse(row.cleanup_pending)
        self.assertEqual(len(self.api.deleted), 1)
        self.assertEqual(self.api.starts, ["0"])

    def test_missing_snapshot_authorization_blocks_cached_results(self):
        self.execute()
        self.api.client._request.side_effect = APIError(404, "not_found", "")
        with self.assertRaises(APIError):
            self.execute()
        self.assertEqual(len(self.api.creates), 4)

    def test_stale_execution_never_submits_or_deletes_replacement(self):
        self.items = self.items[:1]

        def change_owner(data):
            next(iter(self.api.live.values()))["executionId"] += 1
            return CommandResult(pid=42, stdout=data, stderr="", exit_code=0)

        self.api.outcome = change_owner
        (row,) = self.execute(3)
        self.assertEqual(row.error, "ownership_changed")
        self.assertTrue(row.cleanup_pending)
        self.assertIsNone(row.stdout)
        self.assertEqual(self.execute(3), [row])
        self.assertFalse(self.api.deleted)
        self.assertEqual(self.api.starts, ["0"])

    def test_artifact_transfer_restart_preserves_pid_and_digest(self):
        self.items = [Candidate("files", "cat", "data", artifacts=("/tmp/out",))]
        self.api.file_read = MagicMock(side_effect=[SystemExit, b"abc"])
        with self.assertRaises(SystemExit):
            self.execute()
        (row,) = self.execute()
        self.assertEqual(self.api.starts, ["data"])
        self.assertEqual(row.artifacts["/tmp/out"]["base64"], "YWJj")
        self.assertEqual(row.artifacts["/tmp/out"]["sha256"], hashlib.sha256(b"abc").hexdigest())
        self.assertFalse(self.api.live)

    def test_output_limits_and_allowlist(self):
        for path in ("../tmp/output", "/tmp/../secret", "/tmp//abc", "/etc/config"):
            with self.assertRaises(ValueError):
                Candidate("files", "cat", "data", artifacts=(path,))
        self.items = [Candidate("files", "cat", "data", artifacts=("/tmp/out",))]
        self.api.file_size = 1024 * 1024 + 1
        (row,) = self.execute(2)
        self.assertEqual(row.error, "invalid_output")
        self.assertFalse(row.artifacts)
        self.assertFalse(self.api.live)

    def test_reject_changed_inputs_and_duplicate_writer(self):
        self.execute()
        with exclusive(self.path), self.assertRaisesRegex(RuntimeError, "Another runner"):
            self.execute()
        self.items.reverse()
        with self.assertRaisesRegex(ValueError, "Batch inputs"):
            self.execute()
        self.items.reverse()
        self.api.snapshot = "another"
        with self.assertRaisesRegex(ValueError, "Batch inputs"):
            self.execute()
        self.assertEqual(len(self.api.creates), 4)

    def test_lost_ledger_is_not_an_empty_batch(self):
        self.execute()
        ledger = self.path / "batch.sqlite3"
        ledger.write_bytes(b"")
        with self.assertRaisesRegex(ValueError, "Missing execution ledger"):
            self.execute()
        ledger.unlink()
        with self.assertRaisesRegex(ValueError, "Missing execution ledger"):
            self.execute()
        self.assertEqual(len(self.api.creates), 4)

    def test_failed_build_and_lost_template_delete_reply(self):
        from environment import workload
        from replay import query, run_queries

        inputs = [query(workload()[0][0], "123.000")]
        client = self.api.client
        client.get_template.side_effect = APIError(404, "not_found", "")
        client.delete_template.side_effect = [None, TimeoutError("lost response")]

        def build(**options):
            phase = "Failed" if client.templates.create.call_count == 1 else "Ready"
            return dict(
                name=options["name"],
                templateId=options["template_id"],
                version=1,
                phase=phase,
                goldenSnapshotId=self.api.snapshot if phase == "Ready" else "",
            )

        client.templates.create.side_effect = build
        with self.assertRaisesRegex(RuntimeError, "build failed"):
            run_queries(client, self.path, inputs)
        with self.assertRaises(TimeoutError):
            run_queries(client, self.path)
        self.assertFalse(self.api.starts)
        (row,) = run_queries(client, self.path)
        self.assertEqual(row.stdout, "123.000")
        self.assertEqual(client.templates.create.call_count, 2)
        self.assertEqual(client.delete_template.call_count, 2)
        self.assertEqual(
            client.delete_template.call_args_list[0], client.delete_template.call_args_list[1]
        )

    def test_missing_artifact_is_a_collection_failure(self):
        self.items = [Candidate("file", "cat", "123", artifacts=("/tmp/out",))]
        self.api.file_read.side_effect = APIError(404, "not_found", "")
        (result,) = self.execute(3)
        self.assertEqual((result.status, result.failed_step), ("failed", "collecting"))
        self.assertEqual(result.error, "artifact_missing")
        self.assertEqual(result.stdout, "123")
        self.assertFalse(self.api.live)
        self.assertEqual(self.api.starts, ["123"])

    def test_sql_failure_retains_observations_without_rewards(self):
        from environment import workload
        from replay import query, run_queries

        task = workload()[0][0]
        inputs = [query(task, sql) for sql in ("100.123", "invalid", "empty", "bad")]
        results = run_queries(
            self.api.client, self.path, inputs, snapshot_id=self.api.snapshot, max_attempts=1
        )
        self.assertEqual([row.stdout for row in results], ["100.123", "invalid", "empty", None])
        self.assertEqual(results[3].error, "invalid_output")
        self.assertFalse(
            any(
                "reward" in json.loads(line)
                for line in (self.path / "results.jsonl").read_text().splitlines()
            )
        )
        self.api.outcome = lambda data: CommandResult(
            pid=42, stdout="200.123", stderr="", exit_code=0
        )
        results = run_queries(self.api.client, self.path, max_attempts=2)
        self.assertEqual(
            [row.stdout for row in results], ["100.123", "invalid", "empty", "200.123"]
        )
        self.assertCountEqual(self.api.starts, ["100.123", "invalid", "empty", "bad", "bad"])
        with self.assertRaisesRegex(ValueError, "SQL inputs"):
            run_queries(self.api.client, self.path, inputs[:-1])
