"""Local checks for the live branch comparison and its failure accounting."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import compare_branches as bench
from audit_branches import audit_group
from branches import guest
from branches.kind import integrate


class RepairTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.files = {name: (bench.ROOT / name).read_text() for name in bench.SOURCES}
        _, cls.reference = bench.fixture()

    def test_serialized_context_and_independent_writes(self) -> None:
        parent = guest.Index(self.files, [])
        context = parent.prepare()
        for position in range(8):
            child = guest.Index(self.files, [])
            child.load(json.loads(json.dumps(context)))
            result = child.candidate(position)
            checks = bench.verify_artifact(
                json.dumps(result).encode(), position, context["marker"], self.reference
            )
            self.assertEqual(checks["correct"], position % 4 == 0)
            self.assertIsNone(parent.state()["position"])
            with self.assertRaises(ValueError):
                child.candidate(position + 1)

    def test_corrupt_or_cross_branch_evidence_is_rejected(self) -> None:
        index = guest.Index(self.files, [])
        context = index.prepare()
        actual = index.candidate(0)
        for changed in (
            dict(position=4),
            dict(marker="other"),
            dict(diff="bad"),
            dict(observed=[]),
            dict(failures=[1]),
        ):
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                bench.verify_artifact(
                    json.dumps({**actual, **changed}).encode(), 0, context["marker"], self.reference
                )
        with self.assertRaises(ValueError):
            guest.Index(self.files, []).load(dict(context, source="unknown"))

    def test_offline_audit_detects_reused_trials_and_changed_files(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)
            (path / "intent.json").write_text(json.dumps(dict(owner="trial", ids=["trial-0"])))
            index = guest.Index(self.files, [])
            marker = index.prepare()["marker"]
            evidence = json.dumps(index.candidate(0)).encode()
            (path / "0.json").write_bytes(evidence)
            row = dict(position=0, sandbox_id="trial-0")
            row.update(bench.verify_artifact(evidence, 0, marker, self.reference))
            group = dict(mode="template", count=1, delivered=1, candidates=[row], cleanup_errors={})
            seen = set()
            audit_group(path, group, self.reference, seen)
            with self.assertRaises(ValueError):
                audit_group(path, group, self.reference, seen)
            (path / "0.json").write_bytes(evidence + b" ")
            with self.assertRaises(ValueError):
                audit_group(path, group, self.reference, set())

    def test_replays_real_history_and_exposes_counterexamples(self) -> None:
        source = guest.Index(self.files, []).prepare()["source"]
        self.assertEqual(guest.replay_history(source, [1, 2, 3, 4]), [2, 3, 4])
        self.assertEqual(
            guest.replay_history(source.replace(guest.DEFECT, guest.ORIGINAL), [1, 2, 3, 4]), []
        )
        _, expected = bench.fixture(True)
        self.assertTrue(expected[0]["failures"])
        self.assertTrue(all(x["failures"] == expected[0]["failures"] for x in expected))
        self.assertEqual(expected[0]["diff"], self.reference[0]["diff"])


class TrialTests(unittest.TestCase):
    def test_mixed_fork_response_keeps_successes_and_rejects_replacements(self) -> None:
        child = dict(sandboxId="a")
        reply = [dict(childId="b", error="private"), dict(childId="a", sandbox=child)]
        self.assertEqual(bench.fork_results(["a", "b"], reply), {"a": child})
        self.assertEqual(bench.fork_results(["a"], [child]), {"a": child})
        for broken in (reply[:1], [child, child], [child, dict(childId="b", sandbox=child)]):
            with self.assertRaises(ValueError):
                bench.fork_results(["a", "b"], broken)

    def test_refuse_to_delete_a_new_execution_or_template(self) -> None:
        client = MagicMock()
        trial = bench.Trial(client, {}, "", [], "template", 1, Path("."))
        sid = trial.ids[0]
        trial.instances[sid] = ("life", 1)
        info = dict(
            sandboxId=sid, metadata={"trial": trial.owner}, lifecycleId="life", executionId=1
        )
        for changed in (
            dict(sandboxId="other"),
            dict(metadata={"trial": "other"}),
            dict(executionId=2),
            dict(lifecycleId="other"),
        ):
            with self.subTest(changed=changed):
                client._request.return_value = {**info, **changed}
                self.assertIsNotNone(trial.release(sid))
        client.delete_sandbox.assert_not_called()
        client.get_template.return_value = dict(templateId="old", name="old", version=2)
        with self.assertRaises(ValueError):
            bench.retire(client, "old")
        client.delete_template.assert_not_called()

    def test_parent_failure_preserves_all_positions_and_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            trial = bench.Trial(MagicMock(), {}, "", [], "fork", 4, Path(temp) / "trial")
            with (
                patch.object(trial, "prepare", side_effect=TimeoutError("private")),
                patch.object(trial, "release", return_value=None) as release,
            ):
                result = trial.run()
            self.assertEqual(release.call_count, 5)
            self.assertEqual(result["delivered"], 0)
            self.assertEqual(len(result["candidates"]), 4)
            self.assertNotIn("private", (trial.directory / "result.json").read_text())
            self.assertTrue(all(r["error"] == "not_delivered" for r in result["candidates"]))

    def test_rotation_and_incomplete_groups(self) -> None:
        order = bench.schedule([1, 4, 16], 4)
        self.assertEqual(len(order), 48)
        for width in (1, 4, 16):
            self.assertEqual({m for _, w, m in order[::4] if w == width}, set(bench.MODES))
        base = dict(
            count=4,
            mode="fork",
            candidates=[{}] * 4,
            wall_ms=100,
            cleanup_ms=20,
            delivery_ms=80,
            delivered=4,
            cleanup_errors={},
        )
        failed = dict(
            base, delivery_ms=700, wall_ms=900, delivered=3, cleanup_errors={"one": "timeout"}
        )
        (summary,) = bench.summarize([base, failed])
        self.assertEqual(summary["delivery_ms"]["p95"], 80)
        self.assertEqual(summary["scorable_per_s"], 7)
        self.assertEqual(summary["incomplete"], 1)
        self.assertEqual(summary["cleanup_pending"], 1)
        self.assertNotIn("delivery_ms", bench.summarize([failed])[0])

    def test_worker_counter_deltas_and_memory_integral(self) -> None:
        result = integrate([(0, 100, 2**30), (2, 1_000_100, 3 * 2**30)])
        self.assertEqual(result["worker_cpu_ms"], 1000)
        self.assertEqual(result["worker_gib_seconds"], 4)
        with self.assertRaises(ValueError):
            integrate([(0, 2, 1), (1, 1, 1)])

    def test_lost_fork_response_reuses_key_and_children(self) -> None:
        client = MagicMock()
        trial = bench.Trial(client, {"goldenSnapshotId": "golden"}, "", [], "fork", 2, Path("."))
        trial.instances[trial.parent] = ("life", 1)
        children = [
            dict(sandboxId=sid, executionId=2, activeSnapshotId="capture") for sid in trial.ids
        ]
        client.fork.side_effect = [TimeoutError("dropped response"), children]
        with (
            patch.object(trial, "create"),
            patch.object(bench, "rpc", return_value={"marker": "same"}),
        ):
            trial.prepare()
        self.assertEqual(client.fork.call_count, 2)
        self.assertEqual(client.fork.call_args_list[0], client.fork.call_args_list[1])
        self.assertEqual(trial.result["fork_requests"], 2)
        self.assertEqual(trial.result["fork_snapshot"], "capture")

    def test_interruption_does_not_lose_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            trial = bench.Trial(MagicMock(), {}, "", [], "template", 4, Path(temp) / "trial")
            with (
                patch.object(trial, "launch", side_effect=KeyboardInterrupt),
                patch.object(trial, "release", return_value=None) as release,
            ):
                with self.assertRaises(KeyboardInterrupt):
                    trial.run()
            self.assertEqual(release.call_count, 4)
            result = json.loads((trial.directory / "result.json").read_text())
            self.assertEqual(result["error"], "interrupted")
            self.assertEqual(result["delivered"], 0)
