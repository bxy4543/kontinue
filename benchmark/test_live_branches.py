"""Opt-in live fork replay and write isolation drill."""

import os
import secrets
import tempfile
import unittest
from pathlib import Path

import compare_branches as bench


@unittest.skipUnless(os.getenv("KONTINUE_TEST_LIVE_BRANCHES") == "1", "requires dedicated Kontinue")
class LostForkReplyTest(unittest.TestCase):
    def test_replay_claimed_children_without_duplicate_capture(self) -> None:
        self.assertTrue(os.getenv("KONTINUE_TENANT_TOKEN"))

        class LostReply(bench.Client):
            original = None

            def fork(self, sandbox_id: str, **options) -> list[dict]:
                reply = super().fork(sandbox_id, **options)
                ids = [
                    (child["sandboxId"], child["activeSnapshotId"], bench.identity(child))
                    for child in reply
                ]
                if self.original is None:
                    self.original = ids
                    raise TimeoutError("response discarded after commit")
                if self.original != ids:
                    raise AssertionError("fork replay changed the capture or execution")
                return reply

        warmup, expected = bench.fixture()
        name = "branches-" + secrets.token_hex(10)
        client = LostReply(timeout=120, retries=0)
        self.addCleanup(bench.retire, client, name)
        template = client.create_template(
            template_id=name,
            name=name,
            base_image=os.getenv("BASE_IMAGE", bench.IMAGE),
            warmup_script=warmup,
            pin_in_l1_tmpfs=True,
        )
        self.assertEqual(template["phase"], "Ready")
        with tempfile.TemporaryDirectory() as temp:
            trial = bench.Trial(client, template, warmup, expected, "fork", 4, Path(temp) / "fork")
            result = trial.run()
            self.assertEqual(result.get("fork_requests"), 2)
            self.assertNotIn("error", result)
            self.assertEqual(result["delivered"], 4)
            self.assertEqual(
                [r["correct"] for r in result["candidates"]], [True, False, False, False]
            )
            self.assertFalse(result["cleanup_errors"])
            self.assertEqual(len(set(x[1] for x in client.original)), 1)
