import base64
import json
import unittest
from argparse import Namespace
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import warm
from warm_report import measured, wave_summary


def wave(block: int, arm: str = "now") -> dict:
    rows, spans = [], []
    for i in range(16):
        tid = f"{block}-{arm}-{i}"
        rows.append(
            {
                "id": tid,
                "tid": tid,
                "template": i % 2,
                "node": i % 2,
                "pool": "WARM_POOL",
                "arena": "L1_TMPFS",
                "prepared": False,
                "api": 90,
                "ready": 100,
            }
        )
        for name, a, b in [
            ("apiserver.create_sandbox", 0, 90),
            ("placement.select_and_claim_slot", 5, 20),
            ("hydrator.hydrate_slot", 25, 80),
            ("hydrator.wait_native_restore", 30, 35),
            ("runsc.restore", 35, 65),
        ]:
            spans.append(
                {
                    "tid": tid,
                    "name": name,
                    "start": f"2026-12-05T00:00:00.{a:03}Z",
                    "end": f"2026-12-05T00:00:00.{b:03}Z",
                }
            )
    return {"block": block, "arm": arm, "pool": [20, 20], "rows": rows, "spans": spans}


class WarmRunnerTest(unittest.TestCase):
    def test_ready_pool_starts_one_burst_per_wave_without_sleeping(self) -> None:
        samples = [wave(-1), wave(0)]
        credentials = {
            "tenants.json": base64.b64encode(b'{"local":["fixture"]}').decode(),
            "trace-token": "",
        }
        with TemporaryDirectory() as directory, ExitStack() as stack:
            args = Namespace(cluster="test", out=Path(directory) / "run", waves=1)
            stack.enter_context(
                patch.object(
                    warm.subprocess, "check_output", return_value=json.dumps({"data": credentials})
                )
            )
            stack.enter_context(patch.object(warm, "forward", return_value=""))
            client = stack.enter_context(patch.object(warm, "Client")).return_value
            client.create_template.side_effect = [
                {"phase": "Ready", "goldenSnapshotId": name} for name in ("a", "b")
            ]
            ready = stack.enter_context(patch.object(warm, "wait_full", return_value=[20, 20]))
            stack.enter_context(
                patch.object(warm, "burst", side_effect=[w["rows"] for w in samples])
            )
            stack.enter_context(
                patch.object(warm, "traces", side_effect=[w["spans"] for w in samples])
            )
            sleep = stack.enter_context(patch.object(warm.time, "sleep"))
            stack.enter_context(patch("builtins.print"))
            warm.run(args, stack)
            sleep.assert_not_called()
            self.assertEqual(ready.call_count, 2)
            records = (args.out / "waves.jsonl").read_text().splitlines()
            self.assertEqual(list(map(json.loads, records)), samples)


class WarmReportTest(unittest.TestCase):
    def setUp(self):
        self.waves = [wave(i) for i in range(-1, 2)]

    def test_validate_warmup_but_exclude_from_metrics(self):
        rows = list(measured(self.waves, 2))
        self.assertEqual(len(rows), 32)
        self.assertEqual({r["block"] for r in rows}, {0, 1})
        self.assertEqual(rows[0]["queue"], 5)
        self.assertEqual(rows[0]["command"], 10)
        groups = list(wave_summary(rows))
        self.assertEqual(len(groups), 2)
        self.assertEqual(groups[0]["mean_ready"], 100)
        self.assertEqual(groups[0]["peak_worker"], 16)
        self.waves[0]["pool"] = [19, 20]
        with self.assertRaisesRegex(ValueError, "pool"):
            list(measured(self.waves, 2))

    def test_reject_incomplete_or_repeated_samples(self):
        with self.assertRaisesRegex(ValueError, "Missing waves"):
            list(measured(self.waves[:-1], 2))
        self.waves[-1]["rows"][0]["id"] = self.waves[0]["rows"][0]["id"]
        with self.assertRaisesRegex(ValueError, "Repeated sandbox"):
            list(measured(self.waves, 2))

    def test_reject_unexpected_or_duplicate_waves(self) -> None:
        for extra in (wave(0, "idle"), wave(0), wave(2)):
            with self.subTest(extra=extra["arm"]), self.assertRaisesRegex(ValueError, "Unexpected"):
                list(measured([*self.waves, extra], 2))

    def test_missing_wait_is_not_zero(self):
        self.waves[-1]["spans"].pop(3)
        with self.assertRaisesRegex(ValueError, "wait_native_restore"):
            list(measured(self.waves, 2))
