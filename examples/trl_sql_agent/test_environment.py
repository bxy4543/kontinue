"""Offline environment tests. No model download, training dependencies or cluster."""

import json
import os
import sqlite3
import unittest
from contextlib import closing
from unittest.mock import MagicMock, patch

from environment import Environment, environment, workload
from kontinue import CommandResult
from sql_tool import database, query


class WorkloadTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tasks, self.stores = workload()

    def test_all_queries_and_split_isolation(self) -> None:
        self.assertEqual(len(self.tasks), 120)
        self.assertEqual(len({t.question for t in self.tasks}), len(self.tasks))
        self.assertTrue(all(t.demo_question != t.question for t in self.tasks))
        self.assertEqual(sum(t.split == "eval" for t in self.tasks), 24)
        for path, tables in self.stores.items():
            with closing(database(json.loads(json.dumps(tables)))) as db:
                for task in self.tasks:
                    result = query(db, task.demonstration)
                    if path == f"/{task.split}":
                        self.assertEqual(task.score(result, result), 1.0)
                    else:
                        self.assertEqual(result, "empty")

    def test_only_bounded_read_queries(self) -> None:
        with closing(database(self.stores["/train"])) as db:
            for sql in (
                "SELECT 42",
                "SELECT MIN(ms) FROM idle",
                "DROP TABLE now",
                "SELECT MIN(ms) FROM sqlite_master WHERE wave = 1",
                "SELECT MIN(ms) FROM now WHERE wave = 1; DELETE FROM now",
                "SELECT MAX(ms) FROM idle WHERE wave = 1 OR 1",
            ):
                self.assertEqual(query(db, sql), "invalid")
            with self.assertRaises(sqlite3.OperationalError):
                db.execute("DELETE FROM now")
            self.assertEqual(query(db, "select min (ms) from now where wave=1"), "112.612")

    def test_execution_and_answer_are_both_required(self) -> None:
        task = self.tasks[0]
        self.assertEqual(task.score("invalid", "112.612"), 0)
        self.assertEqual(task.score("empty", "112.612"), 0)
        self.assertEqual(task.score("120.000", "120.000"), 0.25)
        self.assertEqual(task.score("112.612", "120.000"), 0.75)
        self.assertEqual(task.score("112.612", "112.612"), 1)

    def test_execution_error_aborts_and_releases_sandbox(self) -> None:
        client = MagicMock()
        handle = client.sandboxes.create.return_value
        run = handle.__enter__.return_value.commands.run
        run.side_effect = TimeoutError
        sql = "untrusted model output"
        with self.assertRaises(TimeoutError):
            Environment(client, "template").execute(self.tasks[0], sql)
        handle.__exit__.assert_called_once()
        self.assertEqual(run.call_args.kwargs["stdin"], sql)
        self.assertNotIn(sql, run.call_args.args[0])

    def test_transport_failures_are_not_model_rewards(self) -> None:
        client = MagicMock()
        run = client.sandboxes.create.return_value.__enter__.return_value.commands.run
        for stdout, timed_out in [("", False), ("nan", False), ("112.612", True)]:
            run.return_value = CommandResult(
                pid=1, stdout=stdout, stderr="", exit_code=0, timed_out=timed_out
            )
            with self.assertRaisesRegex(RuntimeError, "SQLite response"):
                Environment(client, "template").execute(self.tasks[0], self.tasks[0].demonstration)

    @patch.dict(os.environ, KONTINUE_TENANT_TOKEN="test")
    @patch("environment.Client")
    def test_template_cleanup_on_failed_build(self, factory: MagicMock) -> None:
        client = factory.return_value
        client.templates.create.return_value = {"templateId": "template", "phase": "Failed"}
        with self.assertRaisesRegex(RuntimeError, "did not become ready"), environment(self.stores):
            self.fail("Cannot start training before the template is ready")
        client.delete_template.assert_called_once_with("template")
