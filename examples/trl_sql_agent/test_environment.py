"""Offline environment tests. No model download, training dependencies or cluster."""

import json
import os
import sqlite3
import unittest
from contextlib import closing
from unittest.mock import MagicMock, patch

from environment import environment, workload
from replay import candidates, observation, preflight
from replay import query as sql_input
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

    def test_only_stdin_receives_model_output(self):
        sql = "untrusted model output"
        (item,) = candidates([sql_input(self.tasks[0], sql)], self.tasks)
        self.assertEqual(item.stdin, sql)
        self.assertNotIn(sql, item.command)
        self.assertTrue(item.retry_safe)

    def test_preflight_is_read_only_and_checks_the_gateway(self) -> None:
        client = MagicMock(base_url="http://api", gateway_url="http://gateway")
        client._request_raw.side_effect = [b"ok", TimeoutError("private details")]
        with self.assertRaisesRegex(RuntimeError, "gateway readiness"):
            preflight(client)
        client.list_sandboxes.assert_not_called()
        client._request_raw.side_effect = [b"ok", b"ok"]
        preflight(client)
        client.list_sandboxes.assert_called_once_with(limit=1)
        for request in client._request_raw.call_args_list:
            self.assertEqual(request.args[1:], ("GET", None, {}))
        client.templates.create.assert_not_called()
        client.create_sandbox.assert_not_called()

    def test_transport_failures_are_not_model_rewards(self):
        for stdout in ("", "nan", "112.61"):
            with self.assertRaisesRegex(ValueError, "SQLite response"):
                observation(stdout)

    @patch.dict(os.environ, KONTINUE_TENANT_TOKEN="test")
    @patch("environment.Client")
    def test_template_cleanup_on_failed_build(self, factory: MagicMock) -> None:
        client = factory.return_value
        client.templates.create.return_value = {"templateId": "template", "phase": "Failed"}
        with self.assertRaisesRegex(RuntimeError, "did not become ready"), environment(self.stores):
            self.fail("Cannot start training before the template is ready")
        client.delete_template.assert_called_once_with("template")
