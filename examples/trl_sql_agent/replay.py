"""Run fixed SQL candidates or resume a saved tool batch without loading a model."""

import argparse
import hashlib
import json
import os
import re
import secrets
from collections import Counter
from pathlib import Path

from batch import NETWORK, TRANSPORT, Candidate, InvalidOutput, run_batch
from environment import DATA, HERE, Task, create_template, workload
from journal import Attempt, atomic_write, exclusive
from kontinue import APIError, Client


def observation(stdout: str) -> str:
    value = stdout.strip()
    if not re.fullmatch(r"invalid|empty|[0-9]+\.[0-9]{3}", value):
        raise InvalidOutput("Missing or malformed SQLite response")
    return value


def query(task: Task, sql: str) -> dict[str, str]:
    return {"question": task.question, "sql": sql}


def preflight(client: Client) -> None:
    """Check service dependencies and tenant access without creating resources."""
    for service, url in (("API", client.base_url), ("gateway", client.gateway_url)):
        try:
            body = client._request_raw(url + "/readyz", "GET", None, {}, raw=True)
        except TRANSPORT:
            raise RuntimeError(f"Cannot confirm {service} readiness") from None
        if body != b"ok":
            raise RuntimeError(f"Unexpected {service} readiness response")
    client.list_sandboxes(limit=1)


def candidates(inputs: list[dict[str, str]], tasks: list[Task]) -> list[Candidate]:
    by_question = {task.question: task for task in tasks}
    items = []
    for row in inputs:
        if not isinstance(row, dict) or row.keys() != {"question", "sql"}:
            raise ValueError("Expected question and sql fields")
        question, sql = row["question"], row["sql"]
        if not isinstance(question, str) or question not in by_question:
            raise ValueError("Unknown benchmark question")
        if not isinstance(sql, str) or len(sql.encode()) > 4096:
            raise ValueError("Expected a SQL string of at most 4096 bytes")
        # This read-only tool accepts model output exclusively on stdin.
        split = by_question[question].split
        items.append(
            Candidate(
                question,
                f"curl -fsS --max-time 4 --data-binary @- http://127.0.0.1:8000/{split}",
                sql,
                retry_safe=True,
                timeout=6,
            )
        )
    if not items:
        raise ValueError("Empty SQL batch")
    return items


def run_queries(
    client: Client,
    output: Path,
    inputs: list[dict[str, str]] | None = None,
    *,
    snapshot_id: str | None = None,
    workers: int = 4,
    max_attempts: int = 2,
) -> list[Attempt]:
    if workers < 1 or max_attempts < 1:
        raise ValueError("Expected positive workers and max_attempts")
    tasks, stores = workload()
    revision = hashlib.sha256(DATA.read_bytes() + (HERE / "sql_tool.py").read_bytes()).hexdigest()
    with exclusive(output, ".plan.lock"):
        path = output / "inputs.json"
        if path.exists():
            plan = json.loads(path.read_text())
            if (
                plan["revision"] != revision
                or (inputs is not None and plan["inputs"] != inputs)
                or (snapshot_id is not None and snapshot_id != plan["snapshot_id"])
            ):
                raise ValueError("SQL inputs, tool, dataset or snapshot changed")
            inputs = plan["inputs"]
        else:
            if inputs is None or (output / "batch.sqlite3").exists():
                raise ValueError("Missing original batch inputs")
            plan = dict(
                inputs=inputs,
                revision=revision,
                snapshot_id=snapshot_id,
                template_id=None if snapshot_id else "tpl-batch-" + secrets.token_hex(12),
            )
        items = candidates(inputs, tasks)
        if not path.exists():
            atomic_write(path, json.dumps(plan) + "\n")
        template_id = plan["template_id"]
        if template_id:
            # The intent predates the remote build. Reconcile a lost response
            # with the original ID, and only delete our own verified builder.
            try:
                template = client.get_template(template_id)
            except APIError as error:
                if error.status != 404:
                    raise
                template = (
                    None if plan["snapshot_id"] else create_template(client, stores, template_id)
                )
            if template:
                if (
                    template["name"] != "trl-sql-agent"
                    or template["templateId"] != template_id
                    or template["version"] != 1
                ):
                    raise RuntimeError("Unexpected template owner")
                if template["phase"] == "Failed" and not plan["snapshot_id"]:
                    client.delete_template(template_id)
                    raise RuntimeError("Template build failed. Fix the deployment and use --resume")
                if template["phase"] != "Ready":
                    raise RuntimeError("Template not ready. Inspect its build before resuming")
                golden = template["goldenSnapshotId"]
                if plan["snapshot_id"] not in (None, golden):
                    raise RuntimeError("Template snapshot changed")
                plan["snapshot_id"] = golden
                atomic_write(path, json.dumps(plan) + "\n")
                client.delete_template(template_id)
            plan["template_id"] = None
            atomic_write(path, json.dumps(plan) + "\n")
        return run_batch(
            client,
            plan["snapshot_id"],
            items,
            output,
            workers=workers,
            max_attempts=max_attempts,
            validate=observation,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--output", type=Path)
    mode.add_argument("--check", action="store_true", help="Check services and tenant access only")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--input", type=Path, help="JSONL rows with question and sql")
    source.add_argument(
        "--resume", action="store_true", help="Read saved inputs and retry unfinished work"
    )
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument(
        "--max-attempts", type=int, default=2, help="Total attempts per position across restarts"
    )
    args = parser.parse_args()
    if not os.getenv("KONTINUE_TENANT_TOKEN"):
        parser.error("Set KONTINUE_TENANT_TOKEN")
    try:
        if args.check:
            if args.resume or args.input:
                parser.error("--check cannot run or resume a batch")
            preflight(Client(timeout=5, retries=0))
            print("API and gateway ready. Tenant read access confirmed.")
            return
        inputs = None
        if args.input:
            inputs = [json.loads(line) for line in args.input.read_text().splitlines()]
        elif not args.resume:
            tasks, _ = workload()
            inputs = [query(task, task.demonstration) for task in tasks if task.split == "eval"]
        results = run_queries(
            Client(timeout=90),
            args.output,
            inputs,
            workers=args.workers,
            max_attempts=args.max_attempts,
        )
    except APIError as error:
        parser.error(f"Kontinue returned HTTP {error.status}")
    except json.JSONDecodeError:
        parser.error("Invalid JSON in the input, saved plan or service response")
    except NETWORK:
        parser.error(
            "Cannot read batch data or contact Kontinue. Check the directory and deployment"
        )
    except (ValueError, RuntimeError) as error:
        parser.error(str(error))
    pending = sum(r.cleanup_pending for r in results)
    print(
        json.dumps({"status": dict(Counter(r.status for r in results)), "cleanup_pending": pending})
    )
    if pending or any(r.status != "succeeded" for r in results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
