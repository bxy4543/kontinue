"""Bounded, restartable execution against one immutable Kontinue snapshot."""

import base64
import hashlib
import json
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from http.client import HTTPException
from pathlib import Path, PurePosixPath
from urllib.parse import quote

from journal import Attempt, Journal
from kontinue import APIError, Client, Sandbox

NETWORK = (OSError, HTTPException, json.JSONDecodeError)
TRANSPORT = (APIError, *NETWORK)
IN_PROGRESS = {"creating", "executing", "collecting"}
MAX_OUTPUT = 64 * 1024
MAX_FILES = 1024 * 1024


@dataclass(frozen=True)
class Candidate:
    task: str
    command: str
    stdin: str
    retry_safe: bool = False
    timeout: int = 30
    artifacts: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not self.task or not self.command or self.timeout <= 0:
            raise ValueError("Expected a task, command and positive timeout")
        if len(self.artifacts) > 16 or len(set(self.artifacts)) != len(self.artifacts):
            raise ValueError("Expected at most 16 distinct output files")
        for name in self.artifacts:
            path = PurePosixPath(name)
            if (
                not name.startswith("/tmp/")
                or ".." in path.parts
                or str(path) != name
                or "\0" in name
            ):
                raise ValueError("Expected a canonical file path under /tmp/")


class InvalidOutput(ValueError):
    """A completed process returned unusable evidence."""


class OwnershipError(RuntimeError):
    """An attempt must never collect from or delete a replacement execution."""


def digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def _owned(row: Attempt, info: dict) -> None:
    if (
        info.get("sandboxId") != row.sandbox_id
        or info.get("metadata", {}).get("attempt") != row.sandbox_id
        or not info.get("lifecycleId")
        or not info.get("executionId")
        or (
            row.lifecycle_id
            and (info["lifecycleId"], info["executionId"]) != (row.lifecycle_id, row.execution_id)
        )
    ):
        raise OwnershipError("Sandbox ownership changed")


def _collect(box: Sandbox, item: Candidate) -> dict[str, dict[str, str]]:
    remaining = MAX_FILES
    files = {}
    for path in item.artifacts:
        info = box.files.get_info(path)
        if not info.is_file or not 0 <= info.size <= remaining:
            raise InvalidOutput("Invalid output size or type")
        data = box.files.read(path, format="bytes")
        if not isinstance(data, bytes) or len(data) != info.size:
            raise InvalidOutput("Output changed while reading")
        remaining -= len(data)
        files[path] = {
            "sha256": hashlib.sha256(data).hexdigest(),
            "base64": base64.b64encode(data).decode("ascii"),
        }
    return files


def _cleanup(client: Client, journal: Journal, row: Attempt) -> None:
    # Durable result and cleanup are independent. A lost DELETE reply cannot
    # turn a successful execution into a reason to run the command again.
    try:
        box = Sandbox(client, {"sandboxId": row.sandbox_id})
        _owned(row, box.get_info())
        box.kill()
    except APIError as error:
        if error.status != 404:
            row.cleanup_error = f"http_{error.status}"
            journal.save(row)
            return
    except (OwnershipError, *NETWORK) as error:
        row.cleanup_error = (
            "ownership_changed" if isinstance(error, OwnershipError) else "transport"
        )
        journal.save(row)
        return
    row.cleanup_pending = False
    row.cleanup_error = None
    journal.save(row)


def _check_creation(client: Client, row: Attempt, *, exhausted: bool) -> None:
    # A cancelled request can leave a durable FAILED sandbox. Replaying its
    # create key cannot activate it. No guest command was submitted yet.
    try:
        info = Sandbox(client, {"sandboxId": row.sandbox_id}).get_info()
        _owned(row, info)
    except TRANSPORT:
        return
    except OwnershipError:
        row.status, row.error = "unknown", "ownership_changed"
        return
    if info["state"] == "FAILED" or (exhausted and info["state"] == "CREATING"):
        row.lifecycle_id, row.execution_id = info["lifecycleId"], info["executionId"]
        row.status, row.error = "failed", "activation_failed"


def _execute(
    client: Client,
    journal: Journal,
    row: Attempt,
    item: Candidate,
    validate: Callable[[str], str],
    *,
    exhausted: bool,
) -> None:
    # One fresh sandbox per attempt. A unique command marker also identifies
    # the process if the launch response disappeared before we saved its PID.
    command = f"# {row.sandbox_id}\n{item.command}"
    step = row.status
    row.error = row.failed_step = None
    try:
        if row.status == "creating":
            info = client.create_sandbox(
                snapshot_id=row.snapshot_id,
                sandbox_id=row.sandbox_id,
                idempotency_key=row.sandbox_id,
                metadata={"attempt": row.sandbox_id},
                idle_timeout_seconds=max(120, item.timeout + 60),
            )
            _owned(row, info)
            if info.get("activeSnapshotId") != row.snapshot_id:
                raise OwnershipError("Unexpected initial execution")
            row.lifecycle_id, row.execution_id = info["lifecycleId"], info["executionId"]
            if info["state"] == "FAILED":
                row.status, row.error = "failed", "activation_failed"
                return
            if info["state"] != "RUNNING":
                row.error = "activation_pending"
                return
            box = Sandbox(client, info)
            step = row.status = "executing"
            journal.save(row)
            handle = box.commands.run(
                command, background=True, stdin=item.stdin, timeout=item.timeout
            )
            row.pid = handle.pid
            journal.save(row)
        else:
            box = Sandbox(client, {"sandboxId": row.sandbox_id})
            current = box.get_info()
            _owned(row, current)
            if current["state"] != "RUNNING":
                row.status, row.error = "unknown", "execution_unavailable"
                return
            info = client.connect(row.sandbox_id)
            _owned(row, info)
            box = Sandbox(client, info)
            if row.pid is None:
                matches = [
                    p.pid for p in box.commands.list() if p.command == ["/bin/sh", "-c", command]
                ]
                if len(matches) != 1:
                    row.status, row.error = "unknown", "launch_unconfirmed"
                    return
                row.pid = matches[0]
                journal.save(row)
        if row.status == "executing":
            result = box.commands.wait(row.pid, poll_interval=0.03)
            if result.pid != row.pid:
                raise OwnershipError("Process identity changed")
            row.exit_code = result.exit_code
            if result.timed_out or result.exit_code != 0:
                row.status, row.error = "failed", "timeout" if result.timed_out else "command_exit"
                return
            if len(result.stdout.encode()) > MAX_OUTPUT:
                raise InvalidOutput("Output exceeds limit")
            stdout = validate(result.stdout)
            _owned(row, box.get_info())
            row.stdout = stdout
            if item.artifacts:
                # Stage the observation once. Interrupted downloads can resume
                # even if the guest has since discarded its process logs.
                step = row.status = "collecting"
                journal.save(row)
        if item.artifacts:
            files = _collect(box, item)
            _owned(row, box.get_info())
            row.artifacts = files
        row.status, row.error = "succeeded", None
    except OwnershipError:
        row.status, row.error = "unknown", "ownership_changed"
    except InvalidOutput:
        row.status, row.error = "failed", "invalid_output"
    except TRANSPORT as error:
        # Never persist exception text, response bodies, tokens or stderr.
        row.error = f"http_{error.status}" if isinstance(error, APIError) else "transport"
        if row.status == "creating":
            _check_creation(client, row, exhausted=exhausted)
        elif isinstance(error, APIError) and error.status == 404:
            if row.status == "collecting":
                row.status, row.error = "failed", "artifact_missing"
            else:
                row.status = "unknown"
    finally:
        if row.error:
            row.failed_step = step
        row.elapsed_ms = max(0, (time.time_ns() - row.started_ns) // 1_000_000)
        journal.save(row)


def run_batch(
    client: Client,
    snapshot_id: str,
    items: list[Candidate],
    directory: Path,
    *,
    workers: int = 4,
    max_attempts: int = 2,
    validate: Callable[[str], str] = str,
) -> list[Attempt]:
    """Resume a fixed ordered batch. Only explicitly safe commands can be retried."""
    if not snapshot_id or not items or workers < 1 or max_attempts < 1:
        raise ValueError("Expected a snapshot, candidates and positive limits")
    # Check tenant access even for an entirely cached batch. Never persist a
    # bearer token or bind recovery to one particular credential rotation.
    snapshot = client._request("GET", "/v1/snapshots/" + quote(snapshot_id, safe=""))
    if snapshot.get("snapshotId") != snapshot_id or snapshot.get("superseded"):
        raise ValueError("Snapshot unavailable")
    hashes = [digest(asdict(item)) for item in items]
    with Journal.open(directory, digest([snapshot_id, hashes])) as journal:
        latest = {r.position: r for r in journal.history()}

        def worker(index: int) -> Attempt:
            item = items[index]
            row = latest.get(index)
            while True:
                if row is None:
                    row = Attempt(
                        index, item.task, hashes[index], snapshot_id, 1, started_ns=time.time_ns()
                    )
                    journal.save(row)
                if row.status in IN_PROGRESS:
                    # Retry ambiguous transport failures against the same
                    # create key or PID before considering a new execution.
                    for retry in range(3):
                        if retry:
                            time.sleep(0.1 * 2 ** (retry - 1))
                        _execute(client, journal, row, item, validate, exhausted=retry == 2)
                        if row.status not in IN_PROGRESS:
                            break
                    else:
                        return row
                if row.cleanup_pending and row.error != "ownership_changed":
                    _cleanup(client, journal, row)
                if (
                    row.cleanup_pending
                    or row.status == "succeeded"
                    or (not item.retry_safe and row.error != "activation_failed")
                    or row.attempt >= max_attempts
                ):
                    return row
                time.sleep(min(1.0, 0.1 * row.attempt))
                row = Attempt(
                    index,
                    item.task,
                    hashes[index],
                    snapshot_id,
                    row.attempt + 1,
                    started_ns=time.time_ns(),
                )
                journal.save(row)

        pool = ThreadPoolExecutor(max_workers=workers)
        try:
            return list(pool.map(worker, range(len(items))))
        finally:
            # Ctrl-C stops the queued tail. Already running workers finish
            # their transactions before the process releases the file lock.
            pool.shutdown(wait=True, cancel_futures=True)
