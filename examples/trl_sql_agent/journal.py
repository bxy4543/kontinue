"""One durable local ledger per immutable, ordered batch."""

import fcntl
import json
import os
import secrets
import sqlite3
import tempfile
import threading
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass, field
from pathlib import Path


@dataclass
class Attempt:
    position: int
    task: str
    input_digest: str
    snapshot_id: str
    attempt: int
    sandbox_id: str = field(default_factory=lambda: "batch-" + secrets.token_hex(12))
    lifecycle_id: str | None = None
    execution_id: int | None = None
    pid: int | None = None
    status: str = "creating"
    error: str | None = None
    failed_step: str | None = None
    exit_code: int | None = None
    stdout: str | None = None
    artifacts: dict[str, dict[str, str]] = field(default_factory=dict)
    cleanup_pending: bool = True
    cleanup_error: str | None = None
    started_ns: int = 0
    elapsed_ms: int = 0


def atomic_write(path: Path, data: str) -> None:
    """Replace a derived export only after its contents are durable."""
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
            os.replace(temporary, path)
            parent = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(parent)
            finally:
                os.close(parent)
        finally:
            temporary.unlink(missing_ok=True)


@contextmanager
def exclusive(directory: Path, name: str = ".lock") -> Iterator[None]:
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (directory / name).open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("Another runner owns this directory") from None
        yield


class Journal:
    """A worker owns one position. Serialize only short SQLite transactions."""

    def __init__(self, db: sqlite3.Connection, directory: Path):
        self.db = db
        self.directory = directory
        self.lock = threading.Lock()

    @classmethod
    @contextmanager
    def open(cls, directory: Path, digest: str) -> Iterator["Journal"]:
        with exclusive(directory):
            path = directory / "batch.sqlite3"
            exported = any(
                (directory / name).exists() for name in ("results.jsonl", "attempts.jsonl")
            )
            if exported and (not path.exists() or not path.stat().st_size):
                raise ValueError("Missing execution ledger. Refusing to repeat exported work")
            path.touch(mode=0o600, exist_ok=True)
            with closing(sqlite3.connect(path, check_same_thread=False)) as db:
                db.execute("PRAGMA synchronous=FULL")
                with db:
                    db.execute("BEGIN IMMEDIATE")
                    db.execute("CREATE TABLE IF NOT EXISTS plan (digest TEXT NOT NULL)")
                    db.execute("""CREATE TABLE IF NOT EXISTS attempts (
                        position INTEGER NOT NULL, attempt INTEGER NOT NULL, record TEXT NOT NULL,
                        PRIMARY KEY(position,attempt))""")
                    plan = db.execute("SELECT digest FROM plan").fetchone()
                    if plan is None:
                        if exported or db.execute("SELECT 1 FROM attempts LIMIT 1").fetchone():
                            raise ValueError("Missing batch identity. Refusing to repeat work")
                        db.execute("INSERT INTO plan VALUES (?)", (digest,))
                    elif plan != (digest,):
                        raise ValueError("Batch inputs or snapshot changed. Use a new directory")
                journal = cls(db, directory)
                if not exported:
                    # Leave evidence of a started batch even if SIGKILL prevents
                    # the first export and the ledger is later lost.
                    atomic_write(directory / "attempts.jsonl", "")
                try:
                    yield journal
                finally:
                    journal.export()

    def save(self, row: Attempt) -> None:
        with self.lock, self.db:
            self.db.execute(
                """INSERT INTO attempts VALUES (?,?,?)
                   ON CONFLICT(position,attempt) DO UPDATE SET record=excluded.record""",
                (row.position, row.attempt, json.dumps(asdict(row))),
            )

    def history(self) -> list[Attempt]:
        with self.lock:
            return [
                Attempt(**json.loads(raw))
                for (raw,) in self.db.execute(
                    "SELECT record FROM attempts ORDER BY position,attempt"
                )
            ]

    def export(self) -> None:
        history = self.history()
        current = {row.position: row for row in history}
        for name, rows in (("attempts", history), ("results", current.values())):
            atomic_write(
                self.directory / f"{name}.jsonl",
                "".join(json.dumps(asdict(row)) + "\n" for row in rows),
            )
