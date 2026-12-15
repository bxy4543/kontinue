from __future__ import annotations

from dataclasses import dataclass
from typing import Any, NotRequired, TypedDict


class VolumeMount(TypedDict):
    volume_id: str
    mount_path: str
    read_only: NotRequired[bool]


class ForkChildOptions(TypedDict, total=False):
    sandbox_id: str | None
    env_vars: dict[str, str] | None
    idle_timeout_seconds: int | None
    cpu_millis: int | None
    memory_bytes: int | None
    metadata: dict[str, str] | None
    volumes: list[VolumeMount] | None
    egress_policy: dict[str, Any] | None


class SandboxOptions(ForkChildOptions, total=False):
    idempotency_key: str | None
    snapshot_id: str | None
    base_image: str | None
    tier: str | None
    allow_filesystem_only_fallback: bool | None


class ListOptions(TypedDict, total=False):
    state: str
    template_id: str
    cursor: str
    limit: int


class TemplateOptions(TypedDict, total=False):
    template_id: str
    name: str
    warmup_script: str
    tier: str
    pin_in_l1_tmpfs: bool


class APIError(RuntimeError):
    def __init__(self, status: int, code: str, message: str):
        super().__init__(f"kontinue API {status} {code}: {message}")
        self.status, self.code, self.message = status, code, message


class CommandExitError(RuntimeError):
    def __init__(self, result: CommandResult):
        super().__init__(f"command exited with code {result.exit_code}")
        self.result = result


@dataclass
class CommandResult:
    pid: int
    stdout: str
    stderr: str
    exit_code: int
    error: str | None = None
    timed_out: bool = False
    duration_ms: int = 0
    running: bool = False


@dataclass
class FileInfo:
    path: str
    is_dir: bool
    is_file: bool
    size: int
    modified_at_unix_ms: int | None = None


@dataclass
class FileEntry:
    name: str
    path: str
    is_dir: bool
    is_file: bool
    size: int


@dataclass
class ProcessInfo:
    pid: int
    command: list[str]
    started_at_unix_ms: int
    running: bool
    exit_code: int = 0
    timed_out: bool = False


def _command_result(value: dict[str, Any]) -> CommandResult:
    return CommandResult(
        pid=int(value.get("pid", 0)),
        stdout=value.get("stdout", ""),
        stderr=value.get("stderr", ""),
        exit_code=int(value.get("exitCode", 0)),
        error=value.get("error"),
        timed_out=bool(value.get("timedOut", False)),
        duration_ms=int(value.get("durationMs", 0)),
        running=bool(value.get("running", False)),
    )


def _process_info(value: dict[str, Any]) -> ProcessInfo:
    return ProcessInfo(
        pid=int(value.get("pid", 0)),
        command=list(value.get("command", [])),
        started_at_unix_ms=int(value.get("startedAtUnixMs", 0)),
        running=bool(value.get("running", False)),
        exit_code=int(value.get("exitCode", 0)),
        timed_out=bool(value.get("timedOut", False)),
    )


def _file_info(value: dict[str, Any]) -> FileInfo:
    return FileInfo(
        path=value.get("path", ""),
        is_dir=bool(value.get("isDir", False)),
        is_file=bool(value.get("isFile", False)),
        size=int(value.get("size", 0)),
        modified_at_unix_ms=value.get("modifiedAtUnixMs"),
    )


def _file_entry(value: dict[str, Any]) -> FileEntry:
    return FileEntry(
        name=value.get("name", ""),
        path=value.get("path", ""),
        is_dir=bool(value.get("isDir", False)),
        is_file=bool(value.get("isFile", False)),
        size=int(value.get("size", 0)),
    )
