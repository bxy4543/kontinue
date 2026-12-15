from __future__ import annotations

import math
import time
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from .models import (
    CommandExitError,
    CommandResult,
    ProcessInfo,
    _command_result,
    _process_info,
)

if TYPE_CHECKING:
    from .client import Client
    from .sandbox import Sandbox


class CommandHandle:
    def __init__(self, commands: Commands, pid: int):
        self._commands = commands
        self.pid = pid
        self._result: CommandResult | None = None

    @property
    def stdout(self) -> str:
        return self._result.stdout if self._result else ""

    @property
    def stderr(self) -> str:
        return self._result.stderr if self._result else ""

    @property
    def exit_code(self) -> int | None:
        return self._result.exit_code if self._result else None

    def wait(self, poll_interval: float = 0.1) -> CommandResult:
        if self._result is None:
            self._result = self._commands.wait(self.pid, poll_interval=poll_interval)
        if self._result.exit_code != 0:
            raise CommandExitError(self._result)
        return self._result

    def kill(self) -> None:
        self._commands.kill(self.pid)


class Commands:
    def __init__(self, client: Client, sandbox: Sandbox):
        self._client = client
        self._sandbox = sandbox

    def run(
        self,
        cmd: str,
        *,
        background: bool = False,
        env: dict[str, str] | None = None,
        cwd: str | None = None,
        timeout: float | None = None,
        stdin: str | None = None,
        on_stdout: Callable[[str], None] | None = None,
        on_stderr: Callable[[str], None] | None = None,
        raise_on_error: bool = True,
    ) -> CommandResult | CommandHandle:
        stream_output = not background and (on_stdout is not None or on_stderr is not None)
        request: dict[str, Any] = {
            "command": ["/bin/sh", "-c", cmd],
            "background": background or stream_output,
        }
        if cwd is not None:
            request["workingDir"] = cwd
        if env is not None:
            request["env"] = env
        if stdin is not None:
            request["stdin"] = stdin
        if timeout is not None:
            request["timeoutMs"] = max(1, math.ceil(timeout * 1000))
        result = self._client._sandbox_request(
            self._sandbox.sandbox_id,
            self._sandbox.access_token,
            "POST",
            "/v1/process/exec",
            request,
        )
        command_result = _command_result(result)
        if background:
            return CommandHandle(self, command_result.pid)
        if stream_output:
            stdout = ""
            stderr = ""
            exit_code = command_result.exit_code
            timed_out = command_result.timed_out
            for event in self._client._sandbox_stream(
                self._sandbox.sandbox_id,
                self._sandbox.access_token,
                f"/v1/process/logs/stream?pid={command_result.pid}",
            ):
                if event.get("type") == "stdout":
                    chunk = str(event.get("data", ""))
                    stdout += chunk
                    if on_stdout:
                        on_stdout(chunk)
                elif event.get("type") == "stderr":
                    chunk = str(event.get("data", ""))
                    stderr += chunk
                    if on_stderr:
                        on_stderr(chunk)
                elif event.get("type") == "exit":
                    exit_code = int(event.get("exitCode", 0))
                    timed_out = bool(event.get("timedOut", False))
            command_result = CommandResult(
                command_result.pid, stdout, stderr, exit_code, timed_out=timed_out
            )
            if raise_on_error and command_result.exit_code != 0:
                raise CommandExitError(command_result)
            return command_result
        if on_stdout:
            on_stdout(command_result.stdout)
        if on_stderr:
            on_stderr(command_result.stderr)
        if raise_on_error and command_result.exit_code != 0:
            raise CommandExitError(command_result)
        return command_result

    def list(self) -> list[ProcessInfo]:
        return [
            _process_info(item)
            for item in self._client._sandbox_request(
                self._sandbox.sandbox_id, self._sandbox.access_token, "GET", "/v1/process/list"
            )
        ]

    def connect(self, pid: int) -> CommandHandle:
        return CommandHandle(self, pid)

    def kill(self, pid: int) -> None:
        self._client._sandbox_request(
            self._sandbox.sandbox_id,
            self._sandbox.access_token,
            "POST",
            f"/v1/process/kill?pid={pid}",
        )

    def wait(self, pid: int, *, poll_interval: float = 0.1) -> CommandResult:
        while True:
            result = _command_result(
                self._client._sandbox_request(
                    self._sandbox.sandbox_id,
                    self._sandbox.access_token,
                    "GET",
                    f"/v1/process/logs?pid={pid}",
                )
            )
            if not result.running:
                return result
            time.sleep(poll_interval)
