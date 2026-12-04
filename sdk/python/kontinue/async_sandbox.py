from __future__ import annotations

import asyncio
from typing import Any, Unpack

from .client import Client
from .commands import CommandHandle
from .models import (
    CommandResult,
    FileEntry,
    FileInfo,
    ProcessInfo,
    SandboxOptions,
)
from .pty import PtyCreateOptions, PtySession
from .sandbox import Sandbox


class AsyncCommands:
    def __init__(self, sandbox: AsyncSandbox):
        self._sandbox = sandbox

    async def run(self, cmd: str, **options: Any) -> CommandResult | AsyncCommandHandle:
        result = await asyncio.to_thread(self._sandbox._sync.commands.run, cmd, **options)
        if isinstance(result, CommandHandle):
            return AsyncCommandHandle(result)
        return result

    async def list(self) -> list[ProcessInfo]:
        return await asyncio.to_thread(self._sandbox._sync.commands.list)

    async def connect(self, pid: int) -> AsyncCommandHandle:
        return AsyncCommandHandle(self._sandbox._sync.commands.connect(pid))

    async def kill(self, pid: int) -> None:
        await asyncio.to_thread(self._sandbox._sync.commands.kill, pid)


class AsyncCommandHandle:
    def __init__(self, handle: CommandHandle):
        self._handle = handle
        self.pid = handle.pid

    async def wait(self, poll_interval: float = 0.1) -> CommandResult:
        return await asyncio.to_thread(self._handle.wait, poll_interval)

    async def kill(self) -> None:
        await asyncio.to_thread(self._handle.kill)


class AsyncFilesystem:
    def __init__(self, sandbox: AsyncSandbox):
        self._sandbox = sandbox

    async def read(self, path: str, **options: Any) -> str | bytes:
        return await asyncio.to_thread(self._sandbox._sync.files.read, path, **options)

    async def write(self, path: str, data: str | bytes, **options: Any) -> None:
        await asyncio.to_thread(self._sandbox._sync.files.write, path, data, **options)

    async def list(self, path: str = ".") -> list[FileEntry]:
        return await asyncio.to_thread(self._sandbox._sync.files.list, path)

    async def get_info(self, path: str) -> FileInfo:
        return await asyncio.to_thread(self._sandbox._sync.files.get_info, path)

    async def exists(self, path: str) -> bool:
        return await asyncio.to_thread(self._sandbox._sync.files.exists, path)

    async def make_dir(self, path: str) -> None:
        await asyncio.to_thread(self._sandbox._sync.files.make_dir, path)

    async def remove(self, path: str) -> None:
        await asyncio.to_thread(self._sandbox._sync.files.remove, path)

    async def rename(self, old_path: str, new_path: str) -> None:
        await asyncio.to_thread(self._sandbox._sync.files.rename, old_path, new_path)

    async def watch(self, path: str):
        iterator = self._sandbox._sync.files.watch(path)
        while True:
            item = await asyncio.to_thread(lambda: next(iterator, None))
            if item is None:
                return
            yield item


class AsyncPty:
    def __init__(self, sandbox: AsyncSandbox):
        self._sandbox = sandbox

    async def create(
        self, options: PtyCreateOptions | None = None, **kwargs: Any
    ) -> AsyncPtySession:
        session = await asyncio.to_thread(self._sandbox._sync.pty.create, options, **kwargs)
        return AsyncPtySession(session)

    async def run(self, cmd: str, **options: Any) -> AsyncPtySession:
        session = await asyncio.to_thread(self._sandbox._sync.pty.run, cmd, **options)
        return AsyncPtySession(session)

    async def connect(self, pid: int, options: PtyCreateOptions | None = None) -> AsyncPtySession:
        session = await asyncio.to_thread(self._sandbox._sync.pty.connect, pid, options)
        return AsyncPtySession(session)

    async def send_input(self, pid: int, data: str | bytes) -> None:
        await asyncio.to_thread(self._sandbox._sync.pty.send_input, pid, data)

    async def resize(self, pid: int, cols: int, rows: int) -> None:
        await asyncio.to_thread(self._sandbox._sync.pty.resize, pid, cols, rows)

    async def kill(self, pid: int) -> None:
        await asyncio.to_thread(self._sandbox._sync.pty.kill, pid)


class AsyncPtySession:
    def __init__(self, session: PtySession):
        self._session = session
        self.pid = session.pid

    async def send_input(self, data: str | bytes) -> None:
        await asyncio.to_thread(self._session.send_input, data)

    async def resize(self, cols: int, rows: int) -> None:
        await asyncio.to_thread(self._session.resize, cols, rows)

    async def wait(self, timeout: float | None = None) -> int | None:
        return await asyncio.to_thread(self._session.wait, timeout)

    async def kill(self) -> None:
        await asyncio.to_thread(self._session.kill)

    async def close(self) -> None:
        await asyncio.to_thread(self._session.close)


class AsyncSandbox:
    def __init__(self, sync_sandbox: Sandbox):
        self._sync = sync_sandbox
        self.commands = AsyncCommands(self)
        self.files = AsyncFilesystem(self)
        self.pty = AsyncPty(self)

    @classmethod
    async def create(
        cls,
        template_id: str | None = None,
        *,
        client: Client | None = None,
        **options: Unpack[SandboxOptions],
    ) -> AsyncSandbox:
        return cls(await asyncio.to_thread(Sandbox.create, template_id, client=client, **options))

    @classmethod
    async def connect(cls, sandbox_id: str, *, client: Client | None = None) -> AsyncSandbox:
        return cls(await asyncio.to_thread(Sandbox.connect, sandbox_id, client=client))

    @property
    def sandbox_id(self) -> str:
        return self._sync.sandbox_id

    @property
    def sandbox_domain(self) -> str:
        return self._sync.sandbox_domain

    @property
    def access_token(self) -> str:
        return self._sync.access_token

    async def get_info(self) -> dict[str, Any]:
        return await asyncio.to_thread(self._sync.get_info)

    async def kill(self) -> None:
        await asyncio.to_thread(self._sync.kill)

    async def set_timeout(self, timeout: float) -> None:
        await asyncio.to_thread(self._sync.set_timeout, timeout)

    async def pause(self) -> None:
        await asyncio.to_thread(self._sync.pause)

    async def resume(self) -> AsyncSandbox:
        await asyncio.to_thread(self._sync.resume)
        return self

    async def __aenter__(self) -> AsyncSandbox:
        return self

    async def __aexit__(self, _exc_type: Any, _exc_value: Any, _traceback: Any) -> None:
        await self.kill()
