from __future__ import annotations

import base64
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Iterator
from typing import TYPE_CHECKING

from .models import APIError, FileEntry, FileInfo, _file_entry, _file_info

if TYPE_CHECKING:
    from .client import Client
    from .sandbox import Sandbox


class Filesystem:
    def __init__(self, client: Client, sandbox: Sandbox):
        self._client = client
        self._sandbox = sandbox

    def read(self, path: str, *, format: str = "text") -> str | bytes:
        data = self._client._sandbox_bytes(
            self._sandbox.sandbox_id,
            self._sandbox.access_token,
            "GET",
            f"/v1/files?path={urllib.parse.quote(path)}",
        )
        return data if format == "bytes" else data.decode()

    def write(self, path: str, data: str | bytes, *, mode: int | None = None) -> None:
        content = data.encode() if isinstance(data, str) else data
        if mode is None:
            self._client._sandbox_bytes(
                self._sandbox.sandbox_id,
                self._sandbox.access_token,
                "PUT",
                f"/v1/files/stream?path={urllib.parse.quote(path)}",
                content,
            )
            return
        self._client._sandbox_request(
            self._sandbox.sandbox_id,
            self._sandbox.access_token,
            "PUT",
            "/v1/files",
            {"path": path, "content": base64.b64encode(content).decode("ascii"), "mode": mode},
        )

    def download_url(self, path: str, *, expires_in_seconds: int = 300) -> str:
        return self._client.signed_file_url(
            self._sandbox.sandbox_id, path, "download", expires_in_seconds
        )["url"]

    def upload_url(self, path: str, *, expires_in_seconds: int = 300) -> str:
        return self._client.signed_file_url(
            self._sandbox.sandbox_id, path, "upload", expires_in_seconds
        )["url"]

    def watch(self, path: str) -> Iterator[FileInfo]:
        for event in self._client._sandbox_stream(
            self._sandbox.sandbox_id,
            self._sandbox.access_token,
            f"/v1/files/watch?path={urllib.parse.quote(path)}",
        ):
            if event.get("type") == "change" and event.get("file"):
                yield _file_info(event["file"])

    def list(self, path: str = ".") -> list[FileEntry]:
        return [
            _file_entry(item)
            for item in self._client._sandbox_request(
                self._sandbox.sandbox_id,
                self._sandbox.access_token,
                "GET",
                f"/v1/files/list?path={urllib.parse.quote(path)}",
            )
        ]

    def get_info(self, path: str) -> FileInfo:
        return _file_info(
            self._client._sandbox_request(
                self._sandbox.sandbox_id,
                self._sandbox.access_token,
                "GET",
                f"/v1/files/info?path={urllib.parse.quote(path)}",
            )
        )

    def exists(self, path: str) -> bool:
        try:
            self.get_info(path)
            return True
        except APIError as error:
            if error.status == 404:
                return False
            raise

    def make_dir(self, path: str) -> None:
        self._client._sandbox_request(
            self._sandbox.sandbox_id,
            self._sandbox.access_token,
            "POST",
            f"/v1/files/mkdir?path={urllib.parse.quote(path)}",
        )

    def remove(self, path: str) -> None:
        self._client._sandbox_request(
            self._sandbox.sandbox_id,
            self._sandbox.access_token,
            "DELETE",
            f"/v1/files?path={urllib.parse.quote(path)}",
        )

    def rename(self, old_path: str, new_path: str) -> None:
        self._client._sandbox_request(
            self._sandbox.sandbox_id,
            self._sandbox.access_token,
            "POST",
            "/v1/files/rename",
            {"from": old_path, "to": new_path},
        )
