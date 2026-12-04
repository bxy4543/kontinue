from __future__ import annotations

import math
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

from .client import Client
from .commands import Commands
from .files import Filesystem
from .pty import Pty


class Sandbox:
    def __init__(self, client: Client, info: dict[str, Any]):
        self._client = client
        self._info = dict(info)
        self.commands = Commands(client, self)
        self.files = Filesystem(client, self)
        self.pty = Pty(client, self)

    def _replace_info(self, next_info: dict[str, Any]) -> None:
        self._info = {
            **self._info,
            **next_info,
            "accessToken": next_info.get("accessToken", self.access_token),
        }

    @classmethod
    def create(
        cls, template_id: str | None = None, *, client: Client | None = None, **options: Any
    ) -> Sandbox:
        active_client = client or Client()
        return cls(active_client, active_client.create_sandbox(template_id, **options))

    @classmethod
    def connect(cls, sandbox_id: str, *, client: Client | None = None) -> Sandbox:
        active_client = client or Client()
        return cls(active_client, active_client.connect(sandbox_id))

    @classmethod
    def list(cls, *, client: Client | None = None, **options: Any) -> list[Sandbox]:
        active_client = client or Client()
        page = active_client.list_sandboxes(
            state=options.get("state", ""),
            template_id=options.get("template_id", ""),
            cursor=options.get("cursor", ""),
            limit=options.get("limit", 100),
        )
        return [cls(active_client, info) for info in page.get("sandboxes", [])]

    @property
    def sandbox_id(self) -> str:
        return self._info["sandboxId"]

    @property
    def sandbox_domain(self) -> str:
        return self.get_host(49983)

    @property
    def access_token(self) -> str:
        return self._info.get("accessToken", "")

    @property
    def state(self) -> str:
        return self._info.get("state", "")

    @property
    def template_id(self) -> str | None:
        return self._info.get("templateId")

    @property
    def metadata(self) -> dict[str, str]:
        return self._info.get("metadata", {})

    def get_info(self) -> dict[str, Any]:
        self._replace_info(
            self._client._request("GET", f"/v1/sandboxes/{urllib.parse.quote(self.sandbox_id)}")
        )
        return dict(self._info)

    def kill(self) -> None:
        self._client.delete_sandbox(self.sandbox_id)

    def set_timeout(self, timeout: float) -> None:
        self._replace_info(
            self._client.set_sandbox_timeout(self.sandbox_id, max(1, math.ceil(timeout * 1000)))
        )

    def pause(self) -> None:
        self._client.suspend(self.sandbox_id)

    def resume(self) -> Sandbox:
        self._replace_info(self._client.resume(self.sandbox_id))
        return self

    def get_host(self, port: int = 49983) -> str:
        parsed = urllib.parse.urlsplit(self._client.gateway_url)
        if parsed.hostname not in {"127.0.0.1", "localhost"}:
            return urllib.parse.urlunsplit(
                (
                    parsed.scheme,
                    f"{port}-{self.sandbox_id}.{parsed.hostname}",
                    parsed.path,
                    parsed.query,
                    parsed.fragment,
                )
            ).rstrip("/")
        return f"{self._client.gateway_url}/{port}-{urllib.parse.quote(self.sandbox_id)}"

    def __enter__(self) -> Sandbox:
        return self

    def __exit__(self, _exc_type: Any, _exc_value: Any, _traceback: Any) -> None:
        self.kill()
