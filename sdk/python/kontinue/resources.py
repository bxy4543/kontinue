from __future__ import annotations

from typing import Any

from .client import Client
from .models import APIError
from .sandbox import Sandbox


class _SandboxResource:
    def __init__(self, client: Client):
        self._client = client

    def create(self, template_id: str | None = None, **options: Any) -> Sandbox:
        return Sandbox.create(template_id, client=self._client, **options)

    def connect(self, sandbox_id: str) -> Sandbox:
        return Sandbox.connect(sandbox_id, client=self._client)

    def list(self, **options: Any) -> list[Sandbox]:
        return Sandbox.list(client=self._client, **options)


class _VolumeResource:
    def __init__(self, client: Client):
        self._client = client

    def create(self, **options: Any) -> dict[str, Any]:
        return self._client.create_volume(**options)

    def list(self) -> list[dict[str, Any]]:
        return self._client.list_volumes()


class _TemplateResource:
    def __init__(self, client: Client):
        self._client = client

    def list(self) -> list[dict[str, Any]]:
        return self._client.list_templates()

    def get(self, template_id: str) -> dict[str, Any]:
        return self._client.get_template(template_id)

    def create(self, **options: Any) -> dict[str, Any]:
        return self._client.create_template(**options)

    def exists(self, template_id: str) -> bool:
        try:
            self.get(template_id)
            return True
        except APIError as error:
            if error.status == 404:
                return False
            raise
