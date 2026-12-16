from __future__ import annotations

import json
import math
import os
import secrets
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Unpack

from .models import APIError, ForkChildOptions, VolumeMount


def _mount(*, volume_id: str, mount_path: str, read_only: bool = False) -> dict[str, object]:
    return {"volumeId": volume_id, "mountPath": mount_path, "readOnly": read_only}


def _guest_fields(
    *,
    sandbox_id: str | None = None,
    env_vars: dict[str, str] | None = None,
    idle_timeout_seconds: int | None = None,
    cpu_millis: int | None = None,
    memory_bytes: int | None = None,
    metadata: dict[str, str] | None = None,
    volumes: list[VolumeMount] | None = None,
    egress_policy: dict[str, Any] | None = None,
) -> dict[str, object]:
    fields = {
        "sandboxId": sandbox_id,
        "envVars": env_vars,
        "idleTimeoutSeconds": idle_timeout_seconds,
        "cpuMillis": cpu_millis,
        "memoryBytes": memory_bytes,
        "metadata": metadata,
        "volumes": [_mount(**mount) for mount in volumes] if volumes is not None else None,
        "egressPolicy": egress_policy,
    }
    return {key: value for key, value in fields.items() if value is not None}


class Client:
    """Kontinue control plane and sandbox resources."""

    def __init__(
        self,
        base_url: str | None = None,
        tenant_token: str = "",
        timeout: float = 30.0,
        retries: int = 3,
        gateway_url: str | None = None,
    ):
        self.base_url = (
            base_url or os.getenv("KONTINUE_API_URL") or "http://127.0.0.1:8081"
        ).rstrip("/")
        self.gateway_url = (
            gateway_url or os.getenv("KONTINUE_GATEWAY_URL") or "http://127.0.0.1:8080"
        ).rstrip("/")
        self.tenant_token = tenant_token or os.getenv("KONTINUE_TENANT_TOKEN", "")
        from .resources import _SandboxResource, _TemplateResource, _VolumeResource

        self.sandboxes = _SandboxResource(self)
        self.templates = _TemplateResource(self)
        self.volumes = _VolumeResource(self)
        self.timeout = timeout
        self.retries = retries

    def _request(
        self,
        method: str,
        path: str,
        payload: Any | None = None,
        *,
        idempotency_key: str | None = None,
    ) -> Any:
        body = None if payload is None else json.dumps(payload).encode()
        headers = {"Content-Type": "application/json"}
        if idempotency_key:
            headers["Idempotency-Key"] = idempotency_key
        if self.tenant_token:
            headers["Authorization"] = f"Bearer {self.tenant_token}"
        return self._request_raw(self.base_url + path, method, body, headers)

    def _sandbox_request(
        self, sandbox_id: str, access_token: str, method: str, path: str, payload: Any | None = None
    ) -> Any:
        body = None if payload is None else json.dumps(payload).encode()
        headers = {
            "Content-Type": "application/json",
            "X-Kontinue-Sandbox-ID": sandbox_id,
            "X-Kontinue-Token": access_token,
        }
        return self._request_raw(self.gateway_url + path, method, body, headers)

    def _sandbox_bytes(
        self, sandbox_id: str, access_token: str, method: str, path: str, body: bytes | None = None
    ) -> bytes:
        headers = {
            "X-Kontinue-Sandbox-ID": sandbox_id,
            "X-Kontinue-Token": access_token,
        }
        if body is not None:
            headers["Content-Type"] = "application/octet-stream"
        return self._request_raw(self.gateway_url + path, method, body, headers, raw=True)

    def _sandbox_stream(self, sandbox_id: str, access_token: str, path: str):
        request = urllib.request.Request(
            self.gateway_url + path,
            headers={"X-Kontinue-Sandbox-ID": sandbox_id, "X-Kontinue-Token": access_token},
            method="GET",
        )
        try:
            response = urllib.request.urlopen(request, timeout=self.timeout)
        except urllib.error.HTTPError as error:
            with error:
                data = error.read()
            try:
                problem = json.loads(data or b"{}")
            except json.JSONDecodeError:
                problem = {}
            raise APIError(
                error.code,
                problem.get("code", ""),
                problem.get("error", data.decode(errors="replace")),
            ) from error
        try:
            for line in response:
                if line.strip():
                    yield json.loads(line)
        finally:
            response.close()

    def _request_raw(
        self, url: str, method: str, body: bytes | None, headers: dict[str, str], raw: bool = False
    ) -> Any:
        retries = max(0, self.retries) if method == "GET" or "Idempotency-Key" in headers else 0
        for attempt in range(retries + 1):
            request = urllib.request.Request(url, body, headers, method=method)
            try:
                with urllib.request.urlopen(request, timeout=self.timeout) as response:
                    data = response.read()
                    return data if raw else json.loads(data) if data else None
            except urllib.error.HTTPError as error:
                with error:
                    data = error.read()
                if error.code >= 500 and attempt < retries:
                    time.sleep(0.1 * 2**attempt)
                    continue
                try:
                    problem = json.loads(data or b"{}")
                except json.JSONDecodeError:
                    problem = {}
                detail = problem.get("error", data.decode(errors="replace"))
                raise APIError(error.code, problem.get("code", ""), detail) from error

    def create_sandbox(
        self,
        template_id: str | None = None,
        *,
        idempotency_key: str | None = None,
        snapshot_id: str | None = None,
        base_image: str | None = None,
        tier: str | None = None,
        allow_filesystem_only_fallback: bool | None = None,
        **options: Unpack[ForkChildOptions],
    ) -> dict[str, Any]:
        fields = {
            "templateId": template_id,
            "snapshotId": snapshot_id,
            "baseImage": base_image,
            "tier": tier,
            "allowFilesystemOnlyFallback": allow_filesystem_only_fallback,
            **_guest_fields(**options),
        }
        return self._request(
            "POST",
            "/v1/sandboxes",
            {k: v for k, v in fields.items() if v is not None},
            idempotency_key=idempotency_key or secrets.token_hex(16),
        )

    def list_sandboxes(
        self, *, state: str = "", template_id: str = "", cursor: str = "", limit: int = 100
    ) -> dict[str, Any]:
        query = urllib.parse.urlencode(
            {
                k: v
                for k, v in {
                    "state": state,
                    "templateId": template_id,
                    "cursor": cursor,
                    "limit": limit,
                }.items()
                if v
            }
        )
        return self._request("GET", "/v1/sandboxes?" + query)

    def connect(self, sandbox_id: str) -> dict[str, Any]:
        return self._request("POST", f"/v1/sandboxes/{urllib.parse.quote(sandbox_id)}/connect")

    def suspend(self, sandbox_id: str) -> dict[str, Any]:
        return self._request("POST", f"/v1/sandboxes/{urllib.parse.quote(sandbox_id)}/suspend")

    def resume(self, sandbox_id: str) -> dict[str, Any]:
        return self._request("POST", f"/v1/sandboxes/{urllib.parse.quote(sandbox_id)}/resume")

    def snapshot(self, sandbox_id: str) -> dict[str, Any]:
        return self._request("POST", f"/v1/sandboxes/{urllib.parse.quote(sandbox_id)}/snapshots")

    def delete_sandbox(self, sandbox_id: str) -> None:
        self._request("DELETE", f"/v1/sandboxes/{urllib.parse.quote(sandbox_id)}")

    def set_sandbox_timeout(self, sandbox_id: str, timeout_ms: int) -> dict[str, Any]:
        seconds = max(1, math.ceil(timeout_ms / 1000))
        return self._request(
            "POST",
            f"/v1/sandboxes/{urllib.parse.quote(sandbox_id)}/timeout",
            {"idleTimeoutSeconds": seconds},
        )

    def fork(
        self,
        sandbox_id: str,
        *,
        count: int = 0,
        env_vars: dict[str, str] | None = None,
        children: list[ForkChildOptions] | None = None,
        idempotency_key: str | None = None,
    ) -> list[dict[str, Any]]:
        payload: dict[str, Any] = {}
        if count > 0:
            payload["count"] = count
        if env_vars:
            payload["envVars"] = env_vars
        if children:
            payload["children"] = [_guest_fields(**child) for child in children]
        return self._request(
            "POST",
            f"/v1/sandboxes/{urllib.parse.quote(sandbox_id)}/fork",
            payload,
            idempotency_key=idempotency_key or secrets.token_hex(16),
        )

    def signed_file_url(
        self, sandbox_id: str, path: str, operation: str, expires_in_seconds: int = 300
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            f"/v1/sandboxes/{urllib.parse.quote(sandbox_id)}/files/urls",
            {"path": path, "operation": operation, "expiresInSeconds": expires_in_seconds},
        )

    def create_volume(
        self, *, volume_id: str = "", name: str = "", metadata: dict[str, str] | None = None
    ) -> dict[str, Any]:
        return self._request(
            "POST", "/v1/volumes", {"volumeId": volume_id, "name": name, "metadata": metadata or {}}
        )

    def list_volumes(self) -> list[dict[str, Any]]:
        return self._request("GET", "/v1/volumes")

    def create_template(
        self,
        *,
        base_image: str,
        template_id: str = "",
        name: str = "",
        warmup_script: str = "",
        tier: str = "",
        pin_in_l1_tmpfs: bool = False,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/v1/templates",
            {
                "templateId": template_id,
                "baseImage": base_image,
                "name": name,
                "warmupScript": warmup_script,
                "tier": tier,
                "pinInL1Tmpfs": pin_in_l1_tmpfs,
            },
        )

    def list_templates(self) -> list[dict[str, Any]]:
        return self._request("GET", "/v1/templates")

    def get_template(self, template_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/templates/{urllib.parse.quote(template_id)}")

    def rebuild_template(
        self,
        template_id: str,
        *,
        base_image: str = "",
        name: str = "",
        warmup_script: str = "",
        tier: str = "",
        pin_in_l1_tmpfs: bool = False,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            f"/v1/templates/{urllib.parse.quote(template_id)}/builds",
            {
                "baseImage": base_image,
                "name": name,
                "warmupScript": warmup_script,
                "tier": tier,
                "pinInL1Tmpfs": pin_in_l1_tmpfs,
            },
        )

    def template_builds(self, template_id: str) -> list[dict[str, Any]]:
        return self._request("GET", f"/v1/templates/{urllib.parse.quote(template_id)}/builds")

    def template_logs(self, template_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/templates/{urllib.parse.quote(template_id)}/logs")

    def tag_template(self, template_id: str, tag: str, snapshot_id: str = "") -> dict[str, Any]:
        payload = {"tag": tag}
        if snapshot_id:
            payload["snapshotId"] = snapshot_id
        return self._request(
            "POST", f"/v1/templates/{urllib.parse.quote(template_id)}/tags", payload
        )

    def delete_template(self, template_id: str) -> None:
        self._request("DELETE", f"/v1/templates/{urllib.parse.quote(template_id)}")

    def create_webhook(
        self, url: str, events: list[str] | None = None, secret: str = ""
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"url": url}
        if events:
            payload["events"] = events
        if secret:
            payload["secret"] = secret
        return self._request("POST", "/v1/webhooks", payload)

    def list_webhooks(self) -> list[dict[str, Any]]:
        return self._request("GET", "/v1/webhooks")

    def get_webhook(self, webhook_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/webhooks/{urllib.parse.quote(webhook_id)}")

    def delete_webhook(self, webhook_id: str) -> None:
        self._request("DELETE", f"/v1/webhooks/{urllib.parse.quote(webhook_id)}")

    def dashboard(self) -> dict[str, Any]:
        return self._request("GET", "/v1/dashboard")
