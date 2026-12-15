from __future__ import annotations

import base64
import hashlib
import json
import secrets
import socket
import ssl
import struct
import threading
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .client import Client
    from .sandbox import Sandbox


class _WebSocket:
    def __init__(self, url: str, sandbox_id: str, access_token: str):
        parsed = urllib.parse.urlsplit(url)
        if parsed.scheme not in {"ws", "wss"}:
            raise ValueError("PTY URL must use ws:// or wss://")
        port = parsed.port or (443 if parsed.scheme == "wss" else 80)
        raw_socket = socket.create_connection((parsed.hostname, port), timeout=30.0)
        if parsed.scheme == "wss":
            context = ssl.create_default_context()
            raw_socket = context.wrap_socket(raw_socket, server_hostname=parsed.hostname)
        self._socket = raw_socket
        self._send_lock = threading.Lock()
        key = base64.b64encode(secrets.token_bytes(16)).decode()
        host = parsed.hostname if parsed.port is None else f"{parsed.hostname}:{parsed.port}"
        target = urllib.parse.urlunsplit(("", "", parsed.path or "/", parsed.query, ""))
        request = (
            f"GET {target} HTTP/1.1\r\n"
            f"Host: {host}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n"
            "Sec-WebSocket-Protocol: kontinue\r\n"
            f"X-Kontinue-Sandbox-ID: {sandbox_id}\r\n"
            f"X-Kontinue-Token: {access_token}\r\n\r\n"
        ).encode()
        raw_socket.sendall(request)
        response, remainder = self._read_http_headers(raw_socket)
        if not response.startswith(b"HTTP/1.1 101"):
            raise RuntimeError(
                f"PTY WebSocket handshake failed: {response.splitlines()[0].decode(errors='replace')}"
            )
        expected = base64.b64encode(
            hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()
        ).decode()
        if expected.encode() not in response:
            raise RuntimeError("PTY WebSocket handshake returned an invalid accept key")
        self._buffer = remainder

    @staticmethod
    def _read_http_headers(sock: socket.socket) -> tuple[bytes, bytes]:
        data = bytearray()
        while b"\r\n\r\n" not in data:
            chunk = sock.recv(4096)
            if not chunk:
                raise RuntimeError("PTY WebSocket closed during handshake")
            data.extend(chunk)
        marker = data.index(b"\r\n\r\n") + 4
        return bytes(data[:marker]), bytes(data[marker:])

    def _read_exact(self, size: int) -> bytes:
        while len(self._buffer) < size:
            chunk = self._socket.recv(max(4096, size - len(self._buffer)))
            if not chunk:
                raise EOFError
            self._buffer += chunk
        result, self._buffer = self._buffer[:size], self._buffer[size:]
        return result

    def recv(self) -> tuple[int, bytes]:
        header = self._read_exact(2)
        opcode = header[0] & 0x0F
        length = header[1] & 0x7F
        if length == 126:
            length = struct.unpack("!H", self._read_exact(2))[0]
        elif length == 127:
            length = struct.unpack("!Q", self._read_exact(8))[0]
        if length > 1 << 20:
            raise ValueError("PTY WebSocket frame is too large")
        masked = header[1] & 0x80
        mask = self._read_exact(4) if masked else b""
        payload = bytearray(self._read_exact(length))
        if masked:
            for index in range(length):
                payload[index] ^= mask[index % 4]
        return opcode, bytes(payload)

    def send(self, payload: bytes, opcode: int = 2) -> None:
        length = len(payload)
        mask = secrets.token_bytes(4)
        header = bytearray([0x80 | opcode])
        if length < 126:
            header.append(0x80 | length)
        elif length < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", length))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", length))
        body = bytes(byte ^ mask[index % 4] for index, byte in enumerate(payload))
        with self._send_lock:
            self._socket.sendall(bytes(header) + mask + body)

    def close(self) -> None:
        try:
            self.send(b"", opcode=8)
        except (OSError, EOFError):
            pass
        try:
            self._socket.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self._socket.close()


@dataclass
class PtyCreateOptions:
    cmd: str = "/bin/sh"
    args: list[str] | None = None
    env: dict[str, str] | None = None
    cwd: str | None = None
    cols: int = 80
    rows: int = 24
    timeout_ms: int | None = None
    on_data: Callable[[str | bytes], None] | None = None
    on_exit: Callable[[int | None], None] | None = None


class PtySession:
    def __init__(self, websocket: _WebSocket, options: PtyCreateOptions):
        self._websocket = websocket
        self._options = options
        self.pid: int | None = None
        self.exit_code: int | None = None
        self._ready = threading.Event()
        self._done = threading.Event()
        self._closed = False
        self._reader = threading.Thread(target=self._read_loop, daemon=True)
        self._reader.start()
        if not self._ready.wait(30):
            self.close()
            raise TimeoutError("PTY WebSocket did not become ready")

    def _read_loop(self) -> None:
        try:
            while True:
                opcode, payload = self._websocket.recv()
                if opcode == 8:
                    return
                if opcode == 9:
                    self._websocket.send(payload, opcode=10)
                    continue
                if opcode not in {1, 2}:
                    continue
                text = payload.decode(errors="replace")
                try:
                    message = json.loads(text)
                except json.JSONDecodeError:
                    message = None
                if isinstance(message, dict) and message.get("type") == "ready":
                    self.pid = int(message["pid"])
                    self._ready.set()
                    continue
                if isinstance(message, dict) and message.get("type") == "exit":
                    self.exit_code = int(message.get("exitCode", 0))
                    if self._options.on_exit:
                        self._options.on_exit(self.exit_code)
                    continue
                if self._options.on_data:
                    self._options.on_data(text if opcode == 1 else payload)
        except (EOFError, OSError, ValueError):
            pass
        finally:
            self._done.set()
            if self._options.on_exit and self.exit_code is None:
                self._options.on_exit(None)

    def send_input(self, data: str | bytes) -> None:
        self._websocket.send(data.encode() if isinstance(data, str) else data)

    def resize(self, cols: int, rows: int) -> None:
        self._websocket.send(json.dumps({"type": "resize", "cols": cols, "rows": rows}).encode())

    def wait(self, timeout: float | None = None) -> int | None:
        self._done.wait(timeout)
        return self.exit_code

    def kill(self) -> None:
        self._websocket.send(json.dumps({"type": "kill"}).encode())
        self.close()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._websocket.close()
        self._done.set()


class Pty:
    def __init__(self, client: Client, sandbox: Sandbox):
        self._client = client
        self._sandbox = sandbox
        self._sessions: dict[int, PtySession] = {}

    def create(self, options: PtyCreateOptions | None = None, **kwargs: Any) -> PtySession:
        active = options or PtyCreateOptions(**kwargs)
        return self._open(active)

    def _open(self, options: PtyCreateOptions, pid: int | None = None) -> PtySession:
        params = {
            "cmd": options.cmd,
            "args": json.dumps(options.args or []),
            "cols": options.cols,
            "rows": options.rows,
        }
        if pid is not None:
            params = {"pid": pid}
        elif options.cwd:
            params["cwd"] = options.cwd
        if pid is None and options.env:
            params["envs"] = json.dumps(options.env)
        if pid is None and options.timeout_ms is not None:
            params["timeoutMs"] = options.timeout_ms
        query = urllib.parse.urlencode(params)
        base = self._client.gateway_url
        parsed = urllib.parse.urlsplit(base)
        scheme = "wss" if parsed.scheme == "https" else "ws"
        url = urllib.parse.urlunsplit((scheme, parsed.netloc, "/v1/pty", query, ""))
        session = PtySession(
            _WebSocket(url, self._sandbox.sandbox_id, self._sandbox.access_token), options
        )
        if session.pid is not None:
            self._sessions[session.pid] = session
        return session

    def run(self, cmd: str, **options: Any) -> PtySession:
        return self.create(PtyCreateOptions(cmd="/bin/sh", args=["-c", cmd], **options))

    def connect(self, pid: int, options: PtyCreateOptions | None = None) -> PtySession:
        session = self._sessions.get(pid)
        if session is not None and not session._done.is_set():
            return session
        return self._open(options or PtyCreateOptions(), pid)

    def send_input(self, pid: int, data: str | bytes) -> None:
        self.connect(pid).send_input(data)

    def resize(self, pid: int, cols: int, rows: int) -> None:
        self.connect(pid).resize(cols, rows)

    def kill(self, pid: int) -> None:
        self.connect(pid).kill()
        self._sessions.pop(pid, None)
