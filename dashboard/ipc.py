"""Layer 5: Lightweight Unix Domain Socket IPC between Trading Engine and Dashboard."""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import config

IPC_STREAM_LIMIT = 4 * 1024 * 1024  # 4 MiB per JSON frame


def default_ipc_socket_path() -> Path:
    """Return canonical Unix socket path for local Engine <-> Dashboard IPC."""
    settings = config.load_settings()
    data_root = Path(settings.data_dir) if settings.data_dir else (config.ROOT_DIR / "data")
    return data_root / "engine.sock"


IPCHandler = Callable[[dict[str, Any]], Awaitable[dict[str, Any]]]


class EngineIPCServer:
    """Async Unix Domain Socket server hosted inside the Trading Engine process."""

    def __init__(self, socket_path: Path, handler: IPCHandler) -> None:
        self.socket_path = Path(socket_path)
        self._handler = handler
        self._server: asyncio.AbstractServer | None = None

    async def start(self) -> None:
        self.socket_path.parent.mkdir(parents=True, exist_ok=True)
        if self.socket_path.is_symlink():
            raise RuntimeError(f"Refusing to bind IPC socket over symlink: {self.socket_path}")
        if self.socket_path.exists():
            self.socket_path.unlink()
        self._server = await asyncio.start_unix_server(
            self._handle_client,
            path=str(self.socket_path),
            limit=IPC_STREAM_LIMIT,
        )
        os.chmod(self.socket_path, 0o600)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        if self.socket_path.exists() and not self.socket_path.is_symlink():
            try:
                self.socket_path.unlink()
            except OSError:
                pass

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            raw = await asyncio.wait_for(reader.readline(), timeout=5.0)
            if not raw:
                return
            try:
                req = json.loads(raw.decode("utf-8"))
                if not isinstance(req, dict):
                    resp: dict[str, Any] = {"ok": False, "error": "Invalid IPC request"}
                else:
                    resp = await self._handler(req)
            except Exception as exc:
                resp = {"ok": False, "error": str(exc)}
            writer.write((json.dumps(resp, default=str) + "\n").encode("utf-8"))
            await writer.drain()
        except asyncio.CancelledError:
            raise
        except (TimeoutError, ConnectionError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass


class EngineIPCClient:
    """Async Unix Domain Socket client used by the decoupled Dashboard process."""

    def __init__(self, socket_path: Path, *, timeout_sec: float = 2.0) -> None:
        self.socket_path = Path(socket_path)
        self.timeout_sec = timeout_sec

    async def call(self, payload: dict[str, Any]) -> dict[str, Any]:
        reader, writer = await asyncio.wait_for(
            asyncio.open_unix_connection(str(self.socket_path), limit=IPC_STREAM_LIMIT),
            timeout=self.timeout_sec,
        )
        try:
            writer.write((json.dumps(payload, default=str) + "\n").encode("utf-8"))
            await writer.drain()
            raw = await asyncio.wait_for(reader.readline(), timeout=self.timeout_sec)
            if not raw:
                raise RuntimeError("Empty IPC response from trading engine")
            data = json.loads(raw.decode("utf-8"))
            if not isinstance(data, dict):
                raise RuntimeError("Malformed non-object IPC response from trading engine")
            return data
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def get_snapshot(self) -> dict[str, Any] | None:
        try:
            resp = await self.call({"op": "snapshot"})
            if resp.get("ok") and isinstance(resp.get("data"), dict):
                return resp["data"]
            return None
        except Exception:
            return None

    async def send_command(self, action: str, **params: Any) -> dict[str, Any]:
        try:
            resp = await self.call({"op": "cmd", "action": action, "params": params})
        except Exception as exc:
            raise RuntimeError(f"Trading engine unreachable: {exc}") from exc
        if not resp.get("ok"):
            raise RuntimeError(str(resp.get("error") or "Engine command failed"))
        data = resp.get("data")
        return data if isinstance(data, dict) else {"result": data}
