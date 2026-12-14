"""Layer 6: Combined 24/7 Desk runner (Engine + Port 8503 Dashboard via Granian ASGI)."""

from __future__ import annotations

import asyncio
import fcntl
import logging
import os
import signal
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import IO, Any

from fastapi import FastAPI
from granian import Granian
from granian.constants import Interfaces

from config import DEFAULT_DASHBOARD_HOST, DEFAULT_DASHBOARD_PORT, ROOT_DIR, load_settings
from daemon import CryptoDeskDaemon
from dashboard.app import create_app

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)


def _acquire_desk_lock(data_dir: Path) -> IO[str]:
    """Acquire an exclusive non-blocking lock so only one desk worker accesses SQLite at a time."""
    data_dir.mkdir(parents=True, exist_ok=True)
    lock_path = data_dir / ".run_desk.lock"
    handle = lock_path.open("a+", encoding="utf-8")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        handle.close()
        raise RuntimeError(f"Another CryptoDesk instance already holds {lock_path}") from exc
    return handle


def build_desk_asgi_app() -> FastAPI:
    """Granian ASGI factory hosting both the 24/7 Delta engine and Port 8503 cockpit."""
    settings = load_settings()
    supervisor_holds_lock = (
        os.getppid() > 1
        and os.getenv("CRYPTO_DESK_LOCK_HELD_BY_SUPERVISOR") == str(os.getppid())
    )
    lock_handle: IO[str] | None = (
        None if supervisor_holds_lock else _acquire_desk_lock(Path(settings.data_dir or ROOT_DIR / "data"))
    )
    try:
        daemon = CryptoDeskDaemon(settings=settings)
    except Exception:
        if lock_handle is not None:
            lock_handle.close()
        raise

    def handle_command(cmd: str, payload: dict[str, Any]) -> dict[str, Any]:
        if cmd != "restart_desk":
            return daemon.handle_command(cmd, payload)
        parent = os.getppid()
        if parent <= 1 or os.getenv("CRYPTO_GRANIAN_SUPERVISOR") != str(parent):
            return {"status": "error", "detail": "Restart requires the desk LaunchAgent"}
        logging.info("Dashboard requested graceful desk restart via supervisor %d", parent)
        # Let the POST finish and existing one-second SSE generators drain
        # before Granian stops servicing the event loop.
        os.kill(parent, 0)
        asyncio.get_running_loop().call_later(2.0, os.kill, parent, signal.SIGTERM)
        return {"status": "restarting"}

    @asynccontextmanager
    async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
        engine_task = asyncio.create_task(daemon.run_forever())
        try:
            yield
        finally:
            engine_task.cancel()
            try:
                await engine_task
            except asyncio.CancelledError:
                pass
            finally:
                if lock_handle is not None:
                    lock_handle.close()

    return create_app(
        daemon.store,
        plugins_dir=daemon.plugins_dir,
        state_provider=daemon.state_snapshot,
        command_handler=handle_command,
        lifespan=_lifespan,
    )


def run_desk_main() -> None:
    settings = load_settings()
    host = settings.dashboard_host or DEFAULT_DASHBOARD_HOST
    port = int(settings.dashboard_port or DEFAULT_DASHBOARD_PORT)
    lock_handle = _acquire_desk_lock(Path(settings.data_dir or ROOT_DIR / "data"))
    try:
        os.environ["CRYPTO_DESK_LOCK_HELD_BY_SUPERVISOR"] = str(os.getpid())
        if os.getenv("XPC_SERVICE_NAME") == "com.raj.crypto-v2.desk":
            os.environ["CRYPTO_GRANIAN_SUPERVISOR"] = str(os.getpid())
        server = Granian(
            target="run_desk:build_desk_asgi_app",
            address=host,
            port=port,
            interface=Interfaces.ASGI,
            factory=True,
            workers_kill_timeout=12,
        )
        server.serve()
    finally:
        lock_handle.close()


if __name__ == "__main__":
    run_desk_main()
