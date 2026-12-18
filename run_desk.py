"""Layer 6: Combined 24/7 Desk runner (Engine + Port 8503 Dashboard via Granian ASGI)."""

from __future__ import annotations

import asyncio
import logging
import os
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import IO, Any

from fastapi import FastAPI
from granian import Granian
from granian.constants import Interfaces

from config import DEFAULT_DASHBOARD_HOST, DEFAULT_DASHBOARD_PORT, ROOT_DIR, load_settings
from core.utils import acquire_exclusive_lock
from daemon import CryptoDeskDaemon
from dashboard.app import create_app

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)

LAUNCHAGENT_LABEL = "com.raj.crypto-v2.desk"


def _is_launchagent() -> bool:
    """Return True when the desk supervisor is managed by macOS launchd KeepAlive."""
    return (
        os.getenv("XPC_SERVICE_NAME") == LAUNCHAGENT_LABEL
        or os.getenv("CRYPTO_DESK_LAUNCHAGENT") == "1"
    )


def _restart_flag_path(data_dir: Path) -> Path:
    return Path(data_dir) / ".restart_requested"


def _acquire_desk_lock(data_dir: Path) -> IO[str]:
    """Acquire an exclusive non-blocking supervisor lock so only one supervisor spawns a worker."""
    return acquire_exclusive_lock(Path(data_dir) / ".run_desk.lock", record_pid=True)


def _is_desk_worker_pid(pid: int) -> bool:
    """Verify PID still belongs to a desk/granian Python process before signaling (prevents PID-reuse kill)."""
    ps_bin = shutil.which("ps") or "/bin/ps"
    try:
        res = subprocess.run(  # noqa: S603  # fixed ps binary and integer PID
            [ps_bin, "-p", str(int(pid)), "-o", "command="],
            capture_output=True,
            text=True,
            timeout=2.0,
            check=False,
        )
        cmd = (res.stdout or "").strip().lower()
        return bool(cmd) and (
            any(tok in cmd for tok in ("run_desk", "granian", "cryptodeskdaemon"))
            or ("python" in cmd and ("/crypto/.venv/" in cmd or "multiprocessing.spawn" in cmd))
        )
    except Exception:
        return False


def _terminate_stale_engine(data_dir: Path, wait_sec: float = 3.0) -> None:
    """Terminate an orphaned worker still holding `data/.engine.lock` before spawning a new worker."""
    engine_lock = Path(data_dir) / ".engine.lock"
    if not engine_lock.is_file():
        return
    try:
        probe = acquire_exclusive_lock(engine_lock, record_pid=False)
        probe.close()
        return
    except RuntimeError:
        pass
    try:
        raw_pid = engine_lock.read_text(encoding="utf-8").strip()
        stale_pid = int(raw_pid) if raw_pid else 0
    except (OSError, ValueError):
        stale_pid = 0
    if stale_pid <= 1 or stale_pid == os.getpid():
        return
    if not _is_desk_worker_pid(stale_pid):
        logging.warning("Skipping stale lock PID %d (process cmdline is not a desk worker)", stale_pid)
        return
    logging.warning("Terminating stale engine worker PID %d still holding %s", stale_pid, engine_lock)
    for sig in (signal.SIGTERM, signal.SIGKILL):
        try:
            os.kill(stale_pid, sig)
        except OSError:
            return
        deadline = time.monotonic() + wait_sec
        while time.monotonic() < deadline:
            try:
                os.kill(stale_pid, 0)
            except OSError:
                return
            time.sleep(0.1)


def _handle_restart_command(data_dir: Path) -> dict[str, Any]:
    parent = os.getppid()
    if parent <= 1:
        return {"status": "error", "detail": "Desk supervisor process unavailable"}
    if os.getenv("CRYPTO_GRANIAN_SUPERVISOR") != str(parent):
        return {"status": "error", "detail": "Restart requires launching via run_desk.py supervisor"}
    restart_flag = _restart_flag_path(data_dir)
    restart_flag.parent.mkdir(parents=True, exist_ok=True)
    restart_flag.write_text(f"{os.getpid()}\n", encoding="utf-8")
    logging.info(
        "Dashboard requested graceful desk restart via supervisor %d (launchagent=%s)",
        parent,
        _is_launchagent(),
    )
    # Let the POST finish and existing one-second SSE generators drain
    # before Granian stops servicing the event loop.
    os.kill(parent, 0)
    asyncio.get_running_loop().call_later(2.0, os.kill, parent, signal.SIGTERM)
    return {"status": "restarting"}


def _on_engine_exit(task: asyncio.Task[Any]) -> None:
    if task.cancelled():
        return
    exc = task.exception()
    if exc is not None:
        logging.critical("Fatal CryptoDeskDaemon engine crash; triggering supervisor shutdown", exc_info=exc)
    else:
        logging.critical("CryptoDeskDaemon.run_forever() exited unexpectedly; triggering supervisor shutdown")
    target_pid = os.getpid()
    parent = os.getppid()
    if parent > 1 and os.getenv("CRYPTO_GRANIAN_SUPERVISOR") == str(parent):
        target_pid = parent
    try:
        os.kill(target_pid, signal.SIGTERM)
    except OSError:
        pass


def build_desk_asgi_app() -> FastAPI:
    """Granian ASGI factory hosting both the 24/7 Delta engine and Port 8503 cockpit."""
    settings = load_settings()
    daemon = CryptoDeskDaemon(settings=settings)
    daemon.acquire_engine_lock()
    data_dir = Path(settings.data_dir or ROOT_DIR / "data")

    def handle_command(cmd: str, payload: dict[str, Any]) -> dict[str, Any]:
        if cmd == "restart_desk":
            return _handle_restart_command(data_dir)
        return daemon.handle_command(cmd, payload)

    @asynccontextmanager
    async def _lifespan(_app: FastAPI) -> AsyncGenerator[None, None]:
        engine_task = asyncio.create_task(daemon.run_forever())
        engine_task.add_done_callback(_on_engine_exit)
        try:
            yield
        finally:
            engine_task.cancel()
            try:
                await engine_task
            except asyncio.CancelledError:
                pass
            finally:
                daemon.release_engine_lock()

    return create_app(
        daemon.store,
        plugins_dir=daemon.plugins_dir,
        state_provider=daemon.state_snapshot,
        command_handler=handle_command,
        lifespan=_lifespan,
    )


def _trim_oversized_logs(max_bytes: int = 5 * 1024 * 1024, keep_bytes: int = 1 * 1024 * 1024) -> None:
    """Keep LaunchAgent stdout/stderr logs bounded so 24/7 operation never bloats disk."""
    logs_dir = ROOT_DIR / "logs"
    if not logs_dir.is_dir():
        return
    for log_file in logs_dir.glob("*.log"):
        try:
            size = log_file.stat().st_size
            if size > max_bytes:
                with log_file.open("rb") as fh:
                    fh.seek(max(0, size - keep_bytes))
                    tail = fh.read()
                nl = tail.find(b"\n")
                if nl >= 0:
                    tail = tail[nl + 1 :]
                log_file.write_bytes(tail)
        except OSError:
            pass


def run_desk_main() -> None:
    _trim_oversized_logs()
    settings = load_settings()
    host = settings.dashboard_host or DEFAULT_DASHBOARD_HOST
    port = int(settings.dashboard_port or DEFAULT_DASHBOARD_PORT)
    data_dir = Path(settings.data_dir or ROOT_DIR / "data")
    restart_flag = _restart_flag_path(data_dir)
    restart_flag.unlink(missing_ok=True)
    lock_handle = _acquire_desk_lock(data_dir)
    try:
        _terminate_stale_engine(data_dir)
        os.environ["CRYPTO_GRANIAN_SUPERVISOR"] = str(os.getpid())
        server = Granian(
            target="run_desk:build_desk_asgi_app",
            address=host,
            port=port,
            interface=Interfaces.ASGI,
            factory=True,
            workers=1,
            workers_kill_timeout=12,
        )
        server.serve()
    finally:
        lock_handle.close()

    if restart_flag.is_file():
        restart_flag.unlink(missing_ok=True)
        if _is_launchagent():
            logging.info("Restart requested under LaunchAgent; exiting so launchd respawns desk")
            return
        exec_args = [sys.executable, str(Path(__file__).resolve()), *sys.argv[1:]]
        logging.info("Restart requested in standalone mode; re-execing %s", exec_args)
        os.execv(sys.executable, exec_args)  # noqa: S606  # intentional standalone self-restart


if __name__ == "__main__":
    run_desk_main()
