"""Regression tests for permanent dashboard restart across LaunchAgent and standalone modes."""

from __future__ import annotations

import asyncio
import os
import re
import signal
import sys
from pathlib import Path
from types import SimpleNamespace

from fastapi.testclient import TestClient

import run_desk


def _fake_settings(tmp_path: Path) -> SimpleNamespace:
    return SimpleNamespace(
        dashboard_host="127.0.0.1",
        dashboard_port=8503,
        data_dir=tmp_path / "data",
        cache_dir=tmp_path / "cache",
        plugins_dir=tmp_path / "plugins",
    )


def test_run_desk_main_standalone_self_reexecs_on_restart_flag(tmp_path: Path, monkeypatch) -> None:
    """Standalone mode (no LaunchAgent) must set supervisor env and os.execv when restart is requested."""
    settings = _fake_settings(tmp_path)
    monkeypatch.delenv("XPC_SERVICE_NAME", raising=False)
    monkeypatch.delenv("CRYPTO_DESK_LAUNCHAGENT", raising=False)
    monkeypatch.delenv("CRYPTO_GRANIAN_SUPERVISOR", raising=False)
    monkeypatch.setattr(run_desk, "load_settings", lambda: settings)
    monkeypatch.setattr(run_desk, "_terminate_stale_engine", lambda _d: None)

    seen_supervisor: list[str | None] = []
    exec_calls: list[tuple[str, list[str]]] = []

    class FakeGranian:
        def __init__(self, **_kwargs) -> None:
            pass

        def serve(self) -> None:
            seen_supervisor.append(os.getenv("CRYPTO_GRANIAN_SUPERVISOR"))
            flag = run_desk._restart_flag_path(settings.data_dir)
            flag.parent.mkdir(parents=True, exist_ok=True)
            flag.write_text("99999\n", encoding="utf-8")

    monkeypatch.setattr(run_desk, "Granian", FakeGranian)
    monkeypatch.setattr(os, "execv", lambda exe, argv: exec_calls.append((exe, list(argv))))

    run_desk.run_desk_main()

    assert seen_supervisor == [str(os.getpid())]
    assert not run_desk._restart_flag_path(settings.data_dir).exists()
    assert len(exec_calls) == 1
    assert exec_calls[0][0] == sys.executable
    assert exec_calls[0][1][1] == str(Path(run_desk.__file__).resolve())


def test_run_desk_main_launchagent_exits_cleanly_without_execv(tmp_path: Path, monkeypatch) -> None:
    """Under LaunchAgent, supervisor exits cleanly so launchd KeepAlive respawns it."""
    settings = _fake_settings(tmp_path)
    monkeypatch.delenv("XPC_SERVICE_NAME", raising=False)
    monkeypatch.setenv("CRYPTO_DESK_LAUNCHAGENT", "1")
    monkeypatch.setattr(run_desk, "load_settings", lambda: settings)
    monkeypatch.setattr(run_desk, "_terminate_stale_engine", lambda _d: None)

    exec_calls: list[tuple[str, list[str]]] = []

    class FakeGranian:
        def __init__(self, **_kwargs) -> None:
            pass

        def serve(self) -> None:
            flag = run_desk._restart_flag_path(settings.data_dir)
            flag.parent.mkdir(parents=True, exist_ok=True)
            flag.write_text("99999\n", encoding="utf-8")

    monkeypatch.setattr(run_desk, "Granian", FakeGranian)
    monkeypatch.setattr(os, "execv", lambda exe, argv: exec_calls.append((exe, list(argv))))

    run_desk.run_desk_main()

    assert not run_desk._restart_flag_path(settings.data_dir).exists()
    assert exec_calls == []


def test_run_desk_main_normal_shutdown_does_not_reexec(tmp_path: Path, monkeypatch) -> None:
    """Normal SIGTERM without restart flag must exit cleanly without os.execv."""
    settings = _fake_settings(tmp_path)
    monkeypatch.delenv("XPC_SERVICE_NAME", raising=False)
    monkeypatch.delenv("CRYPTO_DESK_LAUNCHAGENT", raising=False)
    monkeypatch.setattr(run_desk, "load_settings", lambda: settings)
    monkeypatch.setattr(run_desk, "_terminate_stale_engine", lambda _d: None)

    exec_calls: list[tuple[str, list[str]]] = []

    class FakeGranian:
        def __init__(self, **_kwargs) -> None:
            pass

        def serve(self) -> None:
            pass

    monkeypatch.setattr(run_desk, "Granian", FakeGranian)
    monkeypatch.setattr(os, "execv", lambda exe, argv: exec_calls.append((exe, list(argv))))

    run_desk.run_desk_main()

    assert exec_calls == []


def test_api_restart_works_without_launchagent_and_rejects_unsupervised(tmp_path: Path, monkeypatch) -> None:
    """POST /api/control/restart must succeed in standalone supervisor mode and reject unsupervised Granian."""
    from config import Settings
    from daemon import CryptoDeskDaemon

    settings = Settings(
        data_dir=str(tmp_path / "data"),
        cache_dir=str(tmp_path / "cache"),
    )
    monkeypatch.delenv("XPC_SERVICE_NAME", raising=False)
    monkeypatch.delenv("CRYPTO_DESK_LAUNCHAGENT", raising=False)
    monkeypatch.setattr(run_desk, "load_settings", lambda: settings)

    async def _noop_run_forever(self) -> None:
        await asyncio.sleep(3600)

    monkeypatch.setattr(CryptoDeskDaemon, "run_forever", _noop_run_forever)

    parent_pid = os.getppid()
    assert parent_pid > 1

    # 1) Standalone supervisor mode (CRYPTO_GRANIAN_SUPERVISOR == parent, no LaunchAgent)
    monkeypatch.setenv("CRYPTO_GRANIAN_SUPERVISOR", str(parent_pid))
    scheduled: list[tuple[float, int, int]] = []

    def _capture_kill(pid: int, sig: int) -> None:
        scheduled.append((0.0, pid, sig))

    monkeypatch.setattr(os, "kill", _capture_kill)
    real_call_later = asyncio.BaseEventLoop.call_later

    def _fake_call_later(self, delay, callback, *args, **kwargs):
        if callback is os.kill:
            scheduled.append((delay, args[0], args[1]))
            return None
        return real_call_later(self, delay, callback, *args, **kwargs)

    monkeypatch.setattr(asyncio.BaseEventLoop, "call_later", _fake_call_later)

    app = run_desk.build_desk_asgi_app()
    with TestClient(app) as client:
        m_csrf = re.search(r'<meta name="desk-token" content="([^"]+)"', client.get("/").text)
        assert m_csrf is not None
        csrf = m_csrf.group(1)
        resp = client.post("/api/control/restart", headers={"X-Crypto-CSRF": csrf})
        assert resp.status_code == 200
        assert resp.json() == {"status": "restarting"}

    assert settings.data_dir is not None
    assert run_desk._restart_flag_path(Path(settings.data_dir)).is_file()
    assert (2.0, parent_pid, signal.SIGTERM) in scheduled

    # 2) Direct Granian CLI without run_desk.py supervisor -> must return 503 instead of broken SIGHUP
    scheduled.clear()
    monkeypatch.delenv("CRYPTO_GRANIAN_SUPERVISOR", raising=False)
    app2 = run_desk.build_desk_asgi_app()
    with TestClient(app2) as client2:
        m_csrf2 = re.search(r'<meta name="desk-token" content="([^"]+)"', client2.get("/").text)
        assert m_csrf2 is not None
        csrf2 = m_csrf2.group(1)
        resp2 = client2.post("/api/control/restart", headers={"X-Crypto-CSRF": csrf2})
        assert resp2.status_code == 503
        assert "run_desk.py supervisor" in resp2.json()["detail"]

    assert scheduled == []
