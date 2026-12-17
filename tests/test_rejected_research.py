import json

import msgspec
import pytest

from core.clock import now_ms
from core.desk_research import allocation_factor, research_report
from core.models import ContractSpec, ExitPlan, Signal, Tick
from core.store import DeskStore
from daemon import CryptoDeskDaemon
from execution.rejected import RejectedBook
from execution.risk_gate import RiskGate


@pytest.mark.parametrize("side,px,exit_name", [("BUY", 104, "TARGET"), ("SELL", 104, "STOP_LOSS")])
def test_independent_rejections_restart_costs(tmp_path, side, px, exit_name):
    ts = now_ms()
    paper, shadow, rejected = [DeskStore(tmp_path / name) for name in ("paper", "shadow", "rejected")]
    spec = ContractSpec("k", "DELTA", "BTC", "BTCUSD", contract_value=0.01)
    sig = Signal("id", "btc_fut_test", "k", side, 10, 100, ts, underlying="BTC", exit_plan=ExitPlan(0.01, 0.03))
    risk = RiskGate()
    sim = RejectedBook(rejected, risk)
    assert sim.enter(sig, spec, "TEST:1", ts, None, None, "BULL")
    assert not sim.enter(sig, spec, "TEST:1", ts, None, None, "BULL")
    assert sim.enter(msgspec.structs.replace(sig, signal_id="two"), spec, "TEST:1", ts, None, None, "BULL")
    sim.book.apply_funding_settlement("k", 0.0001)
    sim = RejectedBook(rejected, risk)
    sim.mark("k", px, ts + 1000, None, None)
    assert not sim.keys
    fills = rejected.query("SELECT * FROM trades")
    assert len(fills) == 2
    for t in fills:
        assert t["exit_reason"] == exit_name
        assert t["charges"] > 0 and t["funding_paid"] != 0
        assert t["net_pnl"] == pytest.approx(t["gross_pnl"] - t["charges"] - t["funding_paid"], abs=0.001)
        assert json.loads(t["entry_context_json"])["strategy_id"] == sig.strategy_id
    for store in paper, shadow:
        assert not store.query("SELECT * FROM trades")
    r = research_report(paper, shadow, rejected, ts + 2000, [], 50000)
    assert r["started"] == 2 and r["simulated"][0]["exits"] == {exit_name: 2}
    assert not r["regimes"] and risk.rolling_capital == 50000


def test_partial_timeout_digest_and_options(tmp_path):
    desk = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    desk.bootstrap_universe(fetch_live_products=False)
    spec = desk.resolver.resolve_perpetual("BTC")
    ts = now_ms() - 180000
    sig = Signal(
        "s",
        "trial",
        spec.instrument_key,
        "BUY",
        10,
        100,
        ts,
        underlying="BTC",
        exit_plan=ExitPlan(0.01, 0.08, max_hold_min=2, partial_tp_r=1),
    )
    desk._record_gate_event(sig, allowed=False, reason="BLOCK", spread_bps=2, eval_ts=ts)
    desk.rejected.mark(spec.instrument_key, 102, ts + 30000, None, None)
    assert desk.rejected.book.all_positions()[0].qty == 5
    desk.rejected.mark(spec.instrument_key, 102, ts + 150000, None, None)
    opt = msgspec.structs.replace(sig, instrument_key="missing", instrument_type="OPTIONS", signal_id="option")
    desk._record_gate_event(opt, allowed=False, reason="OPT_FEE_DRAG_TOO_HIGH:5%", spread_bps=2, eval_ts=ts)
    desk._record_gate_event(opt, allowed=False, reason="SHADOW_TEST", spread_bps=2, eval_ts=ts, shadow=True)
    assert not desk._research_errors
    report = desk._research_snapshot()
    assert report["option_blocks"] == {"OPT_FEE_DRAG_TOO_HIGH": 1}
    row = report["simulated"][0]
    assert row["n"] == 1 and row["exits"] == {"TIME_STOP": 1}
    assert row["net"] == pytest.approx(desk.rejected.store.query("SELECT sum(net_pnl) n FROM trades")[0]["n"], abs=0.01)
    digest = desk.generate_daily_digest()
    assert "Rejected simulations" in digest["markdown"]
    assert digest["research"]["simulated"] == report["simulated"]


def test_exit_moves_and_factor(tmp_path):
    desk = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    ts = now_ms() - 901000
    desk.store.execute("INSERT INTO exit_marks VALUES (?,?,?,?,?,NULL,NULL)", ("t", "k", ts, "SELL", 100))
    desk._pending_marks["k"] = [ts]
    desk._mark_blocked_signals(Tick("k", ts + 900000, 99))
    assert desk._research_snapshot()["follow_through"] == dict(n=1, favorable=1, mean_bps=100)
    assert allocation_factor([-1] * 24) == 1
    assert allocation_factor([-1] * 25) == 0.8
    assert allocation_factor([-10] * 12 + [1] * 13) == 1


def test_manual_dashboard_digest_and_option_expiry(tmp_path):
    from datetime import UTC, datetime, timedelta

    from fastapi.testclient import TestClient

    from dashboard.app import CSRF_HEADER, create_app

    desk = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    ts = now_ms()
    spec = ContractSpec(
        "option",
        "DELTA",
        "BTC",
        "C-BTC",
        instrument_type="OPTIONS",
        expiry_iso=(datetime.now(UTC) + timedelta(minutes=10)).isoformat(),
        strike=100,
    )
    sig = Signal(
        "option-test",
        "btc_opt_test",
        "option",
        "BUY",
        1,
        5,
        ts,
        underlying="BTC",
        instrument_type="OPTIONS",
        exit_plan=ExitPlan(0.25, 0.5),
    )
    assert desk.rejected.enter(sig, spec, "FEE", ts, None, 100, "BULL")
    ep = desk.rejected.book.all_positions()[0].exit_plan
    assert ep is not None and ep.max_hold_min is not None and ep.max_hold_min <= 9
    desk.rejected.mark("option", 3, ts + 1, None, 100)
    report = desk._research_snapshot()
    assert report["simulated"][0]["net"] < 0
    app = create_app(desk.store, plugins_dir=tmp_path / "plugins", state_provider=lambda: {"research": report})
    with TestClient(app) as client:
        import re as _re

        m = _re.search(r'<meta name="desk-token" content="([^"]+)"', client.get("/").text)
        assert m is not None
        csrf = m.group(1)
        digest = client.post("/api/digest/generate", json={}, headers={CSRF_HEADER: csrf}).json()["digest"]
        assert digest["research"] == report
        assert client.get("/api/state").json()["paper_research"] == report
