"""Deterministic regression tests for Wave 1 (FIX-01 through FIX-16)."""

from __future__ import annotations

import asyncio
import collections
import json
import re
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient

from config import Settings
from core.event_bus import EventBus
from core.models import Candle, ContractSpec, ExitPlan, Order, Position, Signal, Tick
from core.store import DeskStore
from daemon import CryptoDeskDaemon
from dashboard.app import create_app
from execution.position_book import PositionBook, parse_option_contract_parts
from execution.risk_gate import RiskGate
from feature_bridge import FeatureBridge
from feed.delta_ws import DeltaFeed
from feed.market_recorder import MarketDataRecorder
from ml_meta_filter import MLMetaFilter, StateIntegrityError
from strategy.base import StrategyRegistry
from strategy.loader import DynamicPluginManager
from strategy.plugins._engines import OptionsIronCondorStrategy


def _csrf_from_index(client: TestClient) -> str:
    m = re.search(r'<meta name="desk-token" content="([^"]+)"', client.get("/").text)
    assert m is not None
    return m.group(1)


def test_fix01_ml_meta_filter_rejects_missing_hmac_key(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CRYPTO_DESK_ML_HMAC_KEY", raising=False)
    state_file = tmp_path / "ml_state.bin"
    flt = MLMetaFilter(state_path=state_file)
    assert flt.has_hmac_key is False
    with pytest.raises(StateIntegrityError):
        flt.save_state()
    state_file.write_bytes(b"corrupt")
    with pytest.raises(StateIntegrityError):
        flt.load_state()

    flt_keyed = MLMetaFilter(state_path=tmp_path / "ml_keyed.bin", hmac_key="test-secret-key-wave1")
    assert flt_keyed.has_hmac_key is True
    flt_keyed.save_state()
    assert flt_keyed.load_state() is True


def test_fix02_market_recorder_quarantines_corrupt_parquet_and_thread_safe_append(
    tmp_path: Path,
) -> None:
    rec = MarketDataRecorder(tmp_path, min_snap_interval_ms=0, batch_size=1, auto_flush=False)
    ts_ms = int(datetime(2026, 12, 15, 10, 0, tzinfo=UTC).timestamp() * 1000)
    target = tmp_path / "2026-12-15_snapshots.parquet"
    target.write_bytes(b"NOT_A_VALID_PARQUET_FILE")

    rec.record_tick(Tick("DELTA:BTCUSD", ts_ms, 95_000.0, 10, 50, bid=94_995.0, ask=95_005.0))
    written = rec.flush()
    assert written == 1
    quarantined = list(tmp_path.glob("2026-12-15_snapshots.corrupt_*.parquet"))
    assert len(quarantined) == 1
    assert pq.read_table(target).num_rows == 1

    # Concurrent appends must not corrupt or lose rows
    errors: list[Exception] = []

    def _worker(key: str, offset: int) -> None:
        try:
            for i in range(5):
                rec.record_tick(Tick(key, ts_ms + (offset * 100 + i + 1) * 1000, 95_000.0 + i, 1, 1))
                rec.flush()
        except Exception as exc:
            errors.append(exc)

    t1 = threading.Thread(target=_worker, args=("DELTA:BTCUSD", 1))
    t2 = threading.Thread(target=_worker, args=("DELTA:ETHUSD", 2))
    t1.start()
    t2.start()
    t1.join()
    t2.join()
    assert not errors
    assert pq.read_table(target).num_rows == 11


def test_fix03_risk_gate_insolvency_no_1000_floor_and_no_utc_auto_unhalt() -> None:
    rg = RiskGate(initial_capital=50_000.0)
    rg.sync_utc_day("2026-12-15")
    rg.record_realized_pnl(-55_000.0)
    assert rg.raw_equity == -5_000.0
    assert rg.rolling_capital == 0.0
    assert rg.halted is True
    assert rg.halt_reason == "INSOLVENT"

    # Next UTC day rollover MUST NOT auto-unhalt INSOLVENT
    rg.sync_utc_day("2026-12-16")
    assert rg.halted is True
    assert rg.halt_reason == "INSOLVENT"


def test_fix04_plugin_watch_loop_survives_exception(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pm = DynamicPluginManager(StrategyRegistry(), plugins_dir=tmp_path)
    calls = {"n": 0}

    def _boom() -> dict[str, str]:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("transient filesystem glitch")
        return {}

    monkeypatch.setattr(pm, "reconcile", _boom)

    async def _run() -> None:
        task = asyncio.create_task(pm.watch_loop(interval_sec=0.02))
        await asyncio.sleep(0.08)
        assert not task.done()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(_run())
    assert calls["n"] >= 2


def test_fix05_delta_ws_subscribes_all_trades() -> None:
    feed = DeltaFeed(EventBus())
    payload = feed.build_subscribe_payload(["BTCUSD", "ETHUSD"])
    names = [c["name"] for c in payload["payload"]["channels"]]
    assert "all_trades" in names
    assert "ticker" in names
    assert "ob_l2" in names


def test_fix06_feature_bridge_isolates_option_ticks_from_perp_symbol() -> None:
    fb = FeatureBridge()
    fb.register_symbol("DELTA:BTCUSD", "BTC")
    fb.register_symbol("DELTA:C-BTC-95000-151226", "BTC")
    ts = 1_765_800_000_000
    fb.ingest_tick(Tick("DELTA:BTCUSD", ts, 95_000.0, 100, 500, bid=94_995.0, ask=95_005.0), symbol="BTC")
    fb.ingest_tick(
        Tick("DELTA:C-BTC-95000-151226", ts + 1000, 420.0, 5, 20, bid=415.0, ask=425.0),
        symbol="BTC",
    )
    assert fb._micro["BTC"].ltp == 95_000.0
    assert fb._micro["DELTA:C-BTC-95000-151226"].ltp == 420.0


def test_fix07_dashboard_snapshot_cache_and_nonblocking_recorder(tmp_path: Path) -> None:
    store = DeskStore(tmp_path / "dash.db")
    plugins_dir = tmp_path / "plugins"
    plugins_dir.mkdir()
    calls = {"n": 0}

    def _state_provider() -> dict[str, Any]:
        calls["n"] += 1
        return {"feed": {"connected": True}, "risk": {"rolling_capital": 50_000.0}}

    app = create_app(store, plugins_dir=plugins_dir, state_provider=_state_provider)
    client = TestClient(app)
    r1 = client.get("/api/state")
    r2 = client.get("/api/state")
    assert r1.status_code == 200 and r2.status_code == 200
    assert calls["n"] == 1  # Served from 1s snapshot cache

    rec = MarketDataRecorder(tmp_path / "rec", min_snap_interval_ms=0, batch_size=1, auto_flush=True)
    ts_ms = int(datetime(2026, 12, 15, 11, 0, tzinfo=UTC).timestamp() * 1000)

    async def _async_record() -> None:
        rec.record_tick(Tick("DELTA:BTCUSD", ts_ms, 95_000.0, 1, 1))
        await asyncio.sleep(0.05)

    asyncio.run(_async_record())
    rec.flush()
    assert (tmp_path / "rec" / "2026-12-15_snapshots.parquet").is_file()


def test_fix08_ml_persistence_and_paper_brain_refresh_offloaded(tmp_path: Path) -> None:
    flt = MLMetaFilter(state_path=tmp_path / "ml_async.bin", hmac_key="wave1-async-key")
    flt.enqueue_pending_trade(
        trade_key="pos_1",
        symbol="BTC",
        features={"f1": 1.0},
        raw_prob=0.6,
        entry_ts_ms=1_765_800_000_000,
    )
    flt.resolve_trade_outcome(trade_key="pos_1", net_pnl_inr=250.0, resolved_ts_ms=1_765_800_060_000)
    flt.flush_persistence(timeout=5.0)
    assert (tmp_path / "ml_async.bin").is_file()

    settings = Settings(data_dir=str(tmp_path / "data"), cache_dir=str(tmp_path / "cache"))
    daemon = CryptoDeskDaemon(settings=settings, data_dir=tmp_path / "data", cache_dir=tmp_path / "cache")

    async def _test_refresh() -> None:
        daemon._schedule_paper_brain_refresh(recount=False)
        assert daemon._brain_refresh_task is not None
        await daemon._brain_refresh_task

    asyncio.run(_test_refresh())


def test_fix09_options_iron_condor_single_leg_disabled() -> None:
    strat = OptionsIronCondorStrategy(
        strategy_id="btc_opt_iron_condor_24h",
        underlying="BTC",
        instrument_type="OPTIONS",
        perp_key="DELTA:BTCUSD",
        ce_key="DELTA:C-BTC-95000-151226",
        pe_key="DELTA:P-BTC-95000-151226",
        timeframe_sec=3600,
    )
    ts = int(datetime(2026, 12, 9, 4, 0, tzinfo=UTC).timestamp() * 1000)
    for i in range(25):
        px = 95_000.0 + (30.0 if i % 2 == 0 else -30.0)
        strat.on_candle(Candle("DELTA:BTCUSD", 3600, ts - (25 - i) * 3600_000, px, px + 60.0, px - 60.0, px, 100, 500))
    strat.on_tick(Tick("DELTA:C-BTC-95000-151226", ts, 600.0, 1, 1, iv=0.85, delta=0.48))
    strat.on_tick(Tick("DELTA:P-BTC-95000-151226", ts, 590.0, 1, 1, iv=0.84, delta=-0.52))
    assert strat.on_candle(Candle("DELTA:BTCUSD", 3600, ts, 95_000.0, 95_060.0, 94_940.0, 95_000.0, 100, 500)) is None
    assert "Disabled" in strat._last_scan_state


def test_fix10_short_option_naked_blocked_and_unified_margin(tmp_path: Path) -> None:
    store = DeskStore(tmp_path / "opt_margin.db")
    rg = RiskGate(initial_capital=50_000.0)
    rg.sync_utc_day("2026-12-15")
    naked_sig = Signal(
        signal_id="s_naked",
        strategy_id="opt_short",
        underlying="BTC",
        instrument_type="OPTIONS",
        instrument_key="DELTA:C-BTC-95000-151226",
        side="SELL",
        qty=1,
        ref_price=500.0,
        ts_ms=1_765_800_000_000,
    )
    dec1 = rg.evaluate(naked_sig, open_positions=[], contract_value=0.001)
    assert dec1.allowed is False and dec1.reason == "NAKED_SHORT_OPTION_BLOCKED"

    defined_sig = Signal(
        signal_id="s_spread",
        strategy_id="opt_spread",
        underlying="BTC",
        instrument_type="OPTIONS",
        instrument_key="DELTA:C-BTC-95000-151226",
        side="SELL",
        qty=1,
        ref_price=500.0,
        ts_ms=1_765_800_000_000,
        meta={"spread_width_inr": "2000.0"},
    )
    dec2 = rg.evaluate(defined_sig, open_positions=[], contract_value=0.001)
    assert dec2.allowed is True and dec2.reason == "OK"

    pb = PositionBook(store, usd_inr_rate=85.0)
    order = Order(
        order_id="o1",
        signal_id="s_spread",
        instrument_key=defined_sig.instrument_key,
        side="SELL",
        qty=1,
        price=500.0,
        charges=0.0,
        status="FILLED",
        ts_ms=1_765_800_000_000,
    )
    opt_spec = ContractSpec(
        instrument_key=defined_sig.instrument_key,
        trading_symbol="C-BTC-95000-151226",
        exchange="DELTA",
        instrument_type="OPTIONS",
        underlying="BTC",
        lot_size=1,
        tick_size=0.5,
        contract_value=0.001,
    )
    pos = pb.open_position(defined_sig, order, spec=opt_spec)
    expected_margin_pct = max(1.0, 2_000.0 / (500.0 * 0.001 * 85.0))
    assert pos.initial_margin_pct == pytest.approx(expected_margin_pct, rel=1e-4)


def test_fix11_option_expiry_settlement_intrinsic_and_default_max_hold(tmp_path: Path) -> None:
    parsed = parse_option_contract_parts("DELTA:C-BTC-95000-151226")
    assert parsed is not None
    opt_type, underlying, strike, expiry_ms = parsed
    assert (opt_type, underlying, strike) == ("C", "BTC", 95_000.0)
    assert expiry_ms == int(datetime(2026, 12, 15, 12, 0, tzinfo=UTC).timestamp() * 1000)

    settings = Settings(data_dir=str(tmp_path / "data"), cache_dir=str(tmp_path / "cache"))
    daemon = CryptoDeskDaemon(settings=settings, data_dir=tmp_path / "data", cache_dir=tmp_path / "cache")
    daemon.bootstrap_universe(fetch_live_products=False)

    sig = Signal(
        signal_id="exp_sig_1",
        strategy_id="btc_opt_test",
        underlying="BTC",
        instrument_type="OPTIONS",
        instrument_key="DELTA:C-BTC-95000-151226",
        side="BUY",
        qty=2,
        ref_price=300.0,
        ts_ms=expiry_ms - 3_600_000,
        exit_plan=ExitPlan(sl_pct=0.5, target_pct=1.0, max_hold_min=0),
    )
    order = Order(
        order_id="ord_exp",
        signal_id="exp_sig_1",
        instrument_key=sig.instrument_key,
        side="BUY",
        qty=2,
        price=300.0,
        charges=0.0,
        status="FILLED",
        ts_ms=sig.ts_ms,
    )
    from core.models import ContractSpec

    _opt_spec = ContractSpec(
        instrument_key=sig.instrument_key,
        exchange="DELTA_INDIA",
        underlying="BTC",
        trading_symbol="C-BTC-95000-151226",
        instrument_type="OPTIONS",
        contract_value=0.001,
    )
    pos = daemon.position_book.open_position(sig, order, spec=_opt_spec)

    # Before expiry, after >1440m -> default max_hold triggers TIME_STOP
    ts_exits = daemon.position_book.check_time_stops(sig.ts_ms + 1_500 * 60_000)
    assert any(p.position_id == pos.position_id and r == "TIME_STOP" for p, r in ts_exits)

    # At expiry with BTC spot at 94,000 -> OTM call settles at 0.0 intrinsic
    daemon._market_telemetry["BTC"] = {"spot_price": 94_000.0, "ltp": 94_000.0}
    settled = daemon._settle_expired_options(expiry_ms + 1_000)
    assert settled == 1
    assert len(daemon.position_book.all_positions()) == 0
    trades = daemon.store.query("SELECT exit_price, exit_reason FROM trades")
    assert len(trades) == 1
    assert trades[0]["exit_price"] == 0.0
    assert trades[0]["exit_reason"] == "OPTION_EXPIRY"


def test_fix12_risk_gate_locked_in_trailing_profit_counts_zero_risk() -> None:
    rg = RiskGate(initial_capital=50_000.0)
    rg.sync_utc_day("2026-12-15")
    pos_long_profit = Position(
        position_id="p_long",
        strategy_id="s1",
        underlying="BTC",
        instrument_type="FUTURES",
        instrument_key="DELTA:BTCUSD",
        side="BUY",
        qty=10,
        entry_price=95_000.0,
        stop_price=96_500.0,  # Trailed above entry -> locked-in profit
        target_price=100_000.0,
        opened_ts_ms=1_765_800_000_000,
    )
    assert rg.position_risk_at_stop_inr(pos_long_profit) == 0.0

    pos_short_profit = Position(
        position_id="p_short",
        strategy_id="s2",
        underlying="BTC",
        instrument_type="FUTURES",
        instrument_key="DELTA:BTCUSD",
        side="SELL",
        qty=10,
        entry_price=95_000.0,
        stop_price=93_500.0,  # Trailed below entry -> locked-in profit
        target_price=90_000.0,
        opened_ts_ms=1_765_800_000_000,
    )
    assert rg.position_risk_at_stop_inr(pos_short_profit) == 0.0


def test_fix13_daemon_bootstrap_and_shadow_condors_thread_safe(tmp_path: Path) -> None:
    settings = Settings(data_dir=str(tmp_path / "data"), cache_dir=str(tmp_path / "cache"))
    daemon = CryptoDeskDaemon(settings=settings, data_dir=tmp_path / "data", cache_dir=tmp_path / "cache")
    daemon.bootstrap_universe(fetch_live_products=False)

    errors: list[Exception] = []

    def _mutate_candles() -> None:
        try:
            for i in range(40):
                with daemon._trade_lock:
                    dq = daemon._candles_1h.setdefault("BTC", collections.deque(maxlen=64))
                    dq.append(
                        Candle(
                            "DELTA:BTCUSD",
                            3600,
                            1_765_800_000_000 + i * 3600_000,
                            95000,
                            95100,
                            94900,
                            95050,
                            10,
                            10,
                        )
                    )
                time.sleep(0.001)
        except Exception as exc:
            errors.append(exc)

    t = threading.Thread(target=_mutate_candles)
    t.start()
    for _ in range(10):
        daemon.step_shadow_condors_once(quotes=[], now_ts_ms=1_765_800_000_000)
    t.join()
    assert not errors


def test_fix14_delta_ws_watchdog_only_updates_on_valid_data() -> None:
    feed = DeltaFeed(EventBus())
    feed.set_subscriptions({"BTCUSD": "DELTA:BTCUSD"})

    async def _run() -> None:
        # Error / subscription / invalid / stale frames MUST return False (do not reset watchdog)
        assert await feed._process_raw_frame(json.dumps({"type": "subscriptions", "channels": []})) is False
        assert await feed._process_raw_frame(json.dumps({"type": "error", "message": "rate_limit"})) is False
        assert await feed._process_raw_frame(json.dumps({"type": "v2/ticker", "symbol": "BTCUSD", "close": 0})) is False
        stale_us = int((time.time() - 60.0) * 1_000_000)
        assert (
            await feed._process_raw_frame(
                json.dumps({"type": "v2/ticker", "symbol": "BTCUSD", "close": 95_000.0, "timestamp": stale_us})
            )
            is False
        )

        # Valid fresh ticker MUST return True (resets watchdog)
        now_us = int(time.time() * 1_000_000)
        assert (
            await feed._process_raw_frame(
                json.dumps({"type": "v2/ticker", "symbol": "BTCUSD", "close": 95_000.0, "timestamp": now_us})
            )
            is True
        )

    asyncio.run(_run())


def test_fix15_dashboard_csrf_removed_host_origin_and_bearer_auth(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = DeskStore(tmp_path / "sec.db")
    plugins_dir = tmp_path / "plugins"
    plugins_dir.mkdir()
    app = create_app(store, plugins_dir=plugins_dir)
    client = TestClient(app)

    assert "csrf_token" not in client.get("/api/boot").json()
    assert "csrf_token" not in client.get("/api/health").json()
    csrf = _csrf_from_index(client)
    assert len(csrf) >= 16

    # Disallowed Host and Origin rejected with 403
    assert client.get("/api/health", headers={"Host": "evil.example.com"}).status_code == 403
    assert client.get("/api/health", headers={"Origin": "https://evil.example.com"}).status_code == 403

    # Bearer / x-desk-token auth enforced when CRYPTO_DESK_API_TOKEN is set
    monkeypatch.setenv("CRYPTO_DESK_API_TOKEN", "super-secret-desk-token")
    assert client.get("/api/state").status_code == 401
    assert client.get("/api/state", headers={"Authorization": "Bearer wrong"}).status_code == 401
    assert client.get("/api/state", headers={"Authorization": "Bearer super-secret-desk-token"}).status_code == 200
    assert client.get("/api/state", headers={"x-desk-token": "super-secret-desk-token"}).status_code == 200


def test_fix16_last_entry_candle_ts_isolated_between_paper_and_shadow(tmp_path: Path) -> None:
    settings = Settings(data_dir=str(tmp_path / "data"), cache_dir=str(tmp_path / "cache"))
    daemon = CryptoDeskDaemon(settings=settings, data_dir=tmp_path / "data", cache_dir=tmp_path / "cache")
    daemon.bootstrap_universe(fetch_live_products=False)

    btc_spec = daemon.resolver.resolve_perpetual("BTC")
    ts = int(time.time() * 1000)
    daemon._regime_1h["BTC"] = {"trend": "BULL", "ema_gap_pct": 0.005, "atr_pct": 0.008, "ts_ms": ts}
    daemon._last_ticks[btc_spec.instrument_key] = Tick(
        btc_spec.instrument_key, ts, 95_000.0, 10, 50, bid=94_995.0, ask=95_005.0
    )

    # Simulate PAPER having entered on candle ts
    daemon._last_entry_candle_ts[("PAPER", "btc_fut_trend_breakout")] = ts
    # SHADOW must NOT be blocked by PAPER's entry timestamp on the same strategy_id & candle ts
    sh_sig = Signal(
        signal_id="sh_iso_1",
        strategy_id="btc_fut_trend_breakout",
        underlying="BTC",
        instrument_type="FUTURES",
        instrument_key=btc_spec.instrument_key,
        side="BUY",
        qty=1,
        ref_price=95_000.0,
        ts_ms=ts,
        direction="BULL",
        exit_plan=ExitPlan(sl_pct=0.015, target_pct=0.03, max_hold_min=240),
    )
    pos, reason = daemon._process_shadow_signal(sh_sig, btc_spec, None, 1.0, ts)
    assert pos is not None and reason == "SHADOW_OK"
    assert daemon._last_entry_candle_ts[("SHADOW", "btc_fut_trend_breakout")] == ts
