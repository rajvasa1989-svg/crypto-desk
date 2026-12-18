"""Regression & adversarial tests for audit P0/P1 surgical fixes."""

from __future__ import annotations

import asyncio
import math
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from config import ROOT_DIR, Settings
from core.clock import now_ms
from core.models import BookSnapshot, ContractSpec, ExitPlan, Order, Signal, Tick
from core.store import DeskStore
from daemon import CryptoDeskDaemon
from dashboard.app import create_app
from execution.delta_live_mirror import DeltaLiveMirror
from execution.position_book import PositionBook
from feed.bar_builder import BarBuilder
from feed.delta_ws import _to_float
from feed.market_recorder import MarketDataRecorder


def _make_signal_and_order(
    *,
    strategy_id: str,
    underlying: str,
    instrument_key: str,
    side: str = "BUY",
    qty: int = 1,
    price: float = 100.0,
    ts_ms: int,
    exit_plan: ExitPlan,
) -> tuple[Signal, Order]:
    sig = Signal(
        signal_id=f"sig_{strategy_id}_{ts_ms}",
        strategy_id=strategy_id,
        instrument_key=instrument_key,
        side=side,
        qty=qty,
        ref_price=price,
        ts_ms=ts_ms,
        exit_plan=exit_plan,
        underlying=underlying,
        direction="BULL" if side == "BUY" else "BEAR",
        instrument_type="FUTURES",
    )
    order = Order(
        order_id=f"ord_{strategy_id}_{ts_ms}",
        signal_id=sig.signal_id,
        instrument_key=instrument_key,
        side=side,
        qty=qty,
        price=price,
        charges=1.0,
        status="FILLED",
        ts_ms=ts_ms,
        ref_price=price,
    )
    return sig, order


def test_delta_ws_to_float_rejects_non_finite() -> None:
    assert _to_float("nan", 1.5) == 1.5
    assert _to_float("inf", 1.5) == 1.5
    assert _to_float("-inf", 1.5) == 1.5
    assert _to_float(float("nan"), 2.0) == 2.0
    assert _to_float(float("inf"), 2.0) == 2.0
    assert _to_float("42.25", 0.0) == 42.25


def test_bar_builder_drops_poison_ticks() -> None:
    bb = BarBuilder(timeframes_sec=(60,))
    ts = 1_700_000_000_000
    for bad in (float("nan"), float("inf"), float("-inf"), 0.0, -10.0):
        tick = Tick(instrument_key="DELTA_PERP:BTCUSD", ltp=bad, ts_ms=ts)
        assert bb.on_tick(tick) == []
    assert bb.on_tick(Tick(instrument_key="DELTA_PERP:BTCUSD", ltp=100.0, ts_ms=ts)) == []
    closed = bb.on_tick(Tick(instrument_key="DELTA_PERP:BTCUSD", ltp=101.0, ts_ms=ts + 60_000))
    assert len(closed) == 1
    assert math.isfinite(closed[0].close) and closed[0].close == 100.0


def test_position_book_ignores_poison_ltp_and_respects_auto_be_zero(tmp_path: Path) -> None:
    store = DeskStore(tmp_path / "book.db")
    pb = PositionBook(store)
    ts = now_ms()

    # auto_be_r=0.0 explicitly disables auto-breakeven (iron condor / non-BE strategies)
    sig_no_be, ord_no_be = _make_signal_and_order(
        strategy_id="btc_opt_iron_condor_24h",
        underlying="BTC",
        instrument_key="DELTA_PERP:BTCUSD",
        price=100.0,
        ts_ms=ts,
        exit_plan=ExitPlan(sl_pct=0.01, target_pct=0.10, auto_be_r=0.0, trail_activate_pct=0.0),
    )
    btc_spec = ContractSpec(
        instrument_key="DELTA_PERP:BTCUSD",
        exchange="DELTA_INDIA",
        underlying="BTC",
        trading_symbol="BTCUSD",
        instrument_type="FUTURES",
        contract_value=1.0,
    )
    pos_no_be = pb.open_position(sig_no_be, ord_no_be, spec=btc_spec)
    assert pb.to_dicts()[0]["auto_be_r"] == 0.0

    # Poison ticks must not trigger stop/target or corrupt state
    for bad in (float("nan"), float("inf"), float("-inf"), 0.0, -50.0):
        assert pb.mark_to_market("DELTA_PERP:BTCUSD", bad, ts + 1000) == []
    assert pos_no_be.last_price == 100.0
    assert pos_no_be.stop_price == 99.0

    # Move +5R (105.0): with auto_be_r=0.0, stop must stay at 99.0 (not ratcheted to 100.0)
    assert pb.mark_to_market("DELTA_PERP:BTCUSD", 105.0, ts + 2000) == []
    assert pos_no_be.stop_price == 99.0

    # auto_be_r=None defaults to 1.20R and ratchets stop to entry at +1.5R
    sig_def, ord_def = _make_signal_and_order(
        strategy_id="eth_fut_trend_breakout",
        underlying="ETH",
        instrument_key="DELTA_PERP:ETHUSD",
        price=100.0,
        ts_ms=ts + 1,
        exit_plan=ExitPlan(sl_pct=0.01, target_pct=0.10, auto_be_r=None, trail_activate_pct=0.0),
    )
    from tests._factories import make_perp_spec

    eth_spec = make_perp_spec("ETH", contract_value=1.0)
    pos_def_be = pb.open_position(sig_def, ord_def, spec=eth_spec)
    assert pb.mark_to_market("DELTA_PERP:ETHUSD", 101.5, ts + 2000) == []
    assert pos_def_be.stop_price is not None and pos_def_be.stop_price >= 100.0


def test_stage2_futures_trail_tightens_at_1_5x_activate(tmp_path: Path) -> None:
    store = DeskStore(tmp_path / "stage2.db")
    pb = PositionBook(store)
    ts = now_ms()
    from tests._factories import make_perp_spec

    # Futures: sl=2%, act=1%, step=0.5% -> Stage 1 uses 0.5%, Stage 2 (>=1.5% MFE) tightens to 0.325%
    sig_fut, ord_fut = _make_signal_and_order(
        strategy_id="doge_fut_vol_squeeze",
        underlying="DOGE",
        instrument_key="DELTA_PERP:DOGEUSD",
        price=100.0,
        ts_ms=ts,
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.06, auto_be_r=0.0, trail_activate_pct=0.01, trail_step_pct=0.005),
    )
    pos_fut = pb.open_position(sig_fut, ord_fut, spec=make_perp_spec("DOGE", contract_value=1.0))

    # Stage 1: +1.2% MFE (< 1.5x act) -> full 0.5% step
    assert pb.mark_to_market("DELTA_PERP:DOGEUSD", 101.2, ts + 1000) == []
    assert pos_fut.trail_active is True
    assert pos_fut.stop_price == pytest.approx(round(101.2 * (1.0 - 0.005), 6))

    # Stage 2: +2.0% MFE (>= 1.5x act) -> tightened 0.325% step
    assert pb.mark_to_market("DELTA_PERP:DOGEUSD", 102.0, ts + 2000) == []
    assert pos_fut.stop_price == pytest.approx(round(102.0 * (1.0 - 0.005 * 0.65), 6))

    # Options remain untouched at full trail_step_pct
    opt_spec = ContractSpec(
        instrument_key="DELTA_OPT:C-BTC-48000-181226",
        exchange="DELTA_INDIA",
        underlying="BTC",
        trading_symbol="C-BTC-48000-181226",
        instrument_type="OPTIONS",
        contract_value=0.001,
    )
    sig_opt = Signal(
        signal_id="sig_opt_stage2",
        strategy_id="btc_opt_gamma_squeeze",
        instrument_key=opt_spec.instrument_key,
        side="BUY",
        qty=1,
        ref_price=100.0,
        ts_ms=ts,
        exit_plan=ExitPlan(sl_pct=0.30, target_pct=0.80, auto_be_r=0.0, trail_activate_pct=0.20, trail_step_pct=0.10),
        underlying="BTC",
        direction="BULL",
        instrument_type="OPTIONS",
    )
    ord_opt = Order(
        order_id="ord_opt_stage2",
        signal_id=sig_opt.signal_id,
        instrument_key=opt_spec.instrument_key,
        side="BUY",
        qty=1,
        price=100.0,
        charges=1.0,
        status="FILLED",
        ts_ms=ts,
        ref_price=100.0,
    )
    pos_opt = pb.open_position(sig_opt, ord_opt, spec=opt_spec)
    assert pb.mark_to_market(opt_spec.instrument_key, 140.0, ts + 2000) == []
    assert pos_opt.stop_price == pytest.approx(round(140.0 * (1.0 - 0.10), 6))


def test_delta_live_mirror_sets_deterministic_client_order_id(tmp_path: Path) -> None:
    store = DeskStore(tmp_path / "mirror.db")
    mirror = DeltaLiveMirror(store, api_key="k", api_secret="s", paused=False)
    mirror.last_wallet_inr = 50_000.0
    captured: list[dict[str, Any]] = []

    def fake_signed_request(
        method: str,
        path: str,
        *,
        query_string: str = "",
        body: dict[str, Any] | None = None,
        timeout_sec: float = 10.0,
    ) -> dict[str, Any]:
        captured.append({"method": method, "path": path, "body": body})
        return {"result": {"id": "broker_123"}}

    mirror._signed_request = fake_signed_request  # type: ignore[method-assign]
    from tests._factories import btc_mirror_order_kwargs

    res = mirror.mirror_order(
        **btc_mirror_order_kwargs(
            paper_ref_id="ord_abcdef1234567890_very_long_ref_suffix",
            paper_qty=2,
            price=70000.0,
        )
    )
    assert res["status"] == "SUBMITTED"
    assert len(captured) == 1
    body = captured[0]["body"]
    assert body["client_order_id"] == "ord_abcdef1234567890_very_long_r"
    assert len(body["client_order_id"]) <= 32


def test_market_recorder_auto_flush_false_defers_disk_io(tmp_path: Path) -> None:
    rec = MarketDataRecorder(tmp_path / "hist", auto_flush=False)
    flush_calls = 0
    orig_flush = rec.flush

    def tracked_flush() -> int:
        nonlocal flush_calls
        flush_calls += 1
        return orig_flush()

    rec.flush = tracked_flush  # type: ignore[method-assign]
    ts = now_ms()
    for i in range(600):
        rec.record_tick(Tick(instrument_key="DELTA_PERP:BTCUSD", ltp=100.0 + i * 0.01, ts_ms=ts + i))
    assert flush_calls == 0
    flushed_files = orig_flush()
    assert flushed_files == 1


def test_daemon_flip_breaching_daily_sl_halts_and_blocks_new_entry(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(data_dir=tmp_path)
    ts = now_ms()
    spec = ContractSpec(
        instrument_key="DELTA_PERP:BTCUSD",
        exchange="DELTA_INDIA",
        underlying="BTC",
        trading_symbol="BTCUSD",
        instrument_type="FUTURES",
        contract_value=1.0,
    )
    # Open existing BUY position held > 20 minutes and underwater so conviction flip triggers
    open_ts = ts - 25 * 60_000
    sig_open, ord_open = _make_signal_and_order(
        strategy_id="btc_fut_mean_rev",
        underlying="BTC",
        instrument_key="DELTA_PERP:BTCUSD",
        side="BUY",
        qty=10,
        price=100.0,
        ts_ms=open_ts,
        exit_plan=ExitPlan(sl_pct=0.05, target_pct=0.10),
    )
    daemon.resolver._specs_by_key[spec.instrument_key] = spec
    pos = daemon.position_book.open_position(sig_open, ord_open, spec=spec)
    daemon.position_book.mark_to_market("DELTA_PERP:BTCUSD", 96.0, ts)
    daemon._last_ticks["DELTA_PERP:BTCUSD"] = Tick(
        instrument_key="DELTA_PERP:BTCUSD", ltp=96.0, bid=95.95, ask=96.05, ts_ms=ts
    )
    # Strong BEAR 1h regime so conviction flip score >= 75
    daemon._regime_1h["BTC"] = {"trend": "BEAR", "ema_gap_pct": -0.005, "atr_pct": 0.003, "ts_ms": ts}

    # Seed daily realized PnL below daily SL so evaluate() passes, then closing underwater BUY breaches limit
    daemon.risk_gate.hydrate_pnl(daily_realized_inr=-3000.0, cumulative_realized_inr=-3000.0)
    assert daemon.risk_gate.halted is False

    flip_sig = Signal(
        signal_id="sig_flip_sell",
        strategy_id="btc_fut_trend_breakout",
        instrument_key="DELTA_PERP:BTCUSD",
        side="SELL",
        qty=1,
        ref_price=96.0,
        ts_ms=ts + 1000,
        exit_plan=ExitPlan(sl_pct=0.01, target_pct=0.03),
        underlying="BTC",
        direction="BEAR",
        instrument_type="FUTURES",
    )
    new_pos, reason = daemon._process_signal(flip_sig, allow_mirror=False, auto_size=False, apply_smart_filters=True)
    assert new_pos is None
    assert reason.startswith("DESK_HALTED:")
    assert daemon.risk_gate.halted is True
    assert pos.position_id not in {p.position_id for p in daemon.position_book.all_positions()}
    assert len(daemon.position_book.all_positions()) == 0


def test_daemon_close_position_syncs_utc_day_before_booking_pnl(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(data_dir=tmp_path)
    ts = now_ms()
    sig_open, ord_open = _make_signal_and_order(
        strategy_id="eth_fut_trend_breakout",
        underlying="ETH",
        instrument_key="DELTA_PERP:ETHUSD",
        side="BUY",
        qty=1,
        price=100.0,
        ts_ms=ts,
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.04),
    )
    from tests._factories import make_perp_spec

    eth_spec = make_perp_spec("ETH", contract_value=1.0)
    pos = daemon.position_book.open_position(sig_open, ord_open, spec=eth_spec)
    daemon.position_book.mark_to_market("DELTA_PERP:ETHUSD", 102.0, ts + 1000)

    # Simulate stale prior UTC day with prior losses/halt
    daemon.risk_gate._active_utc_day = "2020-01-01"
    daemon.risk_gate.hydrate_pnl(daily_realized_inr=-9999.0, cumulative_realized_inr=-9999.0)
    daemon.risk_gate.set_halted(True, "DAILY_LOSS_LIMIT")

    trade = daemon._close_position(pos.position_id, "MANUAL_EXIT")
    assert trade is not None
    assert daemon.risk_gate._active_utc_day != "2020-01-01"
    assert daemon.risk_gate.halted is False
    assert daemon.risk_gate.daily_realized_pnl > -100.0


def test_daemon_warmup_drops_stale_candles(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(data_dir=tmp_path)
    daemon.bar_builder.set_timeframes((300,))
    btc = daemon.resolver.resolve_perpetual("BTC")
    key = (btc.instrument_key, 300)
    # Pretend a live 5m candle at t=2000s already arrived
    daemon._last_candle_ts[key] = 2_000_000

    def fake_fetch(symbol: str, *, resolution: str = "5m", lookback_sec: int = 14400) -> list[dict[str, Any]]:
        if symbol != btc.trading_symbol:
            return []
        return [
            {"time": 1000, "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 5},
            {"time": 2300, "open": 100.5, "high": 102.0, "low": 100.0, "close": 101.5, "volume": 8},
        ]

    daemon.resolver.fetch_history_candles = fake_fetch  # type: ignore[method-assign]
    count = asyncio.run(daemon.warmup_history_candles())
    # Only the fresh t=2300s bar should be dispatched; t=1000s must be dropped
    assert count == 1
    assert daemon._last_candle_ts[key] == 2_300_000


def test_shadow_signal_enforces_btc_gate_parity(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(data_dir=tmp_path)
    ts = now_ms()
    daemon._last_ticks["DELTA_PERP:ETHUSD"] = Tick(
        instrument_key="DELTA_PERP:ETHUSD", ltp=2000.0, bid=1999.5, ask=2000.5, ts_ms=ts
    )
    daemon._regime_1h["BTC"] = {"trend": "BEAR", "ema_gap_pct": -0.005, "atr_pct": 0.003, "ts_ms": ts}
    daemon._regime_1h["ETH"] = {"trend": "BULL", "ema_gap_pct": 0.003, "atr_pct": 0.003, "ts_ms": ts}

    # Non-exempt shadow trend strategy buying against bearish BTC must be blocked
    sig_blocked = Signal(
        signal_id="sh_sig_1",
        strategy_id="eth_fut_trend_breakout_sh_v1",
        instrument_key="DELTA_PERP:ETHUSD",
        side="BUY",
        qty=1,
        ref_price=2000.0,
        ts_ms=ts,
        exit_plan=ExitPlan(sl_pct=0.01, target_pct=0.03),
        underlying="ETH",
        direction="BULL",
        instrument_type="FUTURES",
    )
    from tests._factories import make_perp_spec

    eth_spec = make_perp_spec("ETH", contract_value=0.01)
    pos_blk, reason_blk = daemon._process_shadow_signal(sig_blocked, eth_spec, None, 5.0, ts)
    assert pos_blk is None
    assert reason_blk == "BTC_1H_BEAR_BLOCK"

    # Exempt archetype (vwap_reversion) is allowed even when BTC 1h is BEAR
    sig_exempt = Signal(
        signal_id="sh_sig_2",
        strategy_id="eth_fut_vwap_reversion_sh_v1",
        instrument_key="DELTA_PERP:ETHUSD",
        side="BUY",
        qty=1,
        ref_price=2000.0,
        ts_ms=ts + 1000,
        exit_plan=ExitPlan(sl_pct=0.01, target_pct=0.03),
        underlying="ETH",
        direction="BULL",
        instrument_type="FUTURES",
    )
    pos_ok, reason_ok = daemon._process_shadow_signal(sig_exempt, eth_spec, None, 5.0, ts + 1000)
    assert pos_ok is not None
    assert reason_ok == "SHADOW_OK"


def test_dashboard_params_validation_and_rollback_safety(tmp_path: Path) -> None:
    plugins_dir = tmp_path / "plugins"
    plugins_dir.mkdir()
    sample_toml = """strategy_id = "btc_fut_sample"
underlying = "BTC"
instrument_type = "FUTURES"
entry_class = "SampleStrategy"
enabled = true
lifecycle_state = "PAPER"
timeframes_sec = [300]

[params]
lookback = 10
size_mult = 1.0
order_type = "MAKER"
allow_weekends = true

[exit_plan]
sl_pct = 0.01
target_pct = 0.03

[tuning]
[tuning.bounds.lookback]
min_val = 5
max_val = 50
step = 1
tier = "micro"
"""
    (plugins_dir / "btc_fut_sample.toml").write_text(sample_toml, encoding="utf-8")
    other_toml = sample_toml.replace("btc_fut_sample", "eth_fut_other").replace('"BTC"', '"ETH"')
    (plugins_dir / "eth_fut_other.toml").write_text(other_toml, encoding="utf-8")

    store = DeskStore(tmp_path / "dash.db")
    app = create_app(store, plugins_dir=plugins_dir)
    client = TestClient(app)
    import re as _re

    m_csrf = _re.search(r'<meta name="desk-token" content="([^"]+)"', client.get("/").text)
    assert m_csrf is not None
    csrf = m_csrf.group(1)
    headers = {"x-crypto-csrf": csrf}

    # Orphan parameter/freeze/rollback routes were pruned in the UI Authority refactor
    assert (
        client.post(
            "/api/strategies/btc_fut_sample/params", json={"updates": {"lookback": 12}}, headers=headers
        ).status_code
        == 404
    )
    assert client.post("/api/strategies/btc_fut_sample/freeze", headers=headers).status_code == 404
    assert (
        client.post(
            "/api/research/rollback", json={"strategy_id": "btc_fut_sample", "snapshot": "x.toml"}, headers=headers
        ).status_code
        == 404
    )

    # Strategy toggle remains active, creates a snapshot backup, and preserves TOML fields
    tog_resp = client.post("/api/strategies/btc_fut_sample/toggle", json={"enabled": False}, headers=headers)
    assert tog_resp.status_code == 200
    assert tog_resp.json()["enabled"] is False
    assert (plugins_dir / "snapshots" / tog_resp.json()["snapshot"]).is_file()
    assert "lookback = 10" in (plugins_dir / "btc_fut_sample.toml").read_text(encoding="utf-8")


def test_delta_live_mirror_fail_closed_guards(tmp_path: Path, monkeypatch: Any) -> None:
    import hashlib
    import hmac
    import io

    import pytest

    from execution.delta_live_mirror import MAX_MIRROR_RESPONSE_BYTES, sign_delta_request

    expected = hmac.new(
        b"unit_key",
        b'POST1700000000/v2/orders?foo=bar{"size":1}',
        hashlib.sha256,
    ).hexdigest()
    assert (
        sign_delta_request(
            secret="unit_key",
            method="post",
            timestamp="1700000000",
            path="/v2/orders",
            query_string="?foo=bar",
            payload='{"size":1}',
        )
        == expected
    )
    with pytest.raises(ValueError):
        sign_delta_request(secret="", method="GET", timestamp="1700000000", path="/v2/wallet/balances")
    with pytest.raises(ValueError):
        sign_delta_request(secret="k", method="GET", timestamp="1700000000", path="/v2/orders?a=1")
    with pytest.raises(ValueError):
        sign_delta_request(secret="k", method="GET", timestamp="1700000000", path="/v2/orders", query_string="a=1")
    with pytest.raises(ValueError):
        sign_delta_request(secret="k", method="GET", timestamp="1700000000/v2", path="/v2/orders")
    with pytest.raises(ValueError):
        sign_delta_request(secret="k", method="TRACE", timestamp="1700000000", path="/v2/orders")

    store = DeskStore(tmp_path / "m_guards.db")
    m_paused = DeltaLiveMirror(store, api_key="k", api_secret="s", paused=True)
    assert m_paused.close_all_positions() == {"status": "SKIPPED_PAUSED"}

    m_http = DeltaLiveMirror(
        store,
        api_key="k",
        api_secret="s",
        rest_base_url="http://example.invalid",
        paused=False,
    )
    with pytest.raises(ValueError, match="non-HTTPS"):
        m_http._signed_request("GET", "/v2/wallet/balances")

    class _FakeResp(io.BytesIO):
        pass

    m = DeltaLiveMirror(store, api_key="k", api_secret="s", paused=False)
    oversized = b"{" + b" " * (MAX_MIRROR_RESPONSE_BYTES + 10) + b"}"
    monkeypatch.setattr("urllib.request.urlopen", lambda req, timeout=10.0: _FakeResp(oversized))
    with pytest.raises(ValueError, match="exceeded maximum size"):
        m._signed_request("GET", "/v2/wallet/balances")

    monkeypatch.setattr("urllib.request.urlopen", lambda req, timeout=10.0: _FakeResp(b"[1,2,3]"))
    with pytest.raises(ValueError, match="JSON object"):
        m._signed_request("GET", "/v2/wallet/balances")

    res_unsynced = m.mirror_order(
        paper_ref_id="ord_unsynced",
        product_id=27,
        instrument_key="DELTA_PERP:BTCUSD",
        underlying="BTC",
        instrument_type="FUTURES",
        strategy_id="btc_fut",
        side="BUY",
        paper_qty=10,
        price=95_000.0,
    )
    assert res_unsynced["status"] == "REJECTED_WALLET_UNSYNCED"

    m.last_wallet_inr = 50_000.0
    for bad_kwargs in (
        {"paper_qty": 0},
        {"paper_qty": True},
        {"product_id": True},
        {"price": float("nan")},
        {"price": -1.0},
        {"side": "HOLD"},
    ):
        kwargs: dict[str, Any] = {
            "paper_ref_id": "ord_bad",
            "product_id": 27,
            "instrument_key": "DELTA_PERP:BTCUSD",
            "underlying": "BTC",
            "instrument_type": "FUTURES",
            "strategy_id": "btc_fut",
            "side": "BUY",
            "paper_qty": 2,
            "price": 95_000.0,
        }
        kwargs.update(bad_kwargs)
        assert m.mirror_order(**kwargs)["status"] == "REJECTED_INVALID_PARAMS"

    calls: list[str] = []

    def _fail_lev(
        method: str,
        path: str,
        *,
        query_string: str = "",
        body: Any = None,
        timeout_sec: float = 10.0,
    ) -> dict[str, Any]:
        calls.append(path)
        if path.endswith("/leverage"):
            raise RuntimeError("exchange 500")
        return {"result": {"id": "unexpected"}}

    m._signed_request = _fail_lev  # type: ignore[method-assign]
    res_lev = m.mirror_order(
        paper_ref_id="ord_lev_fail",
        product_id=27,
        instrument_key="DELTA_PERP:BTCUSD",
        underlying="BTC",
        instrument_type="FUTURES",
        strategy_id="btc_fut",
        side="BUY",
        paper_qty=2,
        price=95_000.0,
        target_leverage=10,
    )
    assert res_lev["status"] == "REJECTED_LEVERAGE_SYNC"
    assert calls == ["/v2/products/27/orders/leverage"]

    m._signed_request = lambda *_a, **_kw: {  # type: ignore[method-assign]
        "result": [{"asset_symbol": "INR", "available_balance": "nan", "balance": "inf"}]
    }
    assert m.sync_wallet_balance() == 0.0


def test_store_utils_feed_and_resolver_hardening(tmp_path: Path, monkeypatch: Any) -> None:
    import io
    import os

    import pytest

    import core.utils as core_utils
    from core.event_bus import EventBus
    from feed.delta_resolver import MAX_REST_RESPONSE_BYTES, DeltaProductResolver, _parse_float, _parse_int
    from feed.delta_ws import DeltaFeed, _to_int

    assert not hasattr(core_utils, "decode_jwt_exp_ms")
    with pytest.raises(ValueError):
        core_utils.round_tick(True, 0.5)
    with pytest.raises(ValueError):
        core_utils.round_tick(float("nan"), 0.5)
    assert core_utils.round_tick(100.3, 0.5) == 100.5

    cfg = tmp_path / "sample.cfg"
    cfg.write_text("  SAMPLE_KEY = old_val\nOTHER=1\n", encoding="utf-8")
    with pytest.raises(ValueError):
        core_utils.upsert_dotenv_key(cfg, "BAD KEY", "val")
    with pytest.raises(ValueError):
        core_utils.upsert_dotenv_key(cfg, "SAMPLE_KEY", "abc\nEXTRA=1")
    with pytest.raises(ValueError):
        core_utils.upsert_dotenv_key(cfg, "SAMPLE_KEY", "abc\x00def")
    core_utils.upsert_dotenv_key(cfg, "SAMPLE_KEY", "new_val")
    assert cfg.read_text(encoding="utf-8").splitlines() == ["SAMPLE_KEY=new_val", "OTHER=1"]

    target = tmp_path / "state.json"

    def _interrupt_replace(_src: Any, _dst: Any) -> None:
        raise KeyboardInterrupt("simulated interrupt")

    monkeypatch.setattr(os, "replace", _interrupt_replace)
    with pytest.raises(KeyboardInterrupt):
        core_utils.atomic_write_text(target, '{"ok": true}')
    assert list(tmp_path.glob(".state.json.*.tmp")) == []

    store = DeskStore(tmp_path / "rb.db")
    with pytest.raises(KeyboardInterrupt):
        with store.connect() as conn:
            conn.execute("INSERT INTO events (topic, payload_json, ts_ms) VALUES (?, ?, ?)", ("t", "{}", 1))
            raise KeyboardInterrupt("abort mid-tx")
    assert store.query("SELECT * FROM events WHERE topic = 't'") == []

    assert _to_float(True, 7.0) == 7.0
    assert _to_int(True, 7) == 7
    assert _to_int("inf", 7) == 7
    assert _to_int("nan", 7) == 7
    assert _parse_float(True, 3.0) == 3.0
    assert _parse_float("nan", 3.0) == 3.0
    assert _parse_int(True, 3) == 3

    class _FakeResp(io.BytesIO):
        pass

    r_http = DeltaProductResolver(rest_base_url="http://example.invalid")
    with pytest.raises(ValueError, match="https://"):
        r_http._fetch_json("http://example.invalid/v2/products")

    r_https = DeltaProductResolver()
    oversized = b"{" + b" " * (MAX_REST_RESPONSE_BYTES + 10) + b"}"
    monkeypatch.setattr("urllib.request.urlopen", lambda req, timeout=15.0: _FakeResp(oversized))
    with pytest.raises(ValueError, match="exceeded"):
        r_https._fetch_json("https://api.india.delta.exchange/v2/products")

    seen_urls: list[str] = []

    def _capture_url(req: Any, timeout: float = 15.0) -> Any:
        seen_urls.append(req.full_url)
        return _FakeResp(b'{"result": []}')

    monkeypatch.setattr("urllib.request.urlopen", _capture_url)
    r_https.fetch_history_candles("BTCUSD&extra=1", resolution="5m", lookback_sec=600)
    assert len(seen_urls) == 1
    assert "symbol=BTCUSD%26EXTRA%3D1" in seen_urls[0]

    feed = DeltaFeed(EventBus(), ws_url="wss://127.0.0.1:1")

    async def _run_and_cancel() -> None:
        task = asyncio.create_task(feed.run())
        await asyncio.sleep(0.02)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(_run_and_cancel())


def test_position_book_governor_ipc_dashboard_and_daemon_hardening(tmp_path: Path, monkeypatch: Any) -> None:
    import os
    import tomllib

    import pytest

    from dashboard.app import CSRF_HEADER, _format_toml_value
    from execution.governor import CartridgeScorecard, DuckDBGovernor

    store = DeskStore(tmp_path / "atomic_pb.db")
    pb = PositionBook(store)
    ts = now_ms()
    sig, entry_ord = _make_signal_and_order(
        strategy_id="btc_fut",
        underlying="BTC",
        instrument_key="DELTA_PERP:BTCUSD",
        price=50_000.0,
        qty=2,
        ts_ms=ts,
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.04),
    )
    btc_spec = ContractSpec(
        instrument_key="DELTA_PERP:BTCUSD",
        exchange="DELTA_INDIA",
        underlying="BTC",
        trading_symbol="BTCUSD",
        instrument_type="FUTURES",
        contract_value=1.0,
    )
    pos = pb.open_position(sig, entry_ord, spec=btc_spec)
    exit_ord = Order(
        order_id="ord_out",
        signal_id="",
        instrument_key="DELTA_PERP:BTCUSD",
        side="SELL",
        qty=2,
        price=51_000.0,
        charges=10.0,
        status="FILLED",
        ts_ms=ts + 1000,
    )

    def _fail_connect() -> Any:
        raise RuntimeError("disk full")

    store.connect = _fail_connect  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="disk full"):
        pb.close_position(pos.position_id, exit_ord, "MANUAL_EXIT")
    assert pos.position_id in {p.position_id for p in pb.all_positions()}
    assert pb._annual_vda_turnover_inr == 0.0

    plugins_dir = tmp_path / "plugins"
    plugins_dir.mkdir()
    outside = tmp_path / "outside.toml"
    outside.write_text('lifecycle_state = "PAPER"\n', encoding="utf-8")
    cards = [
        CartridgeScorecard(
            strategy_id=os.path.join("..", "outside"),
            trades=25,
            wins=5,
            losses=20,
            win_rate_pct=20.0,
            profit_factor=0.4,
            expectancy_inr=-500.0,
            net_pnl=-12_500.0,
            ex_best_net_pnl=-13_000.0,
            max_dd_inr=-16_000.0,
            avg_slippage_bps=5.0,
            drift_detected=True,
            verdict="QUARANTINE",
            reason="boundary check",
        )
    ]
    assert DuckDBGovernor().apply_lifecycle_decisions(cards, plugins_dir=plugins_dir) == []
    assert outside.read_text(encoding="utf-8") == 'lifecycle_state = "PAPER"\n'



    assert _format_toml_value(1.0) == "1.0"
    assert _format_toml_value(0.0) == "0.0"
    with pytest.raises(ValueError, match="Non-finite"):
        _format_toml_value(float("nan"))

    sample = (
        'strategy_id = "btc_fut_a"\nunderlying = "BTC"\ninstrument_type = "FUTURES"\n'
        'entry_class = "Sample"\nenabled = true\nlifecycle_state = "PAPER"\ntimeframes_sec = [300]\n'
        "[params]\nlookback = 10\nsize_mult = 1.0\n[exit_plan]\nsl_pct = 0.015\ntarget_pct = 0.036\n"
    )
    (plugins_dir / "btc_fut_a.toml").write_text(sample, encoding="utf-8")
    dash_store = DeskStore(tmp_path / "dash_sec.db")
    client = TestClient(
        create_app(dash_store, plugins_dir=plugins_dir, command_handler=lambda cmd, payload: {"status": "ok"})
    )
    import re as _re

    m_csrf = _re.search(r'<meta name="desk-token" content="([^"]+)"', client.get("/").text)
    assert m_csrf is not None
    csrf = m_csrf.group(1)
    headers = {CSRF_HEADER: csrf}

    # Orphan /toml and /params routes are pruned (404)
    assert client.post("/api/strategies/btc_fut_a/toml", json={"content": sample}, headers=headers).status_code == 404
    assert client.post("/api/strategies/btc_fut_a/params", json={"updates": {}}, headers=headers).status_code == 404
    assert tomllib.loads((plugins_dir / "btc_fut_a.toml").read_text(encoding="utf-8"))["strategy_id"] == "btc_fut_a"

    for ep in ("/api/control/halt", "/api/mirror/toggle", "/api/strategies/btc_fut_a/toggle"):
        assert (
            client.post(ep, content=b"{not-json", headers={**headers, "content-type": "application/json"}).status_code
            == 400
        )
        assert client.post(ep, json=["not", "a", "dict"], headers=headers).status_code == 400

    daemon = CryptoDeskDaemon(data_dir=tmp_path / "d_shut", cache_dir=tmp_path / "c_shut")
    cancelled: list[str] = []

    async def _cancellable(name: str, *args: Any, **kwargs: Any) -> None:
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            cancelled.append(name)
            raise

    monkeypatch.setattr(daemon, "bootstrap_universe", lambda **_kw: {})
    monkeypatch.setattr(daemon, "poll_rest_tickers_once", lambda: asyncio.sleep(0))
    monkeypatch.setattr(daemon, "warmup_history_candles", lambda **_kw: _cancellable("warmup"))
    monkeypatch.setattr(daemon.plugin_manager, "watch_loop", lambda **_kw: _cancellable("watch"))
    monkeypatch.setattr(daemon.feed, "run", lambda: _cancellable("feed"))
    monkeypatch.setattr(daemon, "rest_poll_loop", lambda **_kw: _cancellable("rest"))
    monkeypatch.setattr(daemon, "wallet_sync_loop", lambda **_kw: _cancellable("wallet"))
    monkeypatch.setattr(daemon, "time_stop_loop", lambda **_kw: _cancellable("time_stop"))
    monkeypatch.setattr(daemon, "universe_refresh_loop", lambda **_kw: _cancellable("refresh"))
    monkeypatch.setattr(daemon, "daily_digest_loop", lambda: _cancellable("digest"))
    monkeypatch.setattr(daemon, "exchange_status_loop", lambda: _cancellable("status"))

    async def _run_and_stop() -> None:
        task = asyncio.create_task(daemon.run_forever())
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(_run_and_stop())
    assert set(cancelled) == {
        "warmup",
        "watch",
        "feed",
        "rest",
        "wallet",
        "time_stop",
        "refresh",
        "digest",
        "status",
    }


def test_single_writer_engine_lock_and_db_idempotency(tmp_path: Path) -> None:
    import sqlite3

    from core.models import Order

    data_dir = tmp_path / "lock_data"
    cache_dir = tmp_path / "lock_cache"
    d1 = CryptoDeskDaemon(data_dir=data_dir, cache_dir=cache_dir)
    d2 = CryptoDeskDaemon(data_dir=data_dir, cache_dir=cache_dir)

    d1.acquire_engine_lock()
    try:
        with pytest.raises(RuntimeError):
            d2.acquire_engine_lock()
    finally:
        d1.release_engine_lock()

    # Now d2 can acquire after d1 released
    d2.acquire_engine_lock()
    d2.release_engine_lock()

    # DB uniqueness enforces at most one open position per strategy and unique order idempotency_key
    ts = now_ms()
    spec = d1.resolver.resolve_perpetual("BTC")
    sig = Signal(
        signal_id="s_idem_1",
        strategy_id="btc_fut_inside_bar_4h",
        instrument_key=spec.instrument_key,
        side="BUY",
        qty=1,
        ref_price=50_000.0,
        ts_ms=ts,
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.04),
        underlying="BTC",
        direction="BULL",
        instrument_type="FUTURES",
    )
    ord1 = Order(
        order_id="ord_idem_1",
        signal_id="s_idem_1",
        instrument_key=spec.instrument_key,
        side="BUY",
        qty=1,
        price=50_000.0,
        charges=10.0,
        status="FILLED",
        ts_ms=ts,
    )
    idem_key = d1._signal_idempotency_key(sig)
    d1.position_book.open_position(sig, ord1, spec=spec, idempotency_key=idem_key)

    ord2 = Order(
        order_id="ord_idem_2",
        signal_id="s_idem_2",
        instrument_key=spec.instrument_key,
        side="BUY",
        qty=1,
        price=50_000.0,
        charges=10.0,
        status="FILLED",
        ts_ms=ts + 1,
    )
    with pytest.raises(sqlite3.IntegrityError):
        d1.position_book.open_position(sig, ord2, spec=spec, idempotency_key=idem_key)


def test_sizing_notional_cap_clamp_and_shadow_isolation(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(
        settings=Settings(paper_capital_pool=50_000.0, shadow_capital_pool=50_000.0),
        data_dir=tmp_path / "sz_data",
        cache_dir=tmp_path / "sz_cache",
        plugins_dir=ROOT_DIR / "strategy" / "plugins",
    )
    daemon.bootstrap_universe(fetch_live_products=False)

    btc_spec = ContractSpec(
        instrument_key="DELTA_PERP:BTCUSD",
        exchange="DELTA_INDIA",
        underlying="BTC",
        trading_symbol="BTCUSD",
        instrument_type="FUTURES",
        contract_value=0.001,
        position_size_limit=100,
    )
    tight_ep = ExitPlan(sl_pct=0.0055, target_pct=0.014)
    ts = now_ms()
    sig_full = Signal(
        "s_cap_1",
        "btc_fut_trend_breakout_sh_v1",
        btc_spec.instrument_key,
        "SELL",
        1,
        47_000.0,
        ts,
        meta={"size_mult": "1.0"},
        exit_plan=tight_ep,
        underlying="BTC",
        direction="BEAR",
    )
    sig_half = Signal(
        "s_cap_half",
        "btc_fut_trend_breakout_sh_v1",
        btc_spec.instrument_key,
        "SELL",
        1,
        47_000.0,
        ts,
        meta={"size_mult": "0.5"},
        exit_plan=tight_ep,
        underlying="BTC",
        direction="BEAR",
    )
    sig_over = Signal(
        "s_cap_over",
        "btc_fut_trend_breakout_sh_v1",
        btc_spec.instrument_key,
        "SELL",
        1,
        47_000.0,
        ts,
        meta={"size_mult": "2.0"},
        exit_plan=tight_ep,
        underlying="BTC",
        direction="BEAR",
    )

    q_full = daemon._size_signal_for_capital(sig_full, btc_spec, is_shadow=True).qty
    q_half = daemon._size_signal_for_capital(sig_half, btc_spec, is_shadow=True).qty
    q_over = daemon._size_signal_for_capital(sig_over, btc_spec, is_shadow=True).qty

    # 3.0x notional cap on ₹50,000 = ₹150,000 -> at $47,000 (₹3,995/lot), max 37 lots
    assert q_full == 37
    assert q_half == 18
    assert q_over <= q_full

    # Saturate MAIN position_book margin; SHADOW sizing must stay isolated and unaffected
    main_sig = Signal(
        "s_main_lock",
        "btc_fut_inside_bar_4h",
        btc_spec.instrument_key,
        "BUY",
        230,
        47_000.0,
        ts,
        exit_plan=ExitPlan(sl_pct=0.025, target_pct=0.06),
        underlying="BTC",
        direction="BULL",
    )
    main_ord = Order(
        order_id="ord_main_lock",
        signal_id="s_main_lock",
        instrument_key=btc_spec.instrument_key,
        side="BUY",
        qty=230,
        price=47_000.0,
        charges=10.0,
        status="FILLED",
        ts_ms=ts,
    )
    daemon.position_book.open_position(main_sig, main_ord, spec=btc_spec)
    q_shadow_after_main_full = daemon._size_signal_for_capital(sig_full, btc_spec, is_shadow=True).qty
    assert q_shadow_after_main_full == q_full


def test_blocker_triage_soft_scaling_and_option_direction(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(
        settings=Settings(paper_lenient_mode=False),
        data_dir=tmp_path / "blk_data",
        cache_dir=tmp_path / "blk_cache",
        plugins_dir=ROOT_DIR / "strategy" / "plugins",
    )
    daemon.bootstrap_universe(fetch_live_products=False)
    daemon._last_data_ts_ms = now_ms()
    ts = now_ms()

    daemon._regime_1h["BTC"] = {"trend": "BEAR", "ema_gap_pct": -0.0028, "atr_pct": 0.004, "ts_ms": ts}
    daemon._regime_1h["ETH"] = {"trend": "BEAR", "ema_gap_pct": -0.0010, "atr_pct": 0.004, "ts_ms": ts}

    eth_spec = daemon.resolver.resolve_perpetual("ETH")
    daemon._books[eth_spec.instrument_key] = BookSnapshot(
        instrument_key=eth_spec.instrument_key,
        bid_prices=(1450.0,),
        bid_qtys=(500,),
        ask_prices=(1450.5,),
        ask_qtys=(500,),
        ts_ms=ts,
    )

    # Mild counter-trend (-0.28% BTC gap, -0.10% ETH gap) soft-scales 0.5x x 0.5x instead of blocking
    sig_soft = Signal(
        "s_soft_1",
        "eth_fut_inside_bar_4h",
        eth_spec.instrument_key,
        "BUY",
        1,
        1450.25,
        ts,
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.05, max_spread_bps=15.0, min_top_book_qty=100),
        underlying="ETH",
        direction="BULL",
        instrument_type="FUTURES",
    )
    pos_soft, reason_soft = daemon._process_signal(sig_soft)
    assert pos_soft is not None and reason_soft == "OK"

    # Opposite-direction ETH option allowed while same-direction is still blocked
    opt_ce = ContractSpec(
        instrument_key="DELTA_OPT:C-ETH-1460-141226",
        exchange="DELTA_INDIA",
        underlying="ETH",
        trading_symbol="C-ETH-1460-141226",
        instrument_type="OPTIONS",
        contract_value=0.01,
        maker_fee_rate=0.0001,
        taker_fee_rate=0.0001,
    )
    opt_pe = ContractSpec(
        instrument_key="DELTA_OPT:P-ETH-1460-141226",
        exchange="DELTA_INDIA",
        underlying="ETH",
        trading_symbol="P-ETH-1460-141226",
        instrument_type="OPTIONS",
        contract_value=0.01,
        maker_fee_rate=0.0001,
        taker_fee_rate=0.0001,
    )
    daemon.resolver._specs_by_key[opt_ce.instrument_key] = opt_ce
    daemon.resolver._specs_by_key[opt_pe.instrument_key] = opt_pe
    open_opt_sig = Signal(
        "s_opt_long",
        "eth_opt_momentum",
        opt_ce.instrument_key,
        "BUY",
        10,
        25.0,
        ts,
        exit_plan=ExitPlan(sl_pct=0.29, target_pct=0.61),
        underlying="ETH",
        direction="BULL",
        instrument_type="OPTIONS",
    )
    open_opt_ord = Order(
        order_id="ord_opt_l",
        signal_id="s_opt_long",
        instrument_key=opt_ce.instrument_key,
        side="BUY",
        qty=10,
        price=25.0,
        charges=5.0,
        status="FILLED",
        ts_ms=ts,
    )
    daemon.position_book.open_position(open_opt_sig, open_opt_ord, spec=opt_ce)

    opp_dir_sig = Signal(
        "s_opt_short",
        "eth_opt_iron_condor_24h",
        opt_ce.instrument_key,
        "SELL",
        10,
        25.0,
        ts + 1000,
        meta={"order_type": "MAKER"},
        exit_plan=ExitPlan(sl_pct=0.35, target_pct=0.735),
        underlying="ETH",
        direction="BEAR",
        instrument_type="OPTIONS",
    )
    blk_opp, _, _ = daemon._check_strategy_filters(opp_dir_sig, opt_ce)
    assert blk_opp is None

    same_dir_sig = Signal(
        "s_opt_same",
        "eth_opt_iron_condor_24h",
        opt_pe.instrument_key,
        "SELL",
        10,
        25.0,
        ts + 2000,
        meta={"order_type": "MAKER"},
        exit_plan=ExitPlan(sl_pct=0.35, target_pct=0.735),
        underlying="ETH",
        direction="BULL",
        instrument_type="OPTIONS",
    )
    blk_same, _, _ = daemon._check_strategy_filters(same_dir_sig, opt_pe)
    assert blk_same == "OPT_UNDERLYING_ALREADY_OPEN"

    # Cheap BTC option with >3.5% RT fee-to-premium is caught by recalibrated OPT_FEE_DRAG_TOO_HIGH
    btc_opt = ContractSpec(
        instrument_key="DELTA_OPT:C-BTC-48000-141226",
        exchange="DELTA_INDIA",
        underlying="BTC",
        trading_symbol="C-BTC-48000-141226",
        instrument_type="OPTIONS",
        contract_value=0.001,
        maker_fee_rate=0.0001,
        taker_fee_rate=0.0001,
    )
    daemon._last_ticks["DELTA_PERP:BTCUSD"] = Tick(
        instrument_key="DELTA_PERP:BTCUSD", ltp=48_000.0, spot_price=48_000.0, ts_ms=ts
    )
    cheap_opt_sig = Signal(
        "s_cheap_opt",
        "btc_opt_gamma_squeeze",
        btc_opt.instrument_key,
        "BUY",
        100,
        195.0,
        ts,
        exit_plan=ExitPlan(sl_pct=0.35, target_pct=0.735),
        underlying="BTC",
        direction="BULL",
        instrument_type="OPTIONS",
    )
    blk_fee, _, _ = daemon._check_strategy_filters(cheap_opt_sig, btc_opt)
    assert blk_fee is not None and blk_fee.startswith("OPT_FEE_DRAG_TOO_HIGH:")
