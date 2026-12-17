from __future__ import annotations

import asyncio
from collections import deque
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from core.clock import now_ms
from core.event_bus import EventBus
from core.models import BookSnapshot, Candle, ContractSpec, ExitPlan, Order, Signal, Tick
from core.store import DeskStore
from daemon import CryptoDeskDaemon
from dashboard.app import _scan_code_mtimes
from execution.paper_brain import PaperBrain, replay_position_profit_lock
from execution.paper_broker import PaperBroker, _effective_fallback_slippage_bps, sweep_orderbook
from execution.position_book import PositionBook
from feed.delta_ws import DeltaFeed, parse_delta_message
from strategy.base import BaseStrategy, StrategyRegistry
from strategy.loader import DynamicPluginManager
from strategy.plugins._engines import FuturesInsideBarBreakoutStrategy


def _spec(
    key: str = "DELTA_PERP:BTCUSD",
    underlying: str = "BTC",
    sym: str = "BTCUSD",
    itype: str = "FUTURES",
    cv: float = 0.001,
) -> ContractSpec:
    return ContractSpec(
        instrument_key=key,
        exchange="DELTA_INDIA",
        underlying=underlying,
        trading_symbol=sym,
        instrument_type=itype,
        contract_value=cv,
    )


def _sig(
    sid: str = "btc_fut_trend_breakout",
    key: str = "DELTA_PERP:BTCUSD",
    side: str = "BUY",
    qty: int = 1,
    ref_price: float = 95_000.0,
    ts_ms: int = 1_796_616_000_000,
    underlying: str = "BTC",
    itype: str = "FUTURES",
    meta: dict[str, str] | None = None,
) -> Signal:
    return Signal(
        signal_id=f"sig_{sid}_{ts_ms}",
        strategy_id=sid,
        instrument_key=key,
        side=side,
        qty=qty,
        ref_price=ref_price,
        ts_ms=ts_ms,
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.04),
        underlying=underlying,
        direction="BULL" if side == "BUY" else "BEAR",
        instrument_type=itype,
        meta=meta or {},
    )


def _book(key: str, ts_ms: int, bid: float, ask: float, qty: int = 50) -> BookSnapshot:
    return BookSnapshot(
        instrument_key=key,
        ts_ms=ts_ms,
        bid_prices=(bid,),
        bid_qtys=(qty,),
        ask_prices=(ask,),
        ask_qtys=(qty,),
    )


def test_fix17_funding_settlement_catchup_window(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    spec = daemon.resolver.resolve_perpetual("BTC")
    ts = now_ms()
    sig = _sig(key=spec.instrument_key, ref_price=95_000.0, ts_ms=ts)
    order = Order("o1", sig.signal_id, spec.instrument_key, "BUY", 10, 95_000.0, 0.0, "FILLED", ts)
    pos = daemon.position_book.open_position(sig, order, spec=spec)
    daemon._last_ticks[spec.instrument_key] = Tick(
        instrument_key=spec.instrument_key, ltp=95_000.0, funding_rate=0.001, ts_ms=ts
    )

    # Feed recovers at 08:12 UTC (missed exact :00 minute) -> catch-up window must still settle 08:00 slot
    dt_0812 = datetime(2026, 12, 16, 8, 12, tzinfo=UTC)
    daemon._check_funding_settlement(now_dt=dt_0812)
    after_first = pos.funding_accrued
    assert after_first != 0.0

    # Calling again at 08:18 UTC must NOT double-settle the same 08:00 slot
    dt_0818 = datetime(2026, 12, 16, 8, 18, tzinfo=UTC)
    daemon._check_funding_settlement(now_dt=dt_0818)
    assert pos.funding_accrued == after_first


def test_fix18_funding_slot_persisted_and_uses_current_tick_rate(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    spec = daemon.resolver.resolve_perpetual("BTC")
    ts = now_ms()
    sig = _sig(key=spec.instrument_key, ref_price=95_000.0, ts_ms=ts)
    order = Order("o1", sig.signal_id, spec.instrument_key, "BUY", 10, 95_000.0, 0.0, "FILLED", ts)
    daemon.position_book.open_position(sig, order, spec=spec)
    daemon._last_ticks[spec.instrument_key] = Tick(
        instrument_key=spec.instrument_key, ltp=95_000.0, funding_rate=0.001, ts_ms=ts
    )
    dt_0800 = datetime(2026, 12, 16, 8, 0, tzinfo=UTC)
    daemon._check_funding_settlement(now_dt=dt_0800)
    first_paid = daemon.position_book.all_positions()[0].funding_accrued
    assert first_paid != 0.0

    # Simulate daemon restart during the same 08:00 UTC window -> slot hydrated from SQLite, zero double-charge
    daemon2 = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    daemon2._last_ticks[spec.instrument_key] = Tick(
        instrument_key=spec.instrument_key, ltp=95_000.0, funding_rate=0.001, ts_ms=ts + 1000
    )
    daemon2._check_funding_settlement(now_dt=dt_0800)
    assert daemon2.position_book.all_positions()[0].funding_accrued == first_paid


def test_fix19_pending_signals_ttl_and_option_roll_drop(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    spec = daemon.resolver.resolve_perpetual("BTC")
    old_ts = 1_796_600_000_000
    exec_ts = old_ts + 3_600_000  # 1 hour later -> exceeds 15m TTL
    old_sig = _sig(key=spec.instrument_key, ts_ms=old_ts)
    daemon._pending_signals[spec.instrument_key] = [old_sig]
    book = _book(spec.instrument_key, exec_ts, 94_990.0, 95_010.0)
    res = daemon._flush_pending_signals(spec.instrument_key, exec_ts_ms=exec_ts, book=book)
    assert res == [(None, "PENDING_SIGNAL_EXPIRED")]
    assert spec.instrument_key not in daemon._pending_signals

    # Rolled option key is dropped when not in active _symbol_to_key
    opt_key = "DELTA_OPT:C-BTC-95000-151226"
    daemon._symbol_to_key = {"BTCUSD": spec.instrument_key}
    opt_sig = _sig(key=opt_key, ts_ms=exec_ts - 5_000, itype="OPTIONS")
    daemon._pending_signals[opt_key] = [opt_sig]
    opt_book = _book(opt_key, exec_ts, 200.0, 205.0, qty=20)
    res_opt = daemon._flush_pending_signals(opt_key, exec_ts_ms=exec_ts, book=opt_book)
    assert res_opt == [(None, "PENDING_OPTION_ROLLED")]


def test_fix20_flush_pending_signals_isolates_per_signal_errors(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    import dataclasses

    daemon.settings = dataclasses.replace(daemon.settings, use_thesis_arbitrator=False)
    spec = daemon.resolver.resolve_perpetual("BTC")
    ts = now_ms()
    s1 = _sig(sid="strat_crash", key=spec.instrument_key, ts_ms=ts - 2_000)
    s2 = _sig(sid="strat_ok", key=spec.instrument_key, ts_ms=ts - 1_500)
    daemon._pending_signals[spec.instrument_key] = [s1, s2]
    book = _book(spec.instrument_key, ts, 94_990.0, 95_010.0)

    processed: list[str] = []

    def fake_process(sig: Signal, **kwargs: Any) -> tuple[Any, str]:
        if sig.strategy_id == "strat_crash":
            raise RuntimeError("boom on s1")
        processed.append(sig.strategy_id)
        return None, "SIMULATED_OK"

    daemon._process_signal = fake_process  # type: ignore[method-assign]
    results = daemon._flush_pending_signals(spec.instrument_key, exec_ts_ms=ts, book=book)
    assert processed == ["strat_ok"]
    assert any(r[1].startswith("EXEC_ERROR:RuntimeError") for r in results)
    assert any(r[1] == "SIMULATED_OK" for r in results)


def test_fix21_event_bus_bounded_errors_and_candle_watermark_after_dispatch(tmp_path: Path) -> None:
    bus = EventBus(max_errors=5)
    bus.subscribe("x", lambda _: 1 / 0)
    for i in range(12):
        bus.publish("x", i)
    assert len(bus.handler_errors) == 5

    daemon = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    spec = daemon.resolver.resolve_perpetual("BTC")
    candle = Candle(spec.instrument_key, 300, 1_796_616_000_000, 95_000.0, 95_100.0, 94_900.0, 95_050.0, 100)

    def boom_dispatch(candle: Candle) -> list[Signal]:
        _ = candle
        raise RuntimeError("dispatch failure")

    daemon.registry.dispatch_candle = boom_dispatch  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="dispatch failure"):
        asyncio.run(daemon.on_candle(candle))
    assert (spec.instrument_key, 300) not in daemon._last_candle_ts


def test_fix22_strategy_registry_isolates_crashing_plugin() -> None:
    class _BrokenStrat(BaseStrategy):
        strategy_id = "broken_strat"

        def on_candle(self, candle: Candle) -> Signal | None:
            raise ValueError("broken plugin")

    class _GoodStrat(BaseStrategy):
        strategy_id = "good_strat"

        def on_candle(self, candle: Candle) -> Signal | None:
            return _sig(sid="good_strat", key=candle.instrument_key, ts_ms=candle.ts_ms)

    reg = StrategyRegistry()
    reg.register(_BrokenStrat("broken_strat"))
    reg.register(_GoodStrat("good_strat"))
    c = Candle("DELTA_PERP:BTCUSD", 300, 1_796_616_000_000, 100.0, 101.0, 99.0, 100.5, 10)
    out = reg.dispatch_candle(c)
    assert len(out) == 1 and out[0].strategy_id == "good_strat"
    assert len(reg.dispatch_errors) == 1


def test_fix23_on_tick_isolates_mtm_db_failure_from_bar_builder(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    spec = daemon.resolver.resolve_perpetual("BTC")
    daemon.bar_builder.set_timeframes((60,))

    def fail_mtm(*args: Any, **kwargs: Any) -> list[Any]:
        raise RuntimeError("sqlite busy")

    daemon.position_book.mark_to_market = fail_mtm  # type: ignore[method-assign]
    base = 1_796_616_000_000
    asyncio.run(daemon.on_tick(Tick(spec.instrument_key, base, 95_000.0, 1, 10)))
    asyncio.run(daemon.on_tick(Tick(spec.instrument_key, base + 65_000, 95_100.0, 1, 20)))
    # BarBuilder must still have closed the 60s bar despite MTM failure
    assert (spec.instrument_key, 60) in daemon._last_candle_ts


def test_fix24_on_book_rejects_out_of_order_older_snapshots(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    key = "DELTA_PERP:BTCUSD"
    newer = _book(key, 1_796_616_010_000, 95_000.0, 95_010.0, qty=10)
    older = _book(key, 1_796_616_005_000, 94_000.0, 94_010.0, qty=10)
    asyncio.run(daemon.on_book(newer))
    asyncio.run(daemon.on_book(older))
    assert daemon._books[key].ts_ms == newer.ts_ms
    assert daemon._books[key].bid_prices[0] == 95_000.0


def test_fix25_rest_metadata_only_poll_does_not_corrupt_bar_builder(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    spec = daemon.resolver.resolve_perpetual("BTC")
    daemon._symbol_to_key = {"BTCUSD": spec.instrument_key}
    ts = now_ms()
    daemon._last_ticks[spec.instrument_key] = Tick(spec.instrument_key, ts - 1_000, 95_000.0, 1, 100)
    daemon._market_telemetry["BTC"] = {"ltp": 95_000.0, "funding_rate": None, "oi": 0}

    on_tick_calls = 0

    async def spy_on_tick(tick: Tick) -> None:
        nonlocal on_tick_calls
        on_tick_calls += 1

    daemon.on_tick = spy_on_tick  # type: ignore[method-assign]
    daemon.resolver.fetch_live_tickers = lambda symbols=None: {  # type: ignore[method-assign]
        "BTCUSD": {
            "close": "95005.0",
            "funding_rate": "0.01",
            "oi_contracts": 12345,
            "timestamp": ts * 1000,
        }
    }
    updated = asyncio.run(daemon.poll_rest_tickers_once(metadata_only=True))
    assert updated == 1
    assert on_tick_calls == 0
    assert daemon._last_ticks[spec.instrument_key].funding_rate == pytest.approx(0.0001)
    assert daemon._market_telemetry["BTC"]["oi"] == 12345


def test_fix26_clock_skew_calibrates_instead_of_dropping_all_ticks() -> None:
    feed = DeltaFeed(EventBus())
    local_now = now_ms()
    skewed_exchange_ts = local_now - 20_000  # 20s consistent local clock ahead (outside 15s window)
    assert feed._is_fresh_exchange_ts(skewed_exchange_ts) is False
    assert feed._is_fresh_exchange_ts(skewed_exchange_ts + 50) is False
    # 3rd consistent sample calibrates _clock_offset_ms and passes
    assert feed._is_fresh_exchange_ts(skewed_exchange_ts + 100) is True
    # A genuinely stale tick (30s behind the calibrated clock) is still rejected
    assert feed._is_fresh_exchange_ts(skewed_exchange_ts - 30_000) is False


def test_fix27_stale_1h_regime_rejected(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    spec = daemon.resolver.resolve_perpetual("BTC")
    now = now_ms()
    daemon._regime_1h["BTC"] = {
        "trend": "BULL",
        "ema_gap_pct": 0.004,
        "atr_pct": 0.005,
        "ts_ms": now - 4 * 3600 * 1000,  # 4 hours stale
    }
    sig = _sig(key=spec.instrument_key, ts_ms=now)
    reason, _, _ = daemon._check_strategy_filters(sig, spec)
    assert reason == "1H_REGIME_STALE"


def test_fix28_cancel_only_blocks_entries_and_expires_when_stale(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    spec = daemon.resolver.resolve_perpetual("BTC")
    now = now_ms()
    daemon._cancel_only = ["BTCUSD"]
    daemon._status_checked_ms = now
    sig = _sig(key=spec.instrument_key, ts_ms=now)
    pos, reason = daemon._process_signal(sig, allow_mirror=False, auto_size=False, apply_smart_filters=False)
    assert pos is None and reason == "EXCHANGE_CANCEL_ONLY"

    # Once status check is >5m stale, cancel_only auto-expires
    daemon._status_checked_ms = now - 360_000
    pos2, reason2 = daemon._process_signal(sig, allow_mirror=False, auto_size=False, apply_smart_filters=False)
    assert reason2 != "EXCHANGE_CANCEL_ONLY"
    assert daemon._cancel_only == []


def test_fix29_and_fix30_hot_reload_error_disables_and_migrates_candles(tmp_path: Path) -> None:
    plugins_dir = tmp_path / "plugins"
    plugins_dir.mkdir()
    reg = StrategyRegistry()
    pm = DynamicPluginManager(reg, plugins_dir=plugins_dir)

    (plugins_dir / "demo_strat.toml").write_text(
        'strategy_id = "demo_strat"\n'
        'underlying = "BTC"\n'
        'instrument_type = "FUTURES"\n'
        'entry_class = "DemoStrat"\n'
        "enabled = true\n"
        'lifecycle_state = "PAPER"\n'
        'strike_spec = "PERP"\n'
        "timeframes_sec = [300]\n"
        "[params]\n",
        encoding="utf-8",
    )
    (plugins_dir / "demo_strat.py").write_text(
        "from collections import deque\n"
        "from strategy.base import Strategy\n"
        "class DemoStrat(Strategy):\n"
        "    strategy_id = 'demo_strat'\n"
        "    timeframe_sec = 300\n"
        "    def __init__(self, **kw):\n"
        "        self._candles = deque(maxlen=50)\n"
        "    def on_candle(self, candle):\n"
        "        self._candles.append(candle)\n"
        "        return None\n",
        encoding="utf-8",
    )
    pm.bind_underlying("BTC", perp_key="DELTA_PERP:BTCUSD")
    old_obj: Any = reg.get("demo_strat")
    assert old_obj is not None
    old_obj._candles.append(Candle("DELTA_PERP:BTCUSD", 300, 1_796_616_000_000, 1.0, 2.0, 0.5, 1.5, 10))

    # FIX-30: Hot-reload with matching timeframe migrates _candles
    (plugins_dir / "demo_strat.py").write_text(
        "from collections import deque\n"
        "from strategy.base import Strategy\n"
        "class DemoStrat(Strategy):\n"
        "    strategy_id = 'demo_strat'\n"
        "    timeframe_sec = 300\n"
        "    def __init__(self, **kw):\n"
        "        self._candles = deque(maxlen=50)\n"
        "    def on_candle(self, candle):\n"
        "        self._candles.append(candle)\n"
        "        return None\n"
        "# touched\n",
        encoding="utf-8",
    )
    pm.bind_underlying("BTC", perp_key="DELTA_PERP:BTCUSD")
    new_obj: Any = reg.get("demo_strat")
    assert new_obj is not None and new_obj is not old_obj
    assert len(new_obj._candles) == 1

    # FIX-29: Broken reload unregisters flat strategy so stale logic never keeps running
    (plugins_dir / "demo_strat.py").write_text("raise SyntaxError('broken reload')\n", encoding="utf-8")
    pm.bind_underlying("BTC", perp_key="DELTA_PERP:BTCUSD")
    assert pm.records()["demo_strat"].state == "ERROR"
    assert reg.get("demo_strat") is None


def test_fix31_dashboard_code_mtimes_scans_strategy_plugins() -> None:
    mtimes = _scan_code_mtimes(Path(__file__).resolve().parents[1])
    assert any("strategy/plugins/" in k or "strategy\\plugins\\" in k for k in mtimes)


def test_fix32_sweep_orderbook_residual_tail_scales_with_depth() -> None:
    ts = now_ms()
    thin_book = _book("DELTA_PERP:BTCUSD", ts, 99.0, 100.0, qty=10)
    px_fill_only, _ = sweep_orderbook(side="BUY", qty=10, ref_price=100.0, book=thin_book, now_ts_ms=ts)
    px_huge_tail, _ = sweep_orderbook(side="BUY", qty=100, ref_price=100.0, book=thin_book, now_ts_ms=ts)
    # 90 residual lots over 10 filled lots -> tail impact far above old flat 2 bps (100.02)
    assert px_fill_only == pytest.approx(100.0)
    assert px_huge_tail > 100.50


def test_fix33_missing_book_fallback_slippage_scales_by_instrument() -> None:
    assert _effective_fallback_slippage_bps(4.0, instrument_type="FUTURES", underlying="BTC") == 4.0
    assert _effective_fallback_slippage_bps(4.0, instrument_type="FUTURES", underlying="SOL") >= 8.0
    assert _effective_fallback_slippage_bps(4.0, instrument_type="FUTURES", underlying="XAUT") >= 15.0
    assert _effective_fallback_slippage_bps(4.0, instrument_type="OPTIONS", underlying="BTC") >= 45.0


def test_fix34_maker_requires_fresh_two_sided_book_and_applies_adverse_selection() -> None:
    broker = PaperBroker(usd_inr_rate=85.0)
    spec = _spec()
    ts = now_ms()
    sig_m = _sig(ts_ms=ts, meta={"order_type": "MAKER"})
    sig_t = _sig(ts_ms=ts, meta={"order_type": "TAKER"})

    # Missing book -> MAKER falls back to taker fees (never free maker fee without a book)
    ord_no_book_m = broker.execute_signal(sig_m, spec=spec, book=None)
    ord_no_book_t = broker.execute_signal(sig_t, spec=spec, book=None)
    assert ord_no_book_m.charges == pytest.approx(ord_no_book_t.charges)

    # Fresh two-sided book -> maker fee applies AND fill price includes adverse selection above bid
    fresh_book = _book(spec.instrument_key, ts, 94_990.0, 95_010.0)
    ord_fresh_m = broker.execute_signal(sig_m, spec=spec, book=fresh_book)
    ord_fresh_t = broker.execute_signal(sig_t, spec=spec, book=fresh_book)
    assert ord_fresh_m.charges < ord_fresh_t.charges
    assert ord_fresh_m.price > fresh_book.bid_prices[0]


def test_fix35_oversized_single_lot_returns_zero_and_skips(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    # Expensive option where 1 lot notional (500 * 1.0 * 85 = ₹42,500) >> risk budget (₹1,000 / 0.25 = ₹4,000)
    opt_spec = _spec("DELTA_OPT:C-BTC-95000-151226", "BTC", "C-BTC-95000-151226", "OPTIONS", cv=1.0)
    daemon.resolver._specs_by_key[opt_spec.instrument_key] = opt_spec
    qty, cap_lots = daemon._compute_sizing_limits(
        opt_spec.contract_value, 500.0, sl_pct=0.25, instrument_type="OPTIONS", spec=opt_spec
    )
    assert qty == 0 and cap_lots == 0

    sig = _sig(key=opt_spec.instrument_key, ref_price=500.0, itype="OPTIONS", ts_ms=now_ms())
    pos, reason = daemon._process_signal(sig, allow_mirror=False, auto_size=True, apply_smart_filters=False)
    assert pos is None and reason == "PAPER_NO_AFFORDABLE_RISK_LOT"


def test_fix36_missing_contract_spec_fails_closed(tmp_path: Path) -> None:
    store = DeskStore(tmp_path / "pb.db")
    pb = PositionBook(store)
    ts = now_ms()
    sig = _sig(ts_ms=ts)
    order = Order("o1", sig.signal_id, sig.instrument_key, "BUY", 1, 95_000.0, 0.0, "FILLED", ts)
    with pytest.raises(ValueError, match="Missing or invalid ContractSpec"):
        pb.open_position(sig, order, spec=None)

    daemon = CryptoDeskDaemon(data_dir=tmp_path / "d", cache_dir=tmp_path / "c")
    unk_sig = _sig(key="DELTA_PERP:UNKNOWNUSD", ts_ms=ts)
    pos, reason = daemon._process_signal(unk_sig, allow_mirror=False, auto_size=False, apply_smart_filters=False)
    assert pos is None and reason == "MISSING_CONTRACT_SPEC"


def test_fix37_delta_ws_uses_cumulative_volume_not_trade_size() -> None:
    sym_map = {"BTCUSD": "DELTA_PERP:BTCUSD"}
    t_size_only, _ = parse_delta_message(
        {"type": "v2/ticker", "symbol": "BTCUSD", "close": "95000", "size": 50}, sym_map
    )
    assert t_size_only is not None and t_size_only.volume == 0
    t_cum_vol, _ = parse_delta_message(
        {"type": "v2/ticker", "symbol": "BTCUSD", "close": "95000", "size": 50, "volume": 123456}, sym_map
    )
    assert t_cum_vol is not None and t_cum_vol.volume == 123456


def test_fix38_microstructure_guards_fail_closed_and_live_feed_mode(tmp_path: Path) -> None:
    strat = FuturesInsideBarBreakoutStrategy(
        strategy_id="btc_fut_inside_bar_4h",
        underlying="BTC",
        perp_key="DELTA_PERP:BTCUSD",
        timeframe_sec=14400,
        min_vol_mult=1.2,
    )
    # Missing book -> _spread_ok and _depth_ok must fail closed
    assert strat._spread_ok("DELTA_PERP:BTCUSD") is False
    assert strat._depth_ok("DELTA_PERP:BTCUSD") is False
    # Zero volume bars -> _volume_surge_ok must fail closed
    zero_bars = deque(
        [Candle("DELTA_PERP:BTCUSD", 14400, i * 14400_000, 100.0, 101.0, 99.0, 100.5, 0) for i in range(15)],
        maxlen=50,
    )
    assert strat._volume_surge_ok(zero_bars, 1.2) is False

    # Live feed mode updates directly from DeltaFeed without calling state_snapshot()
    daemon = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    now = now_ms()
    daemon.feed._connected = True
    daemon.feed._last_data_ts_ms = now
    assert daemon._compute_feed_mode(now) == "ws"


def test_fix39_paper_brain_replay_uses_cur_action_for_qty_transition() -> None:
    entry = {
        "position_id": "p1",
        "strategy_id": "btc_fut_trend_breakout",
        "instrument_key": "DELTA_PERP:BTCUSD",
        "instrument_type": "FUTURES",
        "side": "BUY",
        "qty": 4,
        "entry_price": 100.0,
        "entry_charges_inr": 1.0,
        "contract_value": 1.0,
        "usd_inr_rate": 85.0,
        "opened_ts_ms": 1000,
    }
    ticks = [
        {
            "ts_ms": 1000,
            "qty": 4,
            "used_price": 100.0,
            "bid": 99.9,
            "ask": 100.1,
            "net_pnl_inr": 0.0,
            "entry_charges_inr": 1.0,
            "action": "OPEN",
        },
        {
            "ts_ms": 2000,
            "qty": 2,
            "used_price": 102.0,
            "bid": 101.9,
            "ask": 102.1,
            "net_pnl_inr": 20.0,
            "entry_charges_inr": 0.5,
            "action": "HOLD",
        },
    ]
    outcome = {"net_pnl": 20.0, "closed_ts_ms": 3000, "exit_price": 102.0}
    res = replay_position_profit_lock(entry, ticks, outcome, [], spec=_spec(cv=1.0))
    # qty dropped 4 -> 2 on cur_action == "HOLD" (not PARTIAL_EXIT) -> replay marks skip_reason
    assert res.get("ticks") == 0


def test_fix40_paper_brain_uses_resolved_contract_spec(tmp_path: Path) -> None:
    store = DeskStore(tmp_path / "brain.db")
    store.init_schema()
    resolved_keys: list[str] = []

    def resolver(ikey: str) -> ContractSpec | None:
        resolved_keys.append(ikey)
        return _spec(key=ikey, cv=0.001)

    pb = PositionBook(store, usd_inr_rate=85.0)
    brain = PaperBrain(store, usd_inr_rate=85.0, spec_resolver=resolver)
    ts = now_ms()
    spec_btc = _spec(key="DELTA_PERP:BTCUSD", cv=0.001)
    sig = _sig(key=spec_btc.instrument_key, ref_price=95_000.0, ts_ms=ts)
    ord_in = Order("o_in", sig.signal_id, spec_btc.instrument_key, "BUY", 10, 95_000.0, 5.0, "FILLED", ts)
    pos = pb.open_position(sig, ord_in, spec=spec_btc)
    brain.record_entry(pos, plan=brain.plan(pos.strategy_id))
    b1 = _book(spec_btc.instrument_key, ts + 10_000, 95_490.0, 95_510.0)
    b0 = _book(spec_btc.instrument_key, ts, 94_990.0, 95_010.0)
    brain.record_tick(
        pos, book=b0, used_price=95_000.0, raw_conflict_ltp=None, ts_ms=ts, entry_charges=5.0, fx=85.0, action="OPEN"
    )
    brain.record_tick(
        pos,
        book=b1,
        used_price=95_500.0,
        raw_conflict_ltp=None,
        ts_ms=ts + 10_000,
        entry_charges=5.0,
        fx=85.0,
        action="HOLD",
    )
    ord_out = Order("o_out", "ex1", spec_btc.instrument_key, "SELL", 10, 95_600.0, 5.0, "FILLED", ts + 60_000)
    pb.close_position(pos.position_id, ord_out, "TARGET")
    b2 = _book(spec_btc.instrument_key, ts + 60_000, 95_590.0, 95_610.0)
    brain.record_tick(
        pos,
        book=b2,
        used_price=95_600.0,
        raw_conflict_ltp=None,
        ts_ms=ts + 60_000,
        entry_charges=5.0,
        fx=85.0,
        action="EXIT",
    )
    brain.refresh()
    assert "DELTA_PERP:BTCUSD" in resolved_keys
