"""Paper execution, risk and dashboard reconciliation."""

from __future__ import annotations

import json

import pytest

from core.clock import now_ms
from core.models import BookSnapshot, ContractSpec, ExitPlan, Order, Signal
from core.quant_decisions import position_outcomes
from daemon import CryptoDeskDaemon
from dashboard.app import _enrich_position_metrics
from strategy.staged_trade_manager import is_runner_archetype, strategy_archetype
from strategy.thesis_arbitrator import classify_archetype_family


def test_strategy_aliases_keep_real_families():
    assert strategy_archetype("btc_fut_trend_breakout_sh_tight") == "trend_breakout"
    assert strategy_archetype("eth_fut_oi_leverage_momentum_4h") == "oi_leverage_momentum"
    assert not is_runner_archetype(strategy_archetype("btc_opt_iron_condor_24h"))
    assert classify_archetype_family(strategy_archetype("sol_fut_basis_snapback_1h")) == "MEAN_REVERSION"


@pytest.mark.parametrize("side,stop,worse", [("BUY", 101, 98), ("SELL", 99, 102)])
def test_partial_settles_once_and_stop_never_loosens(tmp_path, side, stop, worse):
    desk = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    book = desk.position_book
    ts = now_ms()
    key = "DELTA_PERP:BTCUSD"
    sig = Signal("s", "trial", key, side, 10, 100, ts, exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.06))
    pos = book.open_position(
        sig,
        Order("o", "s", key, side, 10, 100, 10, "FILLED", ts),
        spec=ContractSpec(
            instrument_key=key,
            trading_symbol="BTCUSD",
            exchange="DELTA",
            instrument_type="FUTURES",
            underlying="BTC",
            contract_value=1.0,
        ),
    )
    pid = pos.position_id
    pos.unrealized_pnl = 100
    close = "SELL" if side == "BUY" else "BUY"
    leg = book.partial_close_position(pid, Order("x", "s", key, close, 4, stop, 1, "FILLED", ts + 1))
    assert leg and pos.qty == 6 and pos.unrealized_pnl == 60
    assert book.remaining_entry_charges(pid) == 6
    assert book.update_position_stops(pid, stop_price=stop, trail_active=True)
    assert not book.update_position_stops(pid, stop_price=worse, trail_active=False)
    book.hydrate()
    assert book.all_positions()[0].unrealized_pnl == 60
    assert book.all_positions()[0].stop_price == stop
    assert position_outcomes(desk.store.query("SELECT * FROM trades")) == {}
    done = book.close_position(pid, Order("y", "s", key, close, 6, 100, 1, "FILLED", ts + 2), "STOP_LOSS")
    assert done and done.net_pnl < 0
    desk._hydrate_risk_pnl()
    assert desk.risk_gate.locked_strategies(1) == []
    assert desk.risk_gate.rolling_capital == pytest.approx(desk.risk_gate.initial_capital + leg.net_pnl + done.net_pnl)


def test_margin_and_short_option_depth(tmp_path):
    desk = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    book = BookSnapshot("key", now_ms(), (2.0,), (3,), (2.1,), (100,))
    _, cap = desk._compute_sizing_limits(1, 2, instrument_type="OPTIONS", side="SELL", book=book)
    assert cap == 3
    for instrument, side in [("OPTIONS", "SELL"), ("OPTIONS", "BUY"), ("FUTURES", "BUY")]:
        expected = desk.risk_gate.estimate_margin_inr(
            price=47555,
            instrument_type=instrument,
            side=side,
            qty=17,
            contract_value=0.001,
            initial_margin_pct=0.08716,
        )
        data = _enrich_position_metrics(
            {
                "entry_price": 47555,
                "instrument_type": instrument,
                "side": side,
                "qty": 17,
                "contract_value": 0.001,
                "initial_margin_pct": 0.08716,
            },
            usd_inr_rate=desk.risk_gate.usd_inr_rate,
        )
        assert data["margin_used_inr"] == round(expected, 2)


def test_paper_context_and_ledger_separation(tmp_path):
    desk = CryptoDeskDaemon(data_dir=tmp_path, cache_dir=tmp_path / "cache")
    desk.bootstrap_universe(fetch_live_products=False)
    key = desk.resolver.resolve_perpetual("BTC").instrument_key
    ts = now_ms()
    sig = Signal(
        "s",
        "btc_fut_trend_breakout_sh_tight",
        key,
        "BUY",
        1,
        47000,
        ts,
        underlying="BTC",
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.04),
    )
    pos, reason = desk._process_signal(sig, auto_size=False, apply_smart_filters=False)
    assert pos, reason
    ctx = json.loads(pos.entry_context_json)
    assert ctx["ledger"] == "PAPER" and ctx["fill_qty"] == 1 and ctx["signal_id"] == "s"
    assert not desk.shadow_book.all_positions()
    desk._record_gate_event(sig, allowed=False, reason="TEST", spread_bps=None, eval_ts=ts, shadow=True)
    assert not desk.store.query("SELECT * FROM events WHERE topic='gate_block'")
    assert len(desk.shadow_store.query("SELECT * FROM events WHERE topic='gate_block'")) == 1


def test_missing_volume_does_not_duplicate_rest_totals():
    from core.models import Tick
    from feed.bar_builder import BarBuilder

    bars = BarBuilder(timeframes_sec=(60,))
    for i, vol in enumerate([0, 30000000, 0, 30000005, 0]):
        bars.on_tick(Tick("BTCUSD", 60000 + i * 1000, 45000, volume=vol))
    assert bars.on_tick(Tick("BTCUSD", 120000, 45000))[0].volume == 5


def test_hourly_context_uses_only_recent_preclose_samples(tmp_path):
    from core.models import Tick
    from feed.market_recorder import MarketDataRecorder

    recorder = MarketDataRecorder(tmp_path, min_snap_interval_ms=0)
    end = (now_ms() // 3600000) * 3600000
    for offset in [-130000, -20000, -1000, 0, 2000]:
        recorder.record_tick(Tick("BTCUSD", end + offset, 47000, oi=200000 + offset))
    recorder.flush()
    saved = recorder.hourly_context({"BTCUSD"}, end)
    assert len(saved) == 1 and saved["BTCUSD", end].oi == 199000
    assert not recorder.hourly_context({"BTCUSD"}, end - 1)
