from unittest.mock import Mock

import pytest

from config import Settings
from core.clock import now_ms
from core.models import Signal, Tick
from daemon import CryptoDeskDaemon
from strategy.thesis_arbitrator import ArbitrationCandidate, arbitrate_bar_candidates


@pytest.fixture
def desk(tmp_path):
    return CryptoDeskDaemon(
        settings=Settings(paper_allocation_trial=True), data_dir=tmp_path, cache_dir=tmp_path / "cache"
    )


def test_budget_and_isolation(desk, monkeypatch):
    size = desk._compute_sizing_limits
    assert size(1, 10, sl_pct=0.008, trial=True) == (176, 176)
    assert size(1, 10, sl_pct=0.008, trial=True, position_book=desk.shadow_book)[1] == 176
    assert size(1, 10, sl_pct=0.02, trial=True) == (88, 176)
    monkeypatch.setattr(
        desk.position_book,
        "all_positions",
        lambda: [Mock(initial_margin_pct=0.05, maintenance_margin_pct=0.005, exit_plan=None)],
    )
    monkeypatch.setattr(desk.risk_gate, "estimate_margin_inr", lambda **_kw: 0)
    monkeypatch.setattr(desk.risk_gate, "position_risk_at_stop_inr", lambda p: 3999)
    # Default uncapped open-risk (0.0) does not block paper trades when only open risk is high
    assert size(1, 10, sl_pct=0.008, trial=True) == (176, 176)
    # Explicit opt-in 80% open-risk cap still enforces remaining-risk clamp in trial mode
    monkeypatch.setattr(desk.risk_gate, "max_open_risk_pct_of_daily_sl", 0.80)
    assert size(1, 10, sl_pct=0.008, trial=True) == (0, 0)


def test_btc_divergence(desk):
    sig = Signal("s", "sol_fut_trend_breakout", "key", "BUY", 11, 100, now_ms(), underlying="SOL")
    desk._regime_1h.update(BTC={"ema_gap_pct": -0.005}, SOL={"ema_gap_pct": 0.003, "atr_pct": 0.004})
    assert desk._evaluate_regime_gate(sig)[0] == "BTC_1H_BEAR_BLOCK"
    block, scale, tag = desk._evaluate_regime_gate(sig, trial=True)
    assert block is None and scale == 0.25
    assert desk._apply_soft_scale(sig, scale, tag).qty == 2
    desk._regime_1h["BTC"]["ema_gap_pct"] = -0.009
    assert desk._evaluate_regime_gate(sig, trial=True)[0] == "BTC_1H_BEAR_BLOCK"


def test_flip_deferral():
    cand = ArbitrationCandidate("a", "SOL", "FUTURES", "trend", "BUY")
    args = ([cand], [dict(strategy_id="b", underlying="SOL", side="SELL")], {}, {}, now_ms())
    assert arbitrate_bar_candidates(*args).rejected
    assert arbitrate_bar_candidates(*args, defer_futures_flip=True).approved == [cand]


def test_markout(desk):
    ts = now_ms()
    for side in ("BUY", "SELL"):
        sig = Signal(side, "trial", "key", side, 1, 100, ts)
        desk._record_gate_event(sig, allowed=False, reason="test", spread_bps=None, eval_ts=ts)
    for offset, px in [(899999, 99), (900000, 101), (901000, 98)]:
        desk._mark_blocked_signals(Tick("key", ts + offset, px))
    rows = desk.store.query("SELECT move_bps FROM blocked_marks ORDER BY side")
    assert [r["move_bps"] for r in rows] == pytest.approx([100, -100])
    assert not desk.shadow_store.query("SELECT * FROM blocked_marks")


@pytest.mark.parametrize("symbol,side,bps,rate", [
    ("BTC", "BUY", 4, 0.0005),
    ("DOGE", "SELL", 8, 0.0005),
    ("XAUT", "BUY", 15, 0.0001),
])
def test_futures_stop_budget_includes_execution_costs(desk, symbol, side, bps, rate):
    from core.models import ContractSpec

    spec = ContractSpec(symbol, "DELTA", symbol, symbol + "USD", taker_fee_rate=rate)
    sl = 0.02
    sign = -1 if side == "BUY" else 1
    exit_ratio = (1 + sign * sl) * (1 + sign * bps / 10000)
    loss = 10 * desk.risk_gate.usd_inr_rate * (abs(exit_ratio - 1) + (1 + exit_ratio) * rate * 1.18)
    budget = desk.risk_gate.rolling_capital * desk.settings.futures_risk_pct
    qty, limit = desk._compute_sizing_limits(1, 10, sl_pct=sl, spec=spec, side=side)
    assert qty == limit
    assert qty * loss <= budget < (qty + 1) * loss
    assert desk._compute_sizing_limits(1, 10000, sl_pct=sl, spec=spec, side=side)[0] == 0


def test_quarter_probe_without_own_alignment(desk):
    sig = Signal("s", "sol_fut_vol_squeeze", "key", "BUY", 11, 100, now_ms(), underlying="SOL")
    desk._regime_1h.update(BTC={"ema_gap_pct": -0.005}, SOL={"ema_gap_pct": 0.0})
    assert desk._evaluate_regime_gate(sig)[0] == "BTC_1H_BEAR_BLOCK"
    block, scale, tag = desk._evaluate_regime_gate(sig, trial=True)
    assert not block and "BTC_OPPOSITION_TRIAL" in tag
    assert desk._apply_soft_scale(sig, scale, tag).qty == 2
    desk._regime_1h["SOL"]["ema_gap_pct"] = -0.003
    assert desk._evaluate_regime_gate(sig, trial=True)[0] == "OWN_1H_TREND_MISMATCH"


@pytest.mark.parametrize("reason", [
    "BTC_TREND_ALIGN_BULL_BLOCK", "REGIME_VETO_FREIGHT_TRAIN:ADX=44", "ARBITRATED_OUT_BY:DOGE:other"
])
def test_trial_isolation(desk, reason, monkeypatch):
    import json

    from core.models import BookSnapshot, ExitPlan

    ts = now_ms()
    spec = desk.resolver.resolve_perpetual("DOGE")
    key = spec.instrument_key
    sig = Signal("test", "doge_fut_funding_clv_1h", key, "SELL", 5, 0.1, ts - 100,
                 underlying="DOGE", exit_plan=ExitPlan(0.02, 0.04, min_top_book_qty=10),
                 meta={"btc_gate": "BTC_TREND_ALIGN" if reason.startswith("BTC") else "AUTO"})
    desk._regime_1h.update(BTC={"ema_gap_pct": 0.005 if reason.startswith("BTC") else 0, "ts_ms": ts},
                           DOGE={"ema_gap_pct": 0, "ts_ms": ts})
    monkeypatch.setattr(desk, "_check_staged_entry_veto", lambda *_: reason if reason.startswith("REGIME") else None)
    desk._route_shadow_trial(sig, reason, ts)
    assert desk._trial_results[sig.strategy_id]["reason"] == "MISSING_FRESH_TRIAL_BOOK"
    desk._books[key] = BookSnapshot(key, ts, (0.09999,), (50000,), (0.10001,), (50000,))
    if reason.startswith("ARBITRATED"):
        desk._route_shadow_trial(sig, reason, ts)
    else:
        _, rejected = desk._process_signal(sig)
        assert rejected == reason
        assert desk._last_gate_by_strategy[sig.strategy_id]["reason"] == reason
    assert not desk.position_book.all_positions()
    assert not desk.store.query("SELECT * FROM orders")
    assert desk._trial_results[sig.strategy_id]["reason"] == "SHADOW_OK"
    pos, = desk.shadow_book.all_positions()
    assert json.loads(pos.entry_context_json)["shadow_reason"] == reason
    desk._route_shadow_trial(sig, reason, ts)
    assert len(desk.shadow_book.all_positions()) == 1
    assert desk._gate_counts["TRIAL", sig.strategy_id] == (1, 2)


def test_activity_excludes_warmup_and_unrelated_candles(desk):
    from core.models import Candle

    strategy = Mock(strategy_id="abc", perp_key="key", timeframe_sec=900)
    strategy.on_candle.return_value = None
    desk.registry.register(strategy)
    bar = Candle("key", 900, 900000, 1, 1, 1, 1)
    desk.registry.warm_candle(bar)
    desk.registry.dispatch_candle(Candle("key", 3600, 900000, 1, 1, 1, 1))
    assert "abc" not in desk.registry.candle_counts
    desk.registry.dispatch_candle(bar)
    assert desk.registry.candle_counts["abc"] == (1, 0, 900000)


def test_arbitration_trial_does_not_replace_winner(desk, monkeypatch):
    trial = Mock()
    monkeypatch.setattr(desk, "_route_shadow_trial", trial)
    ts = now_ms()
    winner = Signal("a", "btc_fut_trend_breakout_a", "key", "BUY", 10, 100, ts, underlying="BTC")
    other = Signal("b", "btc_fut_trend_breakout_b", "key", "BUY", 10, 100, ts, underlying="BTC")
    decisions = desk._arbitrate_viable_entries(
        [(winner, {}, Mock(priority_score=90)), (other, {}, Mock(priority_score=60))],
        recs={}, shadow_ids=set(), exec_ts_ms=ts, spread_bps=1.0, results=[],
    )
    assert [d[0] for d in decisions] == [winner]
    trial.assert_called_once_with(other, "ARBITRATED_OUT_BY:BTC:btc_fut_trend_breakout_a", ts)


def test_probe_cannot_flip_an_open_position(desk, monkeypatch):
    pos = Mock(underlying="SOL", instrument_type="FUTURES", direction="BEAR")
    monkeypatch.setattr(desk.position_book, "all_positions", lambda: [pos])
    sig = Signal("a", "sol_fut_vol_squeeze", "key", "BUY", 10, 100, now_ms(),
                 underlying="SOL", meta={"soft_gate": "BTC_OPPOSITION_TRIAL"})
    assert desk._evaluate_opposite_futures_flip(sig, spread_bps=1, eval_ts=now_ms())[2] == "PAPER_PROBE_NO_FLIP"
