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
    assert size(1, 10, sl_pct=0.008, trial=True) == (117, 117)
    assert size(1, 10, sl_pct=0.008, trial=True, position_book=desk.shadow_book)[1] == 88
    assert size(1, 10, sl_pct=0.02, trial=True)[1] == 58
    monkeypatch.setattr(
        desk.position_book,
        "all_positions",
        lambda: [Mock(initial_margin_pct=0.05, maintenance_margin_pct=0.005, exit_plan=None)],
    )
    monkeypatch.setattr(desk.risk_gate, "estimate_margin_inr", lambda **_kw: 0)
    monkeypatch.setattr(desk.risk_gate, "position_risk_at_stop_inr", lambda p: 3999)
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
