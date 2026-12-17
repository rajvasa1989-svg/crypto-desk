"""Comprehensive tests for upgrades ported from the reference architecture into /Users/raj/Desktop/Crypto."""

from __future__ import annotations

from pathlib import Path

from core.desk_backup import DeskBackup
from core.models import BookSnapshot, Candle, ExitPlan, Order, Position, Signal
from core.quant_decisions import build_quant_decision_report
from core.store import DeskStore
from execution.paper_brain import (
    ObservationOutcomeModel,
    PaperBrain,
    compute_bayesian_plan,
    replay_position_profit_lock,
)
from execution.position_book import PositionBook, apply_regime_profit_floor
from feature_bridge import FeatureBridge
from feed.delta_ws import parse_delta_trade_print
from feed.market_flow import FlowSnapshot, MarketFlow, compute_runner_scale_limit, resolve_decision_price
from ml_meta_filter import MLMetaFilter
from strategy.staged_trade_manager import (
    analyze_market_regime,
    compute_regime_profit_retention_ratio,
    evaluate_staged_position_management,
    score_and_filter_entry_signal,
)
from strategy.thesis_arbitrator import (
    ArbitrationCandidate,
    RecentExitContext,
    arbitrate_bar_candidates,
    check_open_thesis_conflict,
    classify_archetype_family,
)


def _sample_position(
    *,
    position_id: str = "pos_1",
    strategy_id: str = "btc_fut_trend_breakout",
    side: str = "BUY",
    qty: int = 10,
    entry_price: float = 100.0,
    stop_price: float = 98.0,
    target_price: float = 106.0,
    last_price: float = 100.0,
    high_water_price: float = 100.0,
    unrealized_pnl: float = 0.0,
    opened_ts_ms: int = 1_700_000_000_000,
) -> Position:
    return Position(
        position_id=position_id,
        strategy_id=strategy_id,
        instrument_key="DELTA_INDIA:BTCUSD",
        underlying="BTC",
        instrument_type="FUTURES",
        side=side,
        qty=qty,
        entry_price=entry_price,
        stop_price=stop_price,
        target_price=target_price,
        last_price=last_price,
        high_water_price=high_water_price,
        unrealized_pnl=unrealized_pnl,
        opened_ts_ms=opened_ts_ms,
        contract_value=0.001,
        initial_risk_inr=200.0,
        direction="BULL" if side == "BUY" else "BEAR",
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.06, trail_activate_pct=0.015, trail_step_pct=0.006),
    )


def test_desk_backup_verifies_and_prunes(tmp_path: Path) -> None:
    paper_db = tmp_path / "crypto_desk.db"
    shadow_db = tmp_path / "shadow_desk.db"
    DeskStore(paper_db)
    DeskStore(shadow_db)

    backup = DeskBackup(paper_db, shadow_db, interval_ms=60_000, keep_count=2)
    t0 = 1_700_000_000_000
    assert backup.run(now_ts_ms=t0, force=True) is True
    assert backup.run(now_ts_ms=t0 + 10_000, force=False) is False
    assert backup.run(now_ts_ms=t0 + 120_000, force=True) is True
    assert backup.run(now_ts_ms=t0 + 240_000, force=True) is True

    st = backup.status()
    assert st["backup_count"] == 2
    assert st["error"] == ""
    assert st["latest_backup"] is not None

    backup.suspend("recovery_mismatch")
    assert backup.run(now_ts_ms=t0 + 360_000, force=True) is False
    backup.resume()
    assert backup.status()["suspended"] is False


def test_quant_decisions_aggregates_partials_and_enforces_25_trade_floor() -> None:
    manifests = [
        {
            "strategy_id": "eth_fut_trend_breakout",
            "underlying": "ETH",
            "instrument_type": "FUTURES",
            "lifecycle_state": "PAPER",
            "enabled": True,
        },
        {
            "strategy_id": "btc_fut_trend_breakout",
            "underlying": "BTC",
            "instrument_type": "FUTURES",
            "lifecycle_state": "PAPER",
            "enabled": True,
        },
    ]
    paper_trades = []
    # 10 trades for strat A -> must stay COLLECTING (< 25)
    for i in range(10):
        paper_trades.append(
            {
                "position_id": f"p_small_{i}",
                "strategy_id": "eth_fut_trend_breakout",
                "underlying": "ETH",
                "instrument_type": "FUTURES",
                "net_pnl": 100.0,
                "charges": 10.0,
                "exit_reason": "TRAIL_SL",
                "opened_ts_ms": 1_700_000_000_000 + i * 60_000,
                "closed_ts_ms": 1_700_000_030_000 + i * 60_000,
            }
        )
    # 26 positions for strat B with partial + final legs -> must aggregate to 26 (not 52) and KEEP_SCALE
    for i in range(26):
        paper_trades.append(
            {
                "position_id": f"p_big_{i}:partial",
                "strategy_id": "btc_fut_trend_breakout",
                "underlying": "BTC",
                "instrument_type": "FUTURES",
                "net_pnl": 60.0,
                "charges": 5.0,
                "exit_reason": "PARTIAL_TP",
                "opened_ts_ms": 1_700_000_000_000 + i * 60_000,
                "closed_ts_ms": 1_700_000_015_000 + i * 60_000,
            }
        )
        paper_trades.append(
            {
                "position_id": f"p_big_{i}",
                "strategy_id": "btc_fut_trend_breakout",
                "underlying": "BTC",
                "instrument_type": "FUTURES",
                "net_pnl": 90.0 if i % 4 != 0 else -40.0,
                "charges": 5.0,
                "exit_reason": "TRAIL_SL",
                "opened_ts_ms": 1_700_000_000_000 + i * 60_000,
                "closed_ts_ms": 1_700_000_045_000 + i * 60_000,
            }
        )

    report = build_quant_decision_report(
        manifests=manifests,
        paper_trades=paper_trades,
        shadow_trades=[],
        paper_positions=[],
        shadow_positions=[],
        rolling_capital_inr=50_000.0,
    )
    rows = report.get("strategies") or report.get("rows") or []
    by_id = {row["strategy_id"]: row for row in rows}
    assert by_id["eth_fut_trend_breakout"]["verdict"] == "COLLECTING"
    assert by_id["btc_fut_trend_breakout"]["trades"] == 26
    assert by_id["btc_fut_trend_breakout"]["verdict"] == "KEEP_SCALE"


def test_market_flow_midpoint_filter_and_runner_scale_limit() -> None:
    flow = MarketFlow()
    t0 = 1_700_000_000_000
    # Prior 5-minute window: 12 prints covering buckets [cutoff-60 .. cutoff-31] including [cutoff-33 .. cutoff-31]
    for i in range(12):
        ts = t0 + i * 25_000
        flow.record_oi(ts, 10_000.0)
        flow.record_trade(ts, 100.0, 10.0, "maker", exchange_ms=ts)
    flow.record_oi(t0 + 305_000, 10_000.0)
    flow.record_trade(t0 + 305_000, 100.0, 10.0, "maker", exchange_ms=t0 + 305_000)
    # Recent 5-minute window: 15 aggressive buy prints covering [cutoff-30 .. cutoff-1]
    for i in range(15):
        ts = t0 + 330_000 + i * 19_000
        flow.record_oi(ts, 10_200.0)
        flow.record_trade(ts, 101.0, 25.0, "taker", exchange_ms=ts)

    now_ts = t0 + 625_000
    flow.record_oi(now_ts - 10_000, 10_250.0)
    flow.record_trade(now_ts - 10_000, 101.5, 25.0, "taker", exchange_ms=now_ts - 10_000)
    snap = flow.snapshot(now_ts)
    assert snap.ready is True
    assert snap.signal == "BUY"
    assert snap.ratio is not None and snap.ratio >= 1.25

    book = BookSnapshot(
        instrument_key="DELTA_INDIA:BTCUSD",
        ts_ms=now_ts - 500,
        bid_prices=(100.0,),
        bid_qtys=(200,),
        ask_prices=(100.05,),
        ask_qtys=(200,),
    )
    used, conflict = resolve_decision_price(105.0, book, tick_size=0.05, now_ts_ms=now_ts)
    assert conflict == 105.0
    assert abs(used - 100.0) <= 0.1

    used_ok, conflict_ok = resolve_decision_price(100.02, book, tick_size=0.05, now_ts_ms=now_ts)
    assert conflict_ok is None
    assert used_ok == 100.02

    runner = _sample_position(
        qty=20,
        entry_price=97.0,
        stop_price=99.0,
        target_price=106.0,
        last_price=100.02,
        unrealized_pnl=500.0,
    )
    add_lots = compute_runner_scale_limit(
        runner,
        book=book,
        ltp=100.02,
        flow=snap,
        now_ts_ms=now_ts,
        usd_inr_rate=85.0,
        taker_rate=0.0005,
        entry_charges_inr=1.0,
    )
    assert 0 <= add_lots <= 4


def test_paper_brain_bayesian_plan_replay_and_pause(tmp_path: Path) -> None:
    store = DeskStore(tmp_path / "brain.db")
    brain = PaperBrain(store, usd_inr_rate=85.0)

    assert brain.enabled is True
    brain.set_enabled(False, ts_ms=1_700_000_000_000)
    brain2 = PaperBrain(store, usd_inr_rate=85.0)
    assert brain2.enabled is False
    brain2.set_enabled(True, ts_ms=1_700_000_001_000)

    obs = ObservationOutcomeModel()
    fc = obs.predict(
        side="BUY",
        entry_price=100.0,
        stop_price=98.0,
        target_price=106.0,
        spread_bps=4.0,
        atr=1.5,
        flow=FlowSnapshot(
            volume=500.0, ratio=1.8, move=0.003, oi_change=0.004, imbalance=0.5, trades=20, ready=True, signal="BUY"
        ),
    )
    assert len(fc["inputs"]) == 12
    obs.observe(fc, 120.0)
    assert obs.summary()["trained"] == 1
    assert obs.summary()["brier"] is not None

    losing_hist = [{"id": f"p{i}", "net": -50.0, "qty": 1} for i in range(10)]
    losing_trials = [{"id": f"p{i}", "clean": True, "baseline": True, "delta_r": 0.0} for i in range(10)]
    plan = compute_bayesian_plan(losing_hist, losing_trials)
    assert plan.factor in {0.8, 0.9}

    t0 = 1_700_000_000_000
    entry = {
        "p": {
            "position_id": "p_rep",
            "instrument_key": "DELTA_INDIA:BTCUSD",
            "strategy_id": "btc_fut_trend_breakout",
            "underlying": "BTC",
            "side": "BUY",
            "qty": 10,
            "entry_price": 100.0,
            "stop_price": 98.0,
            "initial_stop_price": 98.0,
            "target_price": 106.0,
            "contract_value": 1.0,
            "opened_ts_ms": t0,
        },
        "lock": 0.0,
    }
    ticks = [
        {
            "ts": t0 + 2_000,
            "quote": t0 + 1_900,
            "mark": 103.0,
            "bid": 102.95,
            "ask": 103.05,
            "stop": 98.0,
            "target": 106.0,
            "qty": 10,
            "fees": 5.0,
            "funding": 0.0,
            "fx": 85.0,
            "action": "HOLD",
        },
        {
            "ts": t0 + 5_000,
            "quote": t0 + 4_900,
            "mark": 101.4,
            "bid": 101.35,
            "ask": 101.45,
            "stop": 98.0,
            "target": 106.0,
            "qty": 10,
            "fees": 5.0,
            "funding": 0.0,
            "fx": 85.0,
            "action": "HOLD",
        },
        {
            "ts": t0 + 8_000,
            "quote": t0 + 7_900,
            "mark": 98.0,
            "bid": 97.95,
            "ask": 98.05,
            "stop": 98.0,
            "target": 106.0,
            "qty": 10,
            "fees": 5.0,
            "funding": 0.0,
            "fx": 85.0,
            "action": "EXIT",
        },
    ]
    trial = replay_position_profit_lock(
        entry,
        ticks,
        {"id": "p_rep", "strategy": "btc_fut_trend_breakout", "net": -1700.0, "qty": 10, "closed": t0 + 8_000},
        [],
    )
    assert trial["clean"] is True
    assert trial["hit"] == t0 + 5_000
    assert trial["delta_r"] > 0.0


def test_ml_calibration_summary_and_feature_bridge_flow(tmp_path: Path) -> None:
    ml = MLMetaFilter(state_path=tmp_path / "ml.bin", veto_enabled=False)
    for i in range(6):
        ml.enqueue_pending_trade(
            trade_key=f"t{i}",
            symbol="BTC",
            features={"ret_1": 0.01},
            raw_prob=0.8 if i % 2 == 0 else 0.2,
            entry_ts_ms=1_700_000_000_000 + i * 1_000,
            horizon_ts_ms=1_700_000_000_500 + i * 1_000,
        )
        ml.resolve_trade_outcome(
            trade_key=f"t{i}",
            net_pnl_inr=100.0 if i % 2 == 0 else -100.0,
            resolved_ts_ms=1_700_000_001_000 + i * 1_000,
        )
    cal = ml.calibration_summary()
    assert cal["pooled_samples"] == 6
    assert cal["pooled_brier_edge"] is not None and cal["pooled_brier_edge"] > 0.0
    assert "BTC" in cal["per_symbol"]

    fb = FeatureBridge()
    snap = FlowSnapshot(
        volume=1000.0, ratio=2.0, move=0.004, oi_change=0.005, imbalance=0.6, trades=25, ready=True, signal="BUY"
    )
    feats = fb.extract_features("BTC", side="BUY", as_of_ts_ms=1_700_000_000_000, flow_snapshot=snap)
    assert feats["flow_ready"] == 1.0
    assert feats["flow_vol_ratio"] == 2.0
    assert feats["flow_imbalance_aligned"] == 0.6


def test_parse_delta_trade_print_ignores_snapshot() -> None:
    smap = {"BTCUSD": "DELTA_INDIA:BTCUSD"}
    snap_msg = {"type": "all_trades_snapshot", "symbol": "BTCUSD", "trades": [{"price": 65000, "size": 10}]}
    assert parse_delta_trade_print(snap_msg, smap) is None

    live_msg = {
        "type": "all_trades",
        "symbol": "BTCUSD",
        "price": "65120.5",
        "size": 12,
        "buyer_role": "taker",
        "timestamp": 1_700_000_000_000_000,
    }
    parsed = parse_delta_trade_print(live_msg, smap)
    assert parsed is not None
    assert parsed["instrument_key"] == "DELTA_INDIA:BTCUSD"
    assert parsed["side"] == "BUY"
    assert parsed["price"] == 65120.5


def test_position_book_regime_profit_floor_is_monotonic(tmp_path: Path) -> None:
    store = DeskStore(tmp_path / "pb.db")
    pb = PositionBook(store, usd_inr_rate=85.0)
    sig = Signal(
        signal_id="s1",
        strategy_id="btc_fut_trend_breakout",
        instrument_key="DELTA_INDIA:BTCUSD",
        side="BUY",
        qty=10,
        ref_price=100.0,
        ts_ms=1_700_000_000_000,
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.10),
        underlying="BTC",
        direction="BULL",
        instrument_type="FUTURES",
    )
    order = Order(
        order_id="o1",
        signal_id="s1",
        instrument_key="DELTA_INDIA:BTCUSD",
        side="BUY",
        qty=10,
        price=100.0,
        ts_ms=1_700_000_000_000,
        status="FILLED",
        charges=5.0,
    )
    from core.models import ContractSpec

    _spec = ContractSpec(
        instrument_key="DELTA_INDIA:BTCUSD",
        exchange="DELTA_INDIA",
        underlying="BTC",
        trading_symbol="BTCUSD",
        instrument_type="FUTURES",
        contract_value=0.001,
    )
    pos = pb.open_position(sig, order, spec=_spec)
    pb.mark_to_market("DELTA_INDIA:BTCUSD", 104.0, 1_700_000_010_000)
    new_stop = apply_regime_profit_floor(
        side="BUY",
        entry_price=pos.entry_price,
        current_price=104.0,
        stop_price=float(pos.stop_price or 98.0),
        initial_stop_price=98.0,
        peak_price=104.0,
        regime_name="CHOP_RANGE",
        adx=14.0,
        efficiency_ratio=0.20,
    )
    assert new_stop is not None and new_stop >= 102.0
    looser = apply_regime_profit_floor(
        side="BUY",
        entry_price=pos.entry_price,
        current_price=104.0,
        stop_price=new_stop,
        initial_stop_price=98.0,
        peak_price=104.0,
        regime_name="EXPANSION_TREND",
        adx=32.0,
        efficiency_ratio=0.55,
    )
    assert looser is None


def test_thesis_arbitrator_and_staged_trade_manager() -> None:
    assert classify_archetype_family("btc_fut_trend_breakout") == "DIRECTIONAL_TREND"
    assert classify_archetype_family("eth_opt_iron_condor_24h") == "SHORT_VOL"

    t_now = 1_700_000_600_000
    open_pos = _sample_position(strategy_id="btc_fut_trend_breakout", side="BUY")
    cand = ArbitrationCandidate(
        strategy_id="btc_opt_iron_condor_24h",
        underlying="BTC",
        instrument_type="OPTIONS",
        side="SELL",
        archetype="iron_condor",
        timeframe_sec=3600,
        confidence=0.8,
    )
    conflict = check_open_thesis_conflict(
        cand,
        [open_pos],
        {"btc_fut_trend_breakout": "trend_breakout", "btc_opt_iron_condor_24h": "iron_condor"},
        {},
        t_now,
    )
    assert conflict is not None

    recent = {
        "BTC": RecentExitContext(
            underlying="BTC",
            strategy_id="btc_fut_trend_breakout",
            side="BUY",
            family="DIRECTIONAL_TREND",
            exit_reason="STOP_LOSS",
            closed_ts_ms=t_now - 60_000,
        )
    }
    res = arbitrate_bar_candidates(
        [
            ArbitrationCandidate(
                strategy_id="btc_fut_vol_squeeze",
                underlying="BTC",
                instrument_type="FUTURES",
                side="SELL",
                archetype="vol_squeeze",
                timeframe_sec=900,
                confidence=0.85,
            )
        ],
        open_positions=[],
        archetype_by_strategy={"btc_fut_vol_squeeze": "vol_squeeze"},
        recent_exits_by_underlying=recent,
        now_ms=t_now,
    )
    assert len(res.approved) == 0
    assert len(res.rejected) == 1

    candles = [
        Candle(
            instrument_key="DELTA_INDIA:BTCUSD",
            timeframe_sec=900,
            ts_ms=1_700_000_000_000 + i * 900_000,
            open=100.0 + i * 0.4,
            high=100.8 + i * 0.4,
            low=99.7 + i * 0.4,
            close=100.5 + i * 0.4,
            volume=100 + i * 5,
        )
        for i in range(40)
    ]
    regime = analyze_market_regime(candles)
    assert regime is not None
    assert regime.regime in {"TRENDING_EXPANSION", "VOLATILITY_COMPRESSION", "CHOP_MEAN_REVERTING", "PARABOLIC_CLIMAX"}
    assert compute_regime_profit_retention_ratio(regime) == 0.40
    assert compute_regime_profit_retention_ratio(None) == 0.50

    score = score_and_filter_entry_signal(
        archetype="trend_breakout",
        side="BUY",
        underlying="BTC",
        regime=regime,
    )
    assert isinstance(score.approved, bool)

    mgmt = evaluate_staged_position_management(
        side="BUY",
        instrument_type="FUTURES",
        archetype="trend_breakout",
        entry_price=100.0,
        current_price=104.2,
        stop_price=98.0,
        initial_stop_price=98.0,
        target_price=106.0,
        peak_price=104.2,
        qty=10,
        regime=regime,
    )
    assert mgmt.action in {"HOLD", "UPDATE_STOP", "PARTIAL_EXIT", "EXIT"}


def test_iron_condor_4leg_synchronous_pricer() -> None:
    from execution.iron_condor import (
        CondorBookState,
        CondorLegQuote,
        CondorPlan,
        step_iron_condors,
    )

    hour = 3_600_000
    now = 1_700_000_000_000 - (1_700_000_000_000 % hour) + 60_000
    hour_start = (now // hour) * hour
    bars = [
        {
            "ts_ms": hour_start - (24 - i) * hour,
            "close": 100_000.0 if i == 23 else 100_000.0 + (120.0 if i % 2 == 0 else -120.0),
        }
        for i in range(24)
    ]
    exp = now + 24 * hour

    def _q(sym: str, kind: str, k: float, bid: float, ask: float, delta: float, iv: float, ts: int) -> CondorLegQuote:
        return CondorLegQuote(sym, "BTC", kind, k, 100_000.0, bid, ask, delta, iv, exp, ts, 0.001)

    quotes = [
        _q("P-BTC-96000", "P", 96_000.0, 80.0, 85.0, -0.08, 0.65, now),
        _q("P-BTC-98000", "P", 98_000.0, 320.0, 325.0, -0.22, 0.65, now + 100),
        _q("C-BTC-102000", "C", 102_000.0, 310.0, 315.0, 0.22, 0.65, now + 200),
        _q("C-BTC-104000", "C", 104_000.0, 75.0, 80.0, 0.08, 0.65, now + 300),
    ]
    plan = CondorPlan(plan_id="btc_ic_test", underlying="BTC", bars_1h=bars, bandwidth=0.05, min_vrp=1.0)
    state = step_iron_condors(
        CondorBookState(),
        quotes,
        [plan],
        now_ms=now + 400,
        fx=85.0,
        budget_inr=500_000.0,
        contract_values={"BTC": 0.001},
    )
    assert len(state.open_positions) == 1
    assert state.status["btc_ic_test"] == "Open"
    assert abs(state.open_positions[0].credit - 465.0) < 1e-6

    # Asynchronous quote (>1000 ms skew) marks unavailable instead of false exit
    async_quotes = [
        _q("P-BTC-96000", "P", 96_000.0, 10.0, 12.0, -0.05, 0.60, now + 5_000),
        _q("P-BTC-98000", "P", 98_000.0, 20.0, 25.0, -0.15, 0.60, now + 5_000),
        _q("C-BTC-102000", "C", 102_000.0, 20.0, 25.0, 0.15, 0.60, now + 5_000),
        _q("C-BTC-104000", "C", 104_000.0, 10.0, 12.0, 0.05, 0.60, now + 7_500),
    ]
    s_async = step_iron_condors(
        state,
        async_quotes,
        [plan],
        now_ms=now + 8_000,
        fx=85.0,
        budget_inr=500_000.0,
        contract_values={"BTC": 0.001},
    )
    assert len(s_async.open_positions) == 1
    assert s_async.open_positions[0].unavailable is True

    # Synchronous collapse in option prices triggers Profit target exit
    win_quotes = [
        _q("P-BTC-96000", "P", 96_000.0, 10.0, 12.0, -0.05, 0.50, now + 10_000),
        _q("P-BTC-98000", "P", 98_000.0, 30.0, 35.0, -0.12, 0.50, now + 10_100),
        _q("C-BTC-102000", "C", 102_000.0, 30.0, 35.0, 0.12, 0.50, now + 10_200),
        _q("C-BTC-104000", "C", 104_000.0, 10.0, 12.0, 0.05, 0.50, now + 10_300),
    ]
    s_win = step_iron_condors(
        state,
        win_quotes,
        [plan],
        now_ms=now + 10_500,
        fx=85.0,
        budget_inr=500_000.0,
        contract_values={"BTC": 0.001},
    )
    assert len(s_win.open_positions) == 0
    assert len(s_win.history) == 1
    assert s_win.history[0].exit_reason == "Profit target"
    assert (s_win.history[0].pnl_inr or 0.0) > 0.0


def test_daemon_thesis_arbitrator_and_staged_manager_flags(tmp_path: Path) -> None:
    from config import Settings
    from daemon import CryptoDeskDaemon

    default_daemon = CryptoDeskDaemon(
        settings=Settings(),
        data_dir=tmp_path / "d1",
        cache_dir=tmp_path / "c1",
    )
    snap_default = default_daemon.state_snapshot()
    assert snap_default["thesis_arbitrator_enabled"] is False
    assert snap_default["staged_trade_manager_enabled"] is False

    flagged_daemon = CryptoDeskDaemon(
        settings=Settings(use_thesis_arbitrator=True, use_staged_trade_manager=True),
        data_dir=tmp_path / "d2",
        cache_dir=tmp_path / "c2",
    )
    snap_flagged = flagged_daemon.state_snapshot()
    assert snap_flagged["thesis_arbitrator_enabled"] is True
    assert snap_flagged["staged_trade_manager_enabled"] is True


def test_shadow_condor_daemon_loop_and_persistence(tmp_path: Path) -> None:
    from collections import deque
    from dataclasses import replace

    from config import Settings
    from daemon import CryptoDeskDaemon
    from execution.iron_condor import parse_delta_option_ticker

    hour = 3_600_000
    now = 1_700_000_000_000 - (1_700_000_000_000 % hour) + 60_000
    hour_start = (now // hour) * hour
    exp_ms = now + 24 * hour

    def _raw_row(sym: str, bid: float, ask: float, delta: float) -> dict[str, object]:
        return {
            "symbol": sym,
            "spot_price": "100000.0",
            "quotes": {"best_bid": str(bid), "best_ask": str(ask), "mark_iv": "65.0"},
            "greeks": {"delta": str(delta)},
            "settlement_time": "2023-11-15T23:00:00Z",
            "timestamp": now * 1_000,
            "contract_value": "0.001",
        }

    q1 = parse_delta_option_ticker("P-BTC-96000-151123", _raw_row("P-BTC-96000-151123", 80.0, 85.0, -0.08), now_ms=now)
    q2 = parse_delta_option_ticker(
        "P-BTC-98000-151123", _raw_row("P-BTC-98000-151123", 320.0, 325.0, -0.22), now_ms=now
    )
    q3 = parse_delta_option_ticker(
        "C-BTC-102000-151123", _raw_row("C-BTC-102000-151123", 310.0, 315.0, 0.22), now_ms=now
    )
    q4 = parse_delta_option_ticker("C-BTC-104000-151123", _raw_row("C-BTC-104000-151123", 75.0, 80.0, 0.08), now_ms=now)
    assert q1 is not None and q2 is not None and q3 is not None and q4 is not None
    quotes = [replace(q, expiry_ms=exp_ms) for q in (q1, q2, q3, q4)]

    d_dir = tmp_path / "data"
    c_dir = tmp_path / "cache"
    daemon = CryptoDeskDaemon(settings=Settings(), data_dir=d_dir, cache_dir=c_dir)
    for i in range(24):
        px = 100_000.0 if i == 23 else 100_000.0 + (120.0 if i % 2 == 0 else -120.0)
        daemon._candles_1h.setdefault("BTC", deque(maxlen=60)).append(
            Candle(
                instrument_key="DELTA_INDIA:BTCUSD",
                timeframe_sec=3600,
                ts_ms=hour_start - (24 - i) * hour,
                open=px,
                high=px + 50.0,
                low=px - 50.0,
                close=px,
                volume=100,
            )
        )

    snap = daemon.step_shadow_condors_once(quotes=quotes, now_ts_ms=now + 400)
    assert snap["open_count"] == 1
    assert snap["plan_status"]["btc_shadow_iron_condor_24h"] == "Open"

    cmd_res = daemon.handle_command("shadow_condors_status", {})
    assert cmd_res["status"] == "ok"
    assert cmd_res["open_count"] == 1

    daemon2 = CryptoDeskDaemon(settings=Settings(), data_dir=d_dir, cache_dir=c_dir)
    snap2 = daemon2.state_snapshot()["shadow_condors"]
    assert snap2["open_count"] == 1
    assert snap2["open_positions"][0]["underlying"] == "BTC"
