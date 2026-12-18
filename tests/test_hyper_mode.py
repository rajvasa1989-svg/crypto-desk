"""Hyper-Mode Phase 0–3 comprehensive regression and feature verification suite.

Covers:
  - Phase 0: Composite position uniqueness index, exit order idempotency, short-option
    margin enforcement (2.5x naked / spread-width defined risk), persistent manual risk
    state across daemon restart, stale-engine PID cmdline validation.
  - Phase 1: Maker-first passive exit fills + lower fees, 2-stage PARTIAL_TP scale-out
    with breakeven runner stop + single-fire guard, single-leg OTM option buy ban
    (|delta| < 0.35, XAUT < 0.40) and theta-aware option time-stop extension.
  - Phase 2: Session-clock regime router (Saturday/08 UTC throttle, 14/15/19/21 UTC boost),
    all 5 new microstructure cartridges + upgraded Iron Condor HYBRID_VRP_OR_SQUEEZE loading
    cleanly and emitting valid signals.
  - Phase 3: Enriched FeatureBridge microstructure features (basis_z_72h, oi_chg_4h,
    btc_rel_ret_1h, dow, is_saturday), MLMetaFilter continuous Kelly bet sizer (0.25x-2.0x),
    Segment Scorecard in core/quant_digest.py and GET /api/scorecard.
"""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from config import ROOT_DIR
from core.models import BookSnapshot, Candle, ContractSpec, ExitPlan, Signal, Tick
from core.quant_digest import build_segment_scorecard
from core.store import DeskStore
from daemon import CryptoDeskDaemon
from dashboard.app import create_app
from execution.paper_broker import PaperBroker
from execution.position_book import PositionBook
from execution.risk_gate import RiskGate
from feature_bridge import FeatureBridge
from feed.delta_resolver import DeltaProductResolver
from ml_meta_filter import MLMetaFilter
from run_desk import _is_desk_worker_pid
from strategy.base import StrategyRegistry
from strategy.loader import DynamicPluginManager
from strategy.plugins._engines import (
    FuturesClimaxSpikeFadeStrategy,
    FuturesOILeverageMomentumStrategy,
)


def _make_book(
    key: str,
    price: float,
    *,
    bid: float | None = None,
    ask: float | None = None,
    ts_ms: int = 1_797_200_000_000,
) -> BookSnapshot:
    b = bid if bid is not None else price * 0.9998
    a = ask if ask is not None else price * 1.0002
    return BookSnapshot(
        instrument_key=key,
        ts_ms=ts_ms,
        bid_prices=(b, b * 0.9995),
        bid_qtys=(500, 1000),
        ask_prices=(a, a * 1.0005),
        ask_qtys=(500, 1000),
    )


# ---------------------------------------------------------------------------
# Phase 0: Surgical Engineering Hardening
# ---------------------------------------------------------------------------


def test_p0_composite_unique_index_and_exit_idempotency(tmp_path: Path) -> None:
    store = DeskStore(tmp_path / "p0.db")
    resolver = DeltaProductResolver()
    book_mgr = PositionBook(store)
    spec = resolver.resolve_perpetual("BTC")
    broker = PaperBroker(usd_inr_rate=85.0)
    l2 = _make_book(spec.instrument_key, 90_000.0)

    # Open initial BULL position
    sig1 = Signal(
        signal_id="s1",
        strategy_id="btc_fut_trend_breakout",
        instrument_key=spec.instrument_key,
        side="BUY",
        qty=2,
        ref_price=90_000.0,
        ts_ms=1_797_200_000_000,
        exit_plan=ExitPlan(sl_pct=0.015, target_pct=0.03),
        underlying="BTC",
        direction="BULL",
        instrument_type="FUTURES",
    )
    ord1 = broker.execute_signal(sig1, spec=spec, book=l2)
    pos1 = book_mgr.open_position(sig1, ord1, spec=spec)
    assert pos1 is not None

    # Exact duplicate (strategy_id, instrument_key, direction) is blocked by composite unique index
    ord1_dup = broker.execute_signal(sig1, spec=spec, book=l2, ts_ms=1_797_200_000_500)
    with pytest.raises(sqlite3.IntegrityError):
        book_mgr.open_position(sig1, ord1_dup, spec=spec)

    # Same strategy_id with opposite direction succeeds
    sig2 = Signal(
        signal_id="s2",
        strategy_id="btc_fut_trend_breakout",
        instrument_key=spec.instrument_key,
        side="SELL",
        qty=2,
        ref_price=90_000.0,
        ts_ms=1_797_200_001_000,
        exit_plan=ExitPlan(sl_pct=0.015, target_pct=0.03),
        underlying="BTC",
        direction="BEAR",
        instrument_type="FUTURES",
    )
    ord2 = broker.execute_signal(sig2, spec=spec, book=l2)
    pos2 = book_mgr.open_position(sig2, ord2, spec=spec)
    assert pos2 is not None and len(book_mgr.all_positions()) == 2

    # Exit order records idempotency_key = f"exit:{position_id}"
    exit_ord = broker.execute_exit(
        instrument_key=pos1.instrument_key,
        side="SELL",
        qty=pos1.qty,
        ref_price=90_500.0,
        ts_ms=1_797_200_060_000,
        spec=spec,
        book=l2,
        is_maker=True,
    )
    tr = book_mgr.close_position(pos1.position_id, exit_ord, "TARGET")
    assert tr is not None
    exit_orders = store.query(
        "SELECT idempotency_key FROM orders WHERE idempotency_key = ?",
        (f"exit:{pos1.position_id}",),
    )
    assert len(exit_orders) == 1


def test_p0_short_option_margin_and_persistent_risk_state_and_pid_guard(tmp_path: Path) -> None:
    gate = RiskGate(initial_capital=50_000.0)
    # Long option BUY uses 1.0x premium notional (1000 * 100 * 0.001 * 85 = 8500)
    m_buy = gate.estimate_margin_inr(
        price=1_000.0,
        qty=100,
        contract_value=0.001,
        instrument_type="OPTIONS",
        side="BUY",
    )
    assert m_buy == pytest.approx(8_500.0)
    # Naked short option SELL enforces 2.5x margin
    m_sell_naked = gate.estimate_margin_inr(
        price=1_000.0,
        qty=100,
        contract_value=0.001,
        instrument_type="OPTIONS",
        side="SELL",
    )
    assert m_sell_naked == pytest.approx(21_250.0)
    # Defined-risk spread uses max(notional, spread_width_inr)
    m_sell_spread = gate.estimate_margin_inr(
        price=1_000.0,
        qty=100,
        contract_value=0.001,
        instrument_type="OPTIONS",
        side="SELL",
        spread_width_inr=16_000.0,
    )
    assert m_sell_spread == pytest.approx(16_000.0)

    # Oversized naked short option is blocked by MAX_CAPITAL_UTILIZATION
    sig_short_opt = Signal(
        signal_id="s_opt_short",
        strategy_id="btc_opt_iron_condor_24h",
        instrument_key="DELTA_OPT:C-BTC-95000",
        side="SELL",
        qty=250,
        ref_price=1_000.0,  # notional_inr = 21,250 -> 2.5x = 53,125 > 37,500 usable
        ts_ms=1_797_200_000_000,
        exit_plan=ExitPlan(sl_pct=0.35, target_pct=0.50),
        underlying="BTC",
        direction="BEAR",
        instrument_type="OPTIONS",
    )
    dec = gate.evaluate(sig_short_opt, open_positions=[], contract_value=0.001)
    assert dec.allowed is False and dec.reason == "NAKED_SHORT_OPTION_BLOCKED"
    # Oversized defined-risk spread is blocked by MAX_CAPITAL_UTILIZATION
    sig_spread_opt = Signal(
        signal_id="s_opt_spread_big",
        strategy_id="btc_opt_iron_condor_24h",
        instrument_key="DELTA_OPT:C-BTC-95000",
        side="SELL",
        qty=250,
        ref_price=1_000.0,
        ts_ms=1_797_200_000_000,
        exit_plan=ExitPlan(sl_pct=0.35, target_pct=0.50),
        underlying="BTC",
        direction="BEAR",
        instrument_type="OPTIONS",
        meta={"spread_width_inr": "55000.0"},
    )
    dec_spread = gate.evaluate(sig_spread_opt, open_positions=[], contract_value=0.001)
    assert dec_spread.allowed is False and (
        "MARGIN" in dec_spread.reason.upper() or "UTIL" in dec_spread.reason.upper()
    )

    # Persistent manual risk state survives daemon restart
    data_dir = tmp_path / "desk_data"
    cache_dir = tmp_path / "desk_cache"
    d1 = CryptoDeskDaemon(data_dir=data_dir, cache_dir=cache_dir, plugins_dir=ROOT_DIR / "strategy" / "plugins")
    d1.handle_command("set_halted", {"halted": True})
    d1.handle_command("pause_instrument", {"underlying": "SOL", "paused": True})

    d2 = CryptoDeskDaemon(data_dir=data_dir, cache_dir=cache_dir, plugins_dir=ROOT_DIR / "strategy" / "plugins")
    assert d2.risk_gate.halted is True
    assert "SOL" in d2.risk_gate.paused_underlyings

    # Stale PID guard never identifies init/launchd (PID 1) as a desk worker
    assert _is_desk_worker_pid(1) is False


# ---------------------------------------------------------------------------
# Phase 1: Execution Alpha — Maker Exits, Partial Scale-Out & Options Guard
# ---------------------------------------------------------------------------


def test_p1_maker_exit_partial_tp_and_theta_option_timestop(tmp_path: Path) -> None:
    store = DeskStore(tmp_path / "p1.db")
    resolver = DeltaProductResolver()
    book_mgr = PositionBook(store)
    spec = resolver.resolve_perpetual("BTC")
    broker = PaperBroker(usd_inr_rate=85.0)

    l2_entry = _make_book(spec.instrument_key, 90_000.0, bid=89_990.0, ask=90_010.0)
    sig = Signal(
        signal_id="s_part",
        strategy_id="btc_fut_trend_breakout",
        instrument_key=spec.instrument_key,
        side="BUY",
        qty=4,
        ref_price=90_000.0,
        ts_ms=1_797_200_000_000,
        exit_plan=ExitPlan(
            sl_pct=0.01,
            target_pct=0.03,
            trail_activate_pct=0.015,
            trail_step_pct=0.005,
            max_hold_min=120,
            partial_tp_r=1.5,
            partial_tp_frac=0.5,
        ),
        underlying="BTC",
        direction="BULL",
        instrument_type="FUTURES",
    )
    entry_ord = broker.execute_signal(sig, spec=spec, book=l2_entry)
    pos = book_mgr.open_position(sig, entry_ord, spec=spec)
    assert pos is not None and pos.qty == 4 and pos.partial_taken is False

    # Maker exit produces strictly lower charges than Taker exit
    import msgspec

    l2_tp = msgspec.structs.replace(
        _make_book(spec.instrument_key, 91_500.0, bid=91_490.0, ask=91_510.0), ts_ms=pos.opened_ts_ms + 10 * 60_000
    )
    maker_exit = broker.execute_exit(
        instrument_key=spec.instrument_key,
        side="SELL",
        qty=2,
        ref_price=91_500.0,
        ts_ms=pos.opened_ts_ms + 10 * 60_000,
        spec=spec,
        book=l2_tp,
        is_maker=True,
    )
    taker_exit = broker.execute_exit(
        instrument_key=spec.instrument_key,
        side="SELL",
        qty=2,
        ref_price=91_500.0,
        ts_ms=pos.opened_ts_ms + 10 * 60_000,
        spec=spec,
        book=l2_tp,
        is_maker=False,
    )
    assert maker_exit.charges < taker_exit.charges

    # Mark-to-market at +1.6R triggers PARTIAL_TP
    price_16r = pos.entry_price + 1.6 * (pos.entry_price - float(pos.stop_price or 0.0))
    exits = book_mgr.mark_to_market(spec.instrument_key, price_16r, pos.opened_ts_ms + 10 * 60_000)
    assert len(exits) == 1 and exits[0][1] == "PARTIAL_TP"

    # Partial scale-out banks 50% (2 lots), leaves 2-lot runner, moves stop above entry (BE + fee buffer)
    tr_partial = book_mgr.partial_close_position(pos.position_id, maker_exit, "PARTIAL_TP")
    assert tr_partial is not None and tr_partial.qty == 2 and tr_partial.exit_reason == "PARTIAL_TP"
    runner = next((p for p in book_mgr.all_positions() if p.position_id == pos.position_id), None)
    assert runner is not None and runner.qty == 2 and runner.partial_taken is True
    assert float(runner.stop_price or 0.0) > runner.entry_price

    # Re-marking at same price does NOT fire PARTIAL_TP a second time
    exits_again = book_mgr.mark_to_market(spec.instrument_key, price_16r, pos.opened_ts_ms + 15 * 60_000)
    assert all(r != "PARTIAL_TP" for _, r in exits_again)

    # Theta-aware option time-stop: profitable trailing option runner gets +50% max_hold_min
    opt_spec = ContractSpec(
        instrument_key="DELTA_OPT:C-BTC-90000",
        exchange="DELTA_INDIA",
        underlying="BTC",
        trading_symbol="C-BTC-90000",
        instrument_type="OPTIONS",
        option_type="CE",
        strike=90_000.0,
        contract_value=0.001,
    )
    opt_sig = Signal(
        signal_id="s_opt_theta",
        strategy_id="fixture_opt_directional",
        instrument_key=opt_spec.instrument_key,
        side="BUY",
        qty=5,
        ref_price=500.0,
        ts_ms=1_797_200_000_000,
        exit_plan=ExitPlan(
            sl_pct=0.30,
            target_pct=0.80,
            trail_activate_pct=0.20,
            trail_step_pct=0.10,
            max_hold_min=60,
        ),
        underlying="BTC",
        direction="BULL",
        instrument_type="OPTIONS",
    )
    opt_ord = broker.execute_signal(opt_sig, spec=opt_spec, book=_make_book(opt_spec.instrument_key, 500.0))
    opt_pos = book_mgr.open_position(opt_sig, opt_ord, spec=opt_spec)
    assert opt_pos is not None
    # Advance to +25% (activates trailing) at 65 min (> 60m base max_hold_min, < 90m extended)
    ex_65 = book_mgr.mark_to_market(
        opt_spec.instrument_key, opt_pos.entry_price * 1.25, opt_pos.opened_ts_ms + 65 * 60_000
    )
    assert ex_65 == []
    # At 95 min (> 90m extended), TIME_STOP fires
    ex_95 = book_mgr.mark_to_market(
        opt_spec.instrument_key, opt_pos.entry_price * 1.25, opt_pos.opened_ts_ms + 95 * 60_000
    )
    assert len(ex_95) == 1 and ex_95[0][1] == "TIME_STOP"


def test_p1_otm_option_buy_ban(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(
        data_dir=tmp_path / "d_opt",
        cache_dir=tmp_path / "c_opt",
        plugins_dir=ROOT_DIR / "strategy" / "plugins",
    )
    daemon.bootstrap_universe(fetch_live_products=False)

    btc_opt_spec = ContractSpec(
        instrument_key="DELTA_OPT:C-BTC-95000",
        exchange="DELTA_INDIA",
        underlying="BTC",
        trading_symbol="C-BTC-95000",
        instrument_type="OPTIONS",
        option_type="CE",
        strike=95_000.0,
        contract_value=0.001,
    )
    btc_opt_sig = Signal(
        signal_id="s_otm_btc",
        strategy_id="fixture_opt_directional",
        instrument_key=btc_opt_spec.instrument_key,
        side="BUY",
        qty=2,
        ref_price=300.0,
        ts_ms=1_797_200_000_000,
        exit_plan=ExitPlan(sl_pct=0.30, target_pct=0.45),
        underlying="BTC",
        direction="BULL",
        instrument_type="OPTIONS",
    )
    # BTC OTM option (|delta| = 0.25 < 0.35) -> blocked
    daemon._last_ticks[btc_opt_spec.instrument_key] = Tick(
        instrument_key=btc_opt_spec.instrument_key,
        ts_ms=1_797_200_000_000,
        ltp=300.0,
        bid=298.0,
        ask=302.0,
        delta=0.25,
        spot_price=90_000.0,
    )
    reason_otm = daemon._check_option_quality_and_fee(btc_opt_sig, btc_opt_spec)
    assert reason_otm is not None and "OPT_OTM_FRICTION_BAN" in reason_otm

    # XAUT option (|delta| = 0.36 < 0.40) -> blocked
    xaut_opt_spec = ContractSpec(
        instrument_key="DELTA_OPT:C-XAUT-3000",
        exchange="DELTA_INDIA",
        underlying="XAUT",
        trading_symbol="C-XAUT-3000",
        instrument_type="OPTIONS",
        option_type="CE",
        strike=3000.0,
        contract_value=0.01,
    )
    xaut_opt_sig = Signal(
        signal_id="s_otm_xaut",
        strategy_id="xaut_opt_momentum",
        instrument_key=xaut_opt_spec.instrument_key,
        side="BUY",
        qty=2,
        ref_price=40.0,
        ts_ms=1_797_200_000_000,
        exit_plan=ExitPlan(sl_pct=0.30, target_pct=0.45),
        underlying="XAUT",
        direction="BULL",
        instrument_type="OPTIONS",
    )
    daemon._last_ticks[xaut_opt_spec.instrument_key] = Tick(
        instrument_key=xaut_opt_spec.instrument_key,
        ts_ms=1_797_200_000_000,
        ltp=40.0,
        bid=39.8,
        ask=40.2,
        delta=0.36,
        spot_price=2950.0,
    )
    reason_xaut = daemon._check_option_quality_and_fee(xaut_opt_sig, xaut_opt_spec)
    assert reason_xaut is not None and "OPT_OTM_FRICTION_BAN" in reason_xaut

    # ATM option (|delta| = 0.48) passes delta guard
    daemon._last_ticks[btc_opt_spec.instrument_key] = Tick(
        instrument_key=btc_opt_spec.instrument_key,
        ts_ms=1_797_200_000_000,
        ltp=300.0,
        bid=299.0,
        ask=301.0,
        delta=0.48,
        spot_price=90_000.0,
    )
    reason_atm = daemon._check_option_quality_and_fee(btc_opt_sig, btc_opt_spec)
    assert reason_atm is None or "OPT_OTM_FRICTION_BAN" not in reason_atm


# ---------------------------------------------------------------------------
# Phase 2: Session-Clock Regime Router & 5 New Microstructure Engines
# ---------------------------------------------------------------------------


def test_p2_session_clock_router_and_new_cartridges() -> None:
    # Saturday 10:00 UTC -> breakout throttled to 0.5x
    sat_ts = int(datetime(2026, 12, 12, 10, 0, tzinfo=UTC).timestamp() * 1000)
    sig_bo = Signal(
        signal_id="s_bo",
        strategy_id="btc_fut_trend_breakout",
        instrument_key="DELTA_PERP:BTCUSD",
        side="BUY",
        qty=2,
        ref_price=90_000.0,
        ts_ms=sat_ts,
        exit_plan=ExitPlan(sl_pct=0.015, target_pct=0.03),
        underlying="BTC",
        direction="BULL",
        instrument_type="FUTURES",
    )
    scale_sat, tag_sat = CryptoDeskDaemon._evaluate_session_clock_gate(sig_bo, ts_ms=sat_ts)
    assert scale_sat == pytest.approx(0.50) and "SAT" in tag_sat

    # Weekday 14:00 UTC (NY Open) -> momentum boosted to 1.15x
    ny_ts = int(datetime(2026, 12, 14, 14, 0, tzinfo=UTC).timestamp() * 1000)
    scale_ny, tag_ny = CryptoDeskDaemon._evaluate_session_clock_gate(sig_bo, ts_ms=ny_ts)
    assert scale_ny == pytest.approx(1.15) and "NY" in tag_ny

    # Weekday 08:00 UTC (London revert) -> breakout throttled to 0.60x
    ldn_ts = int(datetime(2026, 12, 14, 8, 0, tzinfo=UTC).timestamp() * 1000)
    scale_ldn, _ = CryptoDeskDaemon._evaluate_session_clock_gate(sig_bo, ts_ms=ldn_ts)
    assert scale_ldn == pytest.approx(0.60)

    # All 5 new cartridges + upgraded Iron Condors load with zero errors
    pm = DynamicPluginManager(StrategyRegistry(), plugins_dir=ROOT_DIR / "strategy" / "plugins")
    pm.reconcile()
    recs = pm.records()
    expected_new = [
        "btc_fut_monday_lowvol_trap_4h",
        "sol_fut_basis_snapback_1h",
        "eth_fut_oi_leverage_momentum_4h",
        "btc_fut_liq_flush_springboard_1h",
        "sol_fut_climax_spike_fade_5m",
    ]
    for sid in expected_new:
        assert sid in recs and recs[sid].state in {"ACTIVE", "UNBOUND"} and recs[sid].error == ""
    assert recs["btc_opt_iron_condor_24h"].manifest.params.get("entry_mode") == "HYBRID_VRP_OR_SQUEEZE"
    assert recs["eth_opt_iron_condor_24h"].manifest.params.get("entry_mode") == "HYBRID_VRP_OR_SQUEEZE"

    # Synthetic trigger verification for new engines
    ep = ExitPlan(sl_pct=0.015, target_pct=0.03)
    s_oi = FuturesOILeverageMomentumStrategy(
        strategy_id="eth_fut_oi_leverage_momentum_4h",
        underlying="ETH",
        instrument_type="FUTURES",
        perp_key="DELTA_PERP:ETHUSD",
        exit_plan=ep,
        timeframe_sec=14400,
    )
    s_oi._last_funding_rate = 0.0002
    base_ts = int(datetime(2026, 12, 10, 0, 0, tzinfo=UTC).timestamp() * 1000)
    s_oi.on_candle(Candle("DELTA_PERP:ETHUSD", 14400, base_ts, 3000, 3010, 2990, 3000, 1000, oi=100_000))
    s_oi.on_candle(Candle("DELTA_PERP:ETHUSD", 14400, base_ts + 14400_000, 3000, 3015, 2995, 3005, 1000, oi=100_500))
    sig_oi = s_oi.on_candle(
        Candle("DELTA_PERP:ETHUSD", 14400, base_ts + 28800_000, 3005, 3100, 3000, 3090, 2500, oi=108_000)
    )
    assert sig_oi is not None and sig_oi.side == "BUY"

    s_climax = FuturesClimaxSpikeFadeStrategy(
        strategy_id="sol_fut_climax_spike_fade_5m",
        underlying="SOL",
        instrument_type="FUTURES",
        perp_key="DELTA_PERP:SOLUSD",
        exit_plan=ep,
        timeframe_sec=300,
    )
    px = 200.0
    for i in range(25):
        nxt = px * (1.001 if i % 2 == 0 else 0.999)
        s_climax.on_candle(
            Candle(
                "DELTA_PERP:SOLUSD", 300, base_ts + i * 300_000, px, max(px, nxt) + 0.1, min(px, nxt) - 0.1, nxt, 100
            )
        )
        px = nxt
    sig_c = s_climax.on_candle(
        Candle("DELTA_PERP:SOLUSD", 300, base_ts + 25 * 300_000, px, px * 1.03, px * 0.999, px * 1.028, 600)
    )
    assert sig_c is not None and sig_c.side == "SELL"


# ---------------------------------------------------------------------------
# Phase 3: Microstructure Features, ML Kelly Sizer & Segment Scorecard
# ---------------------------------------------------------------------------


def test_p3_feature_bridge_ml_kelly_and_segment_scorecard(tmp_path: Path) -> None:
    # 1) FeatureBridge emits basis_z_72h, oi_chg_4h, btc_rel_ret_1h, dow, is_saturday
    fb = FeatureBridge()
    fb.register_symbol("DELTA_PERP:BTCUSD", "BTC")
    fb.register_symbol("DELTA_PERP:SOLUSD", "SOL")
    base_ts = int(datetime(2026, 12, 12, 10, 0, tzinfo=UTC).timestamp() * 1000)  # Saturday
    for i in range(20):
        ts = base_ts + i * 3_600_000
        btc_c = Candle(
            "DELTA_PERP:BTCUSD",
            3600,
            ts,
            90_000 + i * 10,
            90_100 + i * 10,
            89_900 + i * 10,
            90_050 + i * 10,
            1000,
            oi=10_000 + i * 100,
        )
        sol_c = Candle(
            "DELTA_PERP:SOLUSD",
            3600,
            ts,
            200 + i * 0.5,
            201 + i * 0.5,
            199 + i * 0.5,
            200.5 + i * 0.5,
            5000,
            oi=50_000 + i * 1000,
        )
        fb.ingest_candle(btc_c, symbol="BTC")
        fb.ingest_candle(sol_c, symbol="SOL")
        fb.ingest_tick(
            Tick(
                "DELTA_PERP:SOLUSD",
                ts,
                200.5 + i * 0.5,
                mark_price=200.6 + i * 0.5,
                spot_price=200.5 + i * 0.5,
                funding_rate=0.0002,
                oi=50_000 + i * 1000,
            ),
            symbol="SOL",
        )

    feats = fb.extract_features(
        "SOL",
        side="BUY",
        as_of_ts_ms=base_ts + 20 * 3_600_000,
    )
    for k in ("basis_z_72h", "oi_chg_4h", "btc_rel_ret_1h", "dow", "is_saturday"):
        assert k in feats

    # 2) MLMetaFilter continuous Kelly-fraction size_multiplier in [0.25, 2.0] when warmed
    mf = MLMetaFilter(state_path=tmp_path / "ml_kelly.bin", use_chronos=False, min_samples_for_veto=12)
    X_rows = [
        {"basis_z_72h": 2.0 if i % 2 == 0 else -2.0, "oi_chg_4h": 0.05 if i % 2 == 0 else -0.05} for i in range(40)
    ]
    y_rows = [1 if i % 2 == 0 else 0 for i in range(40)]
    mf.fit_offline_base("SOL", X_rows, y_rows)
    sc_hi, _ = mf.score_signal(
        symbol="SOL", side="BUY", base_features={"basis_z_72h": 2.0, "oi_chg_4h": 0.05}, as_of_ts_ms=base_ts
    )
    sc_lo, _ = mf.score_signal(
        symbol="SOL", side="BUY", base_features={"basis_z_72h": -2.0, "oi_chg_4h": -0.05}, as_of_ts_ms=base_ts
    )
    assert 0.25 <= sc_lo.size_multiplier <= 2.0
    assert 0.25 <= sc_hi.size_multiplier <= 2.0
    assert sc_hi.size_multiplier >= sc_lo.size_multiplier

    # 3) Segment Scorecard in quant_digest + GET /api/scorecard
    store = DeskStore(tmp_path / "sc.db")
    store.execute(
        "INSERT INTO trades (trade_id, position_id, strategy_id, underlying, instrument_type, "
        "instrument_key, side, qty, entry_price, exit_price, gross_pnl, charges, funding_paid, "
        "net_pnl, r_multiple, mfe_pct, mae_pct, exit_reason, slippage_bps, entry_order_id, "
        "exit_order_id, opened_ts_ms, closed_ts_ms) VALUES "
        "('t1','p1','btc_fut_trend_breakout','BTC','FUTURES','DELTA_PERP:BTCUSD','BUY',2,90000,91000,200.0,20.0,-2.0,178.0,1.5,1.2,0.2,'TARGET',3.0,'o1','o2',1000,2000),"
        "('t2','p2','fixture_opt_directional','BTC','OPTIONS','DELTA_OPT:C-BTC-90000','BUY',5,300,260,-100.0,35.0,0.0,-135.0,-1.0,0.1,1.3,'STOP_LOSS',12.0,'o3','o4',1000,2000)"
    )
    sc_data = build_segment_scorecard(store)
    assert sc_data["total_trades"] == 2
    assert sc_data["by_instrument_type"]["FUTURES"]["net_pnl"] == 178.0
    assert sc_data["by_instrument_type"]["OPTIONS"]["net_pnl"] == -135.0
    assert sc_data["by_instrument_type"]["OPTIONS"]["fee_to_gross_pct"] == 35.0
    assert len(sc_data["segments"]) == 2

    app = create_app(store, plugins_dir=ROOT_DIR / "strategy" / "plugins")
    client = TestClient(app)
    # Orphan /api/scorecard route removed in UI Authority refactor; canonical slice is /api/analytics/edge
    assert client.get("/api/scorecard").status_code == 404
    edge_resp = client.get("/api/analytics/edge?dim=by_type")
    assert edge_resp.status_code == 200
    body = edge_resp.json()
    assert body["total_trades"] == 2
    by_type = {r["instrument_type"]: r for r in body["rows"]}
    assert by_type["FUTURES"]["trades"] == 1
    assert by_type["OPTIONS"]["trades"] == 1
