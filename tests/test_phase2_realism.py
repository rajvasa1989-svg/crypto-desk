"""Regression tests for Phase 2 realism: 1% VDA TDS, 8x funding-adjusted liquidation, and LaunchAgent hygiene."""

from __future__ import annotations

import json
from pathlib import Path

from config import ROOT_DIR
from core.clock import now_ms
from core.models import ExitPlan, Signal
from core.store import DeskStore
from execution.paper_broker import (
    PaperBroker,
    compute_liquidation_price,
    compute_vda_tds_inr,
)
from execution.position_book import PositionBook
from feed.delta_resolver import DeltaProductResolver


def test_vda_tds_threshold_and_rwa_exemption() -> None:
    # Below ₹10,000 annual threshold -> ₹0.0
    assert compute_vda_tds_inr(notional_inr=9_500.0, underlying="BTC", cumulative_annual_turnover_inr=0.0) == 0.0

    # Above ₹10,000 annual threshold on VDA underlying -> exact 1%
    assert compute_vda_tds_inr(notional_inr=20_000.0, underlying="BTC", cumulative_annual_turnover_inr=0.0) == 200.0
    assert compute_vda_tds_inr(notional_inr=5_000.0, underlying="ETH", cumulative_annual_turnover_inr=8_000.0) == 50.0

    # Non-VDA RWA commodities are exempt from VDA TDS
    for rwa in ("XAUT", "SLVON", "CRUDE"):
        assert (
            compute_vda_tds_inr(
                notional_inr=50_000.0,
                underlying=rwa,
                cumulative_annual_turnover_inr=50_000.0,
            )
            == 0.0
        )


def test_funding_adjusted_liquidation_price_and_mtm_trigger(tmp_path: Path) -> None:
    # 8x LONG (12.5% IM, 0.5% MM): zero funding -> liq at 0.88 * entry
    liq_base = compute_liquidation_price(
        entry_price=50_000.0,
        side="BUY",
        qty=10,
        contract_value=0.001,
        usd_inr_rate=85.0,
        funding_accrued_inr=0.0,
    )
    assert abs(liq_base - 44_000.0) < 0.01

    # Negative funding drains isolated margin and pulls LONG liquidation closer to entry
    liq_drained = compute_liquidation_price(
        entry_price=50_000.0,
        side="BUY",
        qty=10,
        contract_value=0.001,
        usd_inr_rate=85.0,
        funding_accrued_inr=-850.0,  # $10 drained on 0.01 BTC => +$1,000 closer to entry
    )
    assert abs(liq_drained - 45_000.0) < 0.01

    # PositionBook triggers LIQUIDATION on flash wick through funding-adjusted liq price
    store = DeskStore(tmp_path / "liq.db")
    broker = PaperBroker(usd_inr_rate=85.0)
    book = PositionBook(store, usd_inr_rate=85.0)
    spec = DeltaProductResolver().resolve_perpetual("BTC")
    t0 = now_ms()
    sig = Signal(
        signal_id="s_liq",
        strategy_id="btc_fut_trend_breakout",
        instrument_key=spec.instrument_key,
        side="BUY",
        qty=10,
        ref_price=50_000.0,
        ts_ms=t0,
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.05),
        underlying="BTC",
        direction="BULL",
        instrument_type="FUTURES",
    )
    order = broker.execute_signal(sig, spec=spec, ts_ms=t0)
    pos = book.open_position(sig, order, spec=spec)

    # Verify to_dicts exposes liquidation_price and liq_distance_pct for FUTURES
    d = book.to_dicts()[0]
    assert d["liquidation_price"] is not None and d["liquidation_price"] < pos.entry_price
    assert d["liq_distance_pct"] is not None and d["liq_distance_pct"] > 0.0

    # Flash wick below liq price triggers LIQUIDATION (not STOP_LOSS)
    exits = book.mark_to_market(spec.instrument_key, d["liquidation_price"] - 10.0, t0 + 60_000)
    assert len(exits) == 1 and exits[0][1] == "LIQUIDATION"

    # Closing position records vda_tds_stress_inr in exit_context_json without distorting exchange charges
    exit_ord = broker.execute_exit(
        instrument_key=pos.instrument_key,
        side=pos.side,
        qty=pos.qty,
        ref_price=d["liquidation_price"] - 10.0,
        ts_ms=t0 + 60_000,
        spec=spec,
    )
    tr = book.close_position(pos.position_id, exit_ord, "LIQUIDATION")
    assert tr is not None
    ex_ctx = json.loads(tr.exit_context_json)
    assert ex_ctx["vda_tds_stress_inr"] > 0.0


def test_launchagents_consolidated_no_duplicate_split_plists() -> None:
    la_dir = ROOT_DIR / "launchagents"
    desk_plist = la_dir / "com.raj.crypto-v2.desk.plist"
    assert desk_plist.is_file()
    assert "<key>ThrottleInterval</key>" in desk_plist.read_text(encoding="utf-8")
    assert not (la_dir / "com.raj.crypto-v2.engine.plist").exists()
    assert not (la_dir / "com.raj.crypto-v2.dashboard.plist").exists()
    assert not (la_dir / "archive").exists()
    assert not (ROOT_DIR / "run_engine.py").exists()
    assert not (ROOT_DIR / "run_dashboard.py").exists()
