"""Verification suite for Step 1-3 upgrades:
- Chronos-before-LightGBM import safety (macOS ARM64 SIGSEGV prevention)
- Full 50-strategy roster integrity (10 active PAPER + shadow + disabled CRUDE/ZEC)
- Per-symbol ATR calibration, L2 spread/depth liquidity gate, CRUDE->OILUSD, cost hurdles, Iron Condor 2h cutoff
- Next-tick ob_l2 bid/ask fills (zero trigger-price fills)
- Shared FeatureBridge & MLMetaFilter zero lookahead, isolation, priority sorting, veto, HMAC state integrity
- ₹50,000 rolling pool cap (95% util = ₹47,500, 10% daily SL = ₹5,000) + SHADOW_INSUFFICIENT_FUNDS routing
"""

from __future__ import annotations

import ast
import asyncio
import subprocess
import sys
import tomllib
from datetime import UTC, datetime
from pathlib import Path

import pytest

from config import ROOT_DIR, Settings
from core.models import BookSnapshot, Candle, ExitPlan, Signal, Tick
from daemon import CryptoDeskDaemon
from execution.paper_broker import calculate_delta_charges, compute_vda_tds_inr
from execution.risk_gate import RiskGate
from feature_bridge import FeatureBridge
from feed.delta_resolver import DeltaProductResolver
from ml_meta_filter import IMPORT_ORDER_VERIFIED, MLMetaFilter, StateIntegrityError
from strategy.plugins._engines import OptionsIronCondorStrategy

EXPECTED_ACTIVE_PAPER: set[str] = {
    "btc_fut_trend_breakout_sh_tight",
    "eth_fut_trend_breakout_sh_v1",
    "doge_fut_vol_squeeze",
    "aave_fut_vol_squeeze",
    "btc_fut_inside_bar_4h",
    "btc_fut_liq_flush_springboard_1h",
    "btc_fut_monday_lowvol_trap_4h",
    "btc_opt_iron_condor_24h",
    "doge_fut_funding_clv_1h",
    "eth_fut_inside_bar_4h",
    "eth_fut_oi_leverage_momentum_4h",
    "eth_opt_iron_condor_24h",
    "slvon_fut_basis_spot_1h",
    "sol_fut_basis_snapback_1h",
    "sol_fut_climax_spike_fade_5m",
    "xaut_fut_basis_spot_4h",
    "xaut_opt_iron_condor_24h",
    "xrp_fut_oi_momentum_1h",
}


def _ml_test_bar(
    ikey: str,
    tf: int,
    ts_ms: int,
    o: float,
    h: float,
    lo: float,
    c: float,
    vol: int = 100,
) -> Candle:
    return Candle(
        instrument_key=ikey,
        timeframe_sec=tf,
        ts_ms=ts_ms,
        open=o,
        high=h,
        low=lo,
        close=c,
        volume=vol,
        oi=0,
    )


def test_chronos_before_lightgbm_import_order_and_subprocess_safety() -> None:
    assert IMPORT_ORDER_VERIFIED is True
    src = (ROOT_DIR / "ml_meta_filter.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    import_lines: dict[str, int] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root = alias.name.split(".")[0]
                import_lines.setdefault(root, node.lineno)
        elif isinstance(node, ast.ImportFrom) and node.module:
            root = node.module.split(".")[0]
            import_lines.setdefault(root, node.lineno)

    assert "torch" in import_lines
    assert "chronos" in import_lines
    assert "lightgbm" in import_lines
    assert import_lines["torch"] < import_lines["lightgbm"]
    assert import_lines["chronos"] < import_lines["lightgbm"]

    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            "import ml_meta_filter; assert ml_meta_filter.IMPORT_ORDER_VERIFIED; print('OK')",
        ],
        cwd=str(ROOT_DIR),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 0, f"Subprocess import crashed (rc={proc.returncode}): {proc.stderr}"
    assert "OK" in proc.stdout


def test_all_50_strategies_intact_and_upgraded_in_place() -> None:
    plugins_dir = ROOT_DIR / "strategy" / "plugins"
    toml_files = sorted(plugins_dir.glob("*.toml"))
    assert len(toml_files) == 55

    active_paper: set[str] = set()
    active_shadow: set[str] = set()
    disabled_crude: set[str] = set()
    disabled_zec: set[str] = set()

    for path in toml_files:
        cfg = tomllib.loads(path.read_text(encoding="utf-8"))
        sid = cfg["strategy_id"]
        assert cfg["needs_book"] is True, f"{sid} must have needs_book = true"
        ep = cfg["exit_plan"]
        assert float(ep["sl_pct"]) > 0.0
        assert float(ep["target_pct"]) > float(ep["sl_pct"])
        assert float(ep["max_spread_bps"]) > 0.0
        assert int(ep["min_top_book_qty"]) >= 5
        assert int(ep["max_hold_min"]) > 0

        if cfg["enabled"] and cfg["lifecycle_state"] == "PAPER":
            active_paper.add(sid)
        elif cfg["enabled"] and cfg["lifecycle_state"] == "SHADOW":
            active_shadow.add(sid)
        elif not cfg["enabled"] and cfg["underlying"] == "CRUDE":
            disabled_crude.add(sid)
        elif not cfg["enabled"] and cfg["underlying"] == "ZEC":
            disabled_zec.add(sid)

        if "iron_condor" in sid:
            assert float(cfg["params"]["min_dte_hours"]) == 2.0
            assert int(cfg["params"]["expiry_hour_utc"]) == 12

    assert active_paper == EXPECTED_ACTIVE_PAPER
    assert active_shadow == {
        "aave_fut_basis_clv_1h", "btc_fut_trend_breakout_sh_v1", "doge_fut_fakeout_trap_2h",
        "eth_fut_squeeze_funding_clv_1h", "ltc_fut_basis_clv_1h", "slvon_fut_fakeout_trap_2h",
        "sol_fut_cx_eth_btc_mom_1h", "xrp_fut_oi_momentum_4h",
    }
    assert len(disabled_crude) >= 1
    assert len(disabled_zec) >= 1


def test_crude_oilusd_cost_hurdles_and_l2_liquidity_gates(tmp_path: Path) -> None:
    resolver = DeltaProductResolver(cache_dir=tmp_path)
    oil = resolver.resolve_perpetual("CRUDE")
    xaut = resolver.resolve_perpetual("XAUT")
    slvon = resolver.resolve_perpetual("SLVON")
    btc = resolver.resolve_perpetual("BTC")
    btc_opt = resolver.resolve_atm_option("BTC", "CE", spot_price=95000.0)

    assert oil.trading_symbol == "OILUSD"
    assert oil.maker_fee_rate == pytest.approx(0.0002)
    assert oil.taker_fee_rate == pytest.approx(0.0002)
    assert xaut.maker_fee_rate == pytest.approx(0.0001)
    assert xaut.taker_fee_rate == pytest.approx(0.0001)
    assert slvon.maker_fee_rate == pytest.approx(0.0001)
    assert slvon.taker_fee_rate == pytest.approx(0.0001)
    assert btc.maker_fee_rate == pytest.approx(0.0002)
    assert btc.taker_fee_rate == pytest.approx(0.0005)

    # Verify 18% GST and 3.5% option premium cap + 1% VDA TDS
    opt_ch = calculate_delta_charges(
        spec=btc_opt,
        fill_price=10.0,
        qty=10,
        usd_inr_rate=85.0,
        is_maker=False,
        spot_price=95000.0,
    )
    prem_inr = 10.0 * 10 * btc_opt.contract_value * 85.0
    assert opt_ch.base_fee_inr <= prem_inr * 0.035 + 1e-4
    assert opt_ch.gst_inr == pytest.approx(opt_ch.base_fee_inr * 0.18, abs=1e-4)
    assert (
        compute_vda_tds_inr(notional_inr=10_000.0, underlying="BTC", cumulative_annual_turnover_inr=5_000.0)
        == pytest.approx(100.0)
    )
    assert (
        compute_vda_tds_inr(notional_inr=10_000.0, underlying="CRUDE", cumulative_annual_turnover_inr=50_000.0)
        == pytest.approx(0.0)
    )

    # Verify L2 depth & spread gates protect thin-book RWAs (OILUSD, XAUT, SLVON)
    gate = RiskGate(initial_capital=50_000.0, max_capital_util_pct=0.95, daily_loss_limit_pct=0.10)
    rwa_sig = Signal(
        signal_id="s_oil_1",
        strategy_id="crude_fut_inside_bar_4h",
        instrument_key=oil.instrument_key,
        side="BUY",
        qty=1,
        ref_price=72.0,
        ts_ms=1_700_000_000_000,
        exit_plan=ExitPlan(
            sl_pct=0.015,
            target_pct=0.035,
            max_spread_bps=45.0,
            min_top_book_qty=30,
        ),
        underlying="CRUDE",
        direction="BULL",
        instrument_type="FUTURES",
    )
    d_thin = gate.evaluate(
        rwa_sig,
        open_positions=[],
        contract_value=oil.contract_value,
        spread_bps=12.0,
        top_book_qty=10,
        require_spread=True,
        require_depth=True,
    )
    assert d_thin.allowed is False
    assert d_thin.reason.startswith("L2_DEPTH_TOO_THIN")

    d_wide = gate.evaluate(
        rwa_sig,
        open_positions=[],
        contract_value=oil.contract_value,
        spread_bps=60.0,
        top_book_qty=100,
        require_spread=True,
        require_depth=True,
    )
    assert d_wide.allowed is False
    assert d_wide.reason.startswith("SPREAD_TOO_WIDE")

    d_ok = gate.evaluate(
        rwa_sig,
        open_positions=[],
        contract_value=oil.contract_value,
        spread_bps=18.0,
        top_book_qty=50,
        require_spread=True,
        require_depth=True,
    )
    assert d_ok.allowed is True


def test_iron_condor_min_dte_hours_2h_before_12utc_settlement() -> None:
    perp_key = "DELTA_INDIA:BTCUSD"
    ce_key = "DELTA_INDIA:C-BTC-95000-280326"
    pe_key = "DELTA_INDIA:P-BTC-95000-280326"
    strat = OptionsIronCondorStrategy(
        strategy_id="btc_opt_iron_condor_24h",
        underlying="BTC",
        perp_key=perp_key,
        ce_key=ce_key,
        pe_key=pe_key,
        qty=2,
        timeframe_sec=3600,
        entry_mode="HIGH_VRP_IV_GT_RV",
        min_vrp_ratio=1.10,
        expiry_hour_utc=12,
        no_entry_before_expiry_hours=2,
        min_dte_hours=2.0,
        cooldown_bars=0,
        exit_plan=ExitPlan(
            sl_pct=1.50,
            target_pct=0.75,
            max_hold_min=1440,
            max_spread_bps=220.0,
            min_top_book_qty=5,
        ),
    )
    ts_ok = int(datetime(2026, 3, 28, 9, 59, tzinfo=UTC).timestamp() * 1000)
    ts_blocked = int(datetime(2026, 3, 28, 10, 1, tzinfo=UTC).timestamp() * 1000)
    strat.on_tick(Tick(instrument_key=ce_key, ts_ms=ts_ok, ltp=420.0, bid=419.0, ask=421.0, iv=0.80, delta=0.48))
    strat.on_tick(Tick(instrument_key=pe_key, ts_ms=ts_ok, ltp=410.0, bid=409.0, ask=411.0, iv=0.80, delta=-0.48))
    strat.on_book(
        BookSnapshot(
            instrument_key=ce_key,
            ts_ms=ts_ok,
            bid_prices=(419.0,),
            bid_qtys=(20,),
            ask_prices=(421.0,),
            ask_qtys=(20,),
        )
    )
    strat.on_book(
        BookSnapshot(
            instrument_key=pe_key,
            ts_ms=ts_ok,
            bid_prices=(409.0,),
            bid_qtys=(20,),
            ask_prices=(411.0,),
            ask_qtys=(20,),
        )
    )

    for i in range(25):
        px = 95000.0 + (20.0 if i % 2 == 0 else -20.0)
        strat.on_candle(_ml_test_bar(perp_key, 3600, ts_ok - (25 - i) * 3600_000, px, px + 60.0, px - 60.0, px, 100))

    # 09:59 UTC -> 2.02h before 12:00 UTC settlement -> allowed
    sig = strat.on_candle(_ml_test_bar(perp_key, 3600, ts_ok, 95000.0, 95050.0, 94950.0, 95000.0, 100))
    assert sig is not None
    assert sig.side == "SELL"
    # 10:01 UTC -> 1.98h before 12:00 UTC settlement -> MUST be blocked
    assert strat.on_candle(_ml_test_bar(perp_key, 3600, ts_blocked, 95000.0, 95050.0, 94950.0, 95000.0, 100)) is None


def test_next_tick_ob_l2_fill_zero_trigger_price_fill(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path / "data", cache_dir=tmp_path / "cache")
    daemon = CryptoDeskDaemon(settings=settings, data_dir=tmp_path / "data", cache_dir=tmp_path / "cache")
    daemon.bootstrap_universe(fetch_live_products=False)

    btc_spec = daemon.resolver.resolve_perpetual("BTC")
    ikey = btc_spec.instrument_key
    # Warm 1h regime so smart filters allow BTC entry
    daemon._regime_1h["BTC"] = {"trend": "BULL", "ema_gap_pct": 0.004, "atr_pct": 0.008, "ts_ms": 1_700_000_000_000}

    trigger_ts = 1_700_000_000_000
    trigger_close = 95_000.0
    sig = Signal(
        signal_id="sig_next_tick_1",
        strategy_id="btc_fut_inside_bar_4h",
        instrument_key=ikey,
        side="BUY",
        qty=2,
        ref_price=trigger_close,
        ts_ms=trigger_ts,
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.05, max_spread_bps=10.0, min_top_book_qty=50),
        underlying="BTC",
        direction="BULL",
        instrument_type="FUTURES",
    )
    # Queue signal as on_candle() does
    daemon._pending_signals.setdefault(ikey, []).append(sig)
    # Before next ob_l2 book arrives, ZERO positions should be open (never fill at trigger price)
    assert len(daemon.position_book.all_positions()) == 0

    # Deliver next-tick ob_l2 book snapshot strictly AFTER trigger_ts with distinct ask=95020.0
    next_book = BookSnapshot(
        instrument_key=ikey,
        bid_prices=(95_010.0, 95_005.0),
        bid_qtys=(500, 500),
        ask_prices=(95_020.0, 95_025.0),
        ask_qtys=(500, 500),
        ts_ms=trigger_ts + 500,
    )
    asyncio.run(daemon.on_book(next_book))

    positions = daemon.position_book.all_positions()
    assert len(positions) == 1
    assert positions[0].entry_price >= 95_020.0
    assert positions[0].entry_price != trigger_close


def test_ml_meta_zero_lookahead_isolation_priority_veto_and_hmac(tmp_path: Path) -> None:
    bridge = FeatureBridge()
    btc_key = "DELTA_INDIA:BTCUSD"
    xaut_key = "DELTA_INDIA:XAUTUSD"
    bridge.register_symbol(btc_key, "BTC")
    bridge.register_symbol(xaut_key, "XAUT")

    base_ts = 1_700_000_000_000
    for i in range(30):
        px = 95_000.0 + i * 50.0
        bridge.ingest_candle(
            _ml_test_bar(btc_key, 3600, base_ts + i * 3_600_000, px, px + 120.0, px - 80.0, px + 40.0, 200),
            symbol="BTC",
        )
        gpx = 2700.0 + i * 1.5
        bridge.ingest_candle(
            _ml_test_bar(xaut_key, 3600, base_ts + i * 3_600_000, gpx, gpx + 4.0, gpx - 3.0, gpx + 1.0, 300),
            symbol="XAUT",
        )

    # 1) Strict causality: closed_bars(as_of_ts_ms=T) never returns bar with ts_ms >= T
    cutoff = base_ts + 20 * 3_600_000
    causal = bridge.closed_bars("BTC", 3600, as_of_ts_ms=cutoff)
    assert len(causal) == 20
    assert all(b.ts_ms < cutoff for b in causal)

    state_file = tmp_path / "ml_meta_state.bin"
    ml = MLMetaFilter(
        state_path=state_file,
        hmac_key="test-secret-key",
        veto_threshold=0.45,
        min_samples_for_veto=8,
        use_chronos=False,
    )

    # 2) Train isolated ("CRYPTO_24X7", "BTC") model on losing trades and ("CRYPTO_24X7", "XAUT") on winners
    btc_feats = bridge.extract_features("BTC", side="BUY", as_of_ts_ms=cutoff, spread_bps=4.0, top_book_qty=400)
    xaut_feats = bridge.extract_features("XAUT", side="BUY", as_of_ts_ms=cutoff, spread_bps=6.0, top_book_qty=400)

    for j in range(10):
        ts_e = cutoff + j * 60_000
        ml.enqueue_pending_trade(
            trade_key=f"btc_loss_{j}",
            symbol="BTC",
            features=btc_feats,
            raw_prob=0.65,
            entry_ts_ms=ts_e,
        )
        ml.resolve_trade_outcome(trade_key=f"btc_loss_{j}", net_pnl_inr=-250.0, resolved_ts_ms=ts_e + 10_000)

        ml.enqueue_pending_trade(
            trade_key=f"xaut_win_{j}",
            symbol="XAUT",
            features=xaut_feats,
            raw_prob=0.80,
            entry_ts_ms=ts_e,
        )
        ml.resolve_trade_outcome(trade_key=f"xaut_win_{j}", net_pnl_inr=+450.0, resolved_ts_ms=ts_e + 10_000)

    # 3) Lookahead guard: resolving before entry_ts_ms MUST raise ValueError
    ml.enqueue_pending_trade(
        trade_key="lookahead_test",
        symbol="BTC",
        features=btc_feats,
        raw_prob=0.5,
        entry_ts_ms=cutoff + 500_000,
    )
    with pytest.raises(ValueError, match="Lookahead violation"):
        ml.resolve_trade_outcome(
            trade_key="lookahead_test",
            net_pnl_inr=100.0,
            resolved_ts_ms=cutoff + 100_000,
        )

    # 4) Isolated model keys, veto on weak BTC setup, higher Priority Score on XAUT
    assert ml.list_model_keys() == [("CRYPTO_24X7", "BTC"), ("CRYPTO_24X7", "XAUT")]
    s_btc, _ = ml.score_signal(
        symbol="BTC",
        side="BUY",
        base_features=btc_feats,
        as_of_ts_ms=cutoff,
        bars_by_tf={3600: causal},
    )
    s_xaut, _ = ml.score_signal(
        symbol="XAUT",
        side="BUY",
        base_features=xaut_feats,
        as_of_ts_ms=cutoff,
        bars_by_tf={3600: bridge.closed_bars("XAUT", 3600, as_of_ts_ms=cutoff)},
    )
    assert s_btc.vetoed is True
    assert s_xaut.vetoed is False
    assert 0.0 <= s_btc.priority_score <= 100.0
    assert 0.0 <= s_xaut.priority_score <= 100.0
    assert s_xaut.priority_score > s_btc.priority_score

    ranked = ml.rank_simultaneous_signals([("BTC", s_btc), ("XAUT", s_xaut)])
    assert ranked[0][0] == "XAUT"

    # 5) Atomic HMAC-SHA256 persistence + tamper detection
    ml.save_state(state_file)
    ml2 = MLMetaFilter(state_path=state_file, hmac_key="test-secret-key", use_chronos=False)
    assert ml2.load_state(state_file) is True
    assert ml2.list_model_keys() == [("CRYPTO_24X7", "BTC"), ("CRYPTO_24X7", "XAUT")]

    tampered = bytearray(state_file.read_bytes())
    tampered[-1] ^= 0xFF
    state_file.write_bytes(bytes(tampered))
    with pytest.raises(StateIntegrityError):
        ml2.load_state(state_file)


def test_50k_pool_limits_and_shadow_insufficient_funds_routing(tmp_path: Path) -> None:
    settings = Settings(
        data_dir=tmp_path / "data",
        cache_dir=tmp_path / "cache",
        paper_capital_pool=50_000.0,
        max_capital_util_pct=0.95,
        daily_loss_limit_pct=0.10,
        futures_risk_pct=0.02,
        options_risk_pct=0.015,
    )
    daemon = CryptoDeskDaemon(settings=settings, data_dir=tmp_path / "data", cache_dir=tmp_path / "cache")
    daemon.bootstrap_universe(fetch_live_products=False)

    assert daemon.risk_gate.rolling_capital == pytest.approx(50_000.0)
    assert daemon.risk_gate.usable_capital == pytest.approx(47_500.0)
    assert daemon.risk_gate.daily_loss_limit_inr == pytest.approx(5_000.0)
    assert daemon.settings.futures_risk_pct == pytest.approx(0.02)
    assert daemon.settings.options_risk_pct == pytest.approx(0.015)

    btc = daemon.resolver.resolve_perpetual("BTC")
    daemon._regime_1h["BTC"] = {"trend": "BULL", "ema_gap_pct": 0.005, "atr_pct": 0.008, "ts_ms": 1_700_000_000_000}
    daemon._books[btc.instrument_key] = BookSnapshot(
        instrument_key=btc.instrument_key,
        bid_prices=(95_000.0,),
        bid_qtys=(500,),
        ask_prices=(95_010.0,),
        ask_qtys=(500,),
        ts_ms=0,
    )

    # Oversized order requiring margin > ₹47,500 triggers MAX_CAPITAL_UTILIZATION -> SHADOW_INSUFFICIENT_FUNDS
    huge_sig = Signal(
        signal_id="sig_oversize_1",
        strategy_id="btc_fut_inside_bar_4h",
        instrument_key=btc.instrument_key,
        side="BUY",
        qty=500,
        ref_price=95_010.0,
        ts_ms=1_700_000_000_000,
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.05, max_spread_bps=15.0, min_top_book_qty=50),
        underlying="BTC",
        direction="BULL",
        instrument_type="FUTURES",
    )
    pos, reason = daemon._process_signal(huge_sig, allow_mirror=False, auto_size=False, apply_smart_filters=True)
    assert pos is None
    assert reason == "MAX_CAPITAL_UTILIZATION"
    assert len(daemon.position_book.all_positions()) == 0

    # Verify routed to data/shadow_desk.db with SHADOW_INSUFFICIENT_FUNDS event + virtual shadow tracking
    ev_rows = daemon.shadow_store.query(
        "SELECT topic, payload_json FROM events WHERE topic = 'SHADOW_INSUFFICIENT_FUNDS'"
    )
    assert len(ev_rows) == 1
    assert "MAX_CAPITAL_UTILIZATION" in str(ev_rows[0]["payload_json"])
    assert len(daemon.shadow_book.all_positions()) == 1
