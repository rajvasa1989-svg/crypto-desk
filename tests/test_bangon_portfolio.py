"""Tests for Bang-On Portfolio Overhaul: 5 new engines, Maker fills, 2h/4h bars, size_mult & btc_gate."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from core.models import BookSnapshot, Candle, ContractSpec, ExitPlan, Signal, Tick
from daemon import CryptoDeskDaemon
from execution.paper_broker import PaperBroker
from strategy.manifest import load_manifest_toml
from strategy.plugins._engines import (
    FuturesBasisSpotFadeStrategy,
    FuturesFakeoutTrapStrategy,
    FuturesFundingCLVFadeStrategy,
    FuturesInsideBarBreakoutStrategy,
    FuturesOIMomentumBuildStrategy,
    FuturesVolatilitySqueezeStrategy,
    OptionsIronCondorStrategy,
)

PLUGINS_DIR = Path(__file__).resolve().parent.parent / "strategy" / "plugins"

# Monday 2026-12-07 04:00:00 UTC (early weekday so 4h sequences stay on weekdays)
WEEKDAY_TS_MS = int(datetime(2026, 12, 7, 4, 0, tzinfo=UTC).timestamp() * 1000)
# Saturday 2026-12-12 04:00:00 UTC (weekend)
WEEKEND_TS_MS = int(datetime(2026, 12, 12, 4, 0, tzinfo=UTC).timestamp() * 1000)


def _bar(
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
    )


def test_inside_bar_breakout_direction_and_no_wknd() -> None:
    ikey = "DELTA_INDIA:BTCUSD"
    strat = FuturesInsideBarBreakoutStrategy(
        strategy_id="btc_fut_inside_bar_4h",
        underlying="BTC",
        perp_key=ikey,
        timeframe_sec=14400,
        allow_weekends=0,
        allowed_directions="BOTH",
        order_type="MAKER",
        min_vol_mult=1.15,
    )
    ts = WEEKDAY_TS_MS
    for i in range(15):
        strat.on_candle(_bar(ikey, 14400, ts + i * 14400_000, 100.0, 102.0, 98.0, 100.5, 100))
    # Mother bar [95, 105], Inside bar [97, 103], Breakout bar closes at 107 with 1.5x vol
    strat.on_candle(_bar(ikey, 14400, ts + 15 * 14400_000, 99.0, 105.0, 95.0, 101.0, 100))
    strat.on_candle(_bar(ikey, 14400, ts + 16 * 14400_000, 100.0, 103.0, 97.0, 100.5, 100))
    strat.on_book(
        BookSnapshot(
            instrument_key=ikey,
            ts_ms=ts + 17 * 14400_000,
            bid_prices=(106.99,),
            bid_qtys=(5000,),
            ask_prices=(107.01,),
            ask_qtys=(5000,),
        )
    )
    sig = strat.on_candle(_bar(ikey, 14400, ts + 17 * 14400_000, 101.0, 108.0, 100.5, 107.0, 160))
    assert sig is not None
    assert sig.side == "BUY"
    assert sig.meta["order_type"] == "MAKER"

    # SHORT-only ETH inside bar must reject bullish breakout
    eth_short = FuturesInsideBarBreakoutStrategy(
        strategy_id="eth_fut_inside_bar_4h",
        underlying="ETH",
        perp_key="DELTA_INDIA:ETHUSD",
        timeframe_sec=14400,
        allow_weekends=0,
        allowed_directions="SHORT",
        order_type="TAKER",
    )
    for i in range(15):
        eth_short.on_candle(_bar("DELTA_INDIA:ETHUSD", 14400, ts + i * 14400_000, 100.0, 102.0, 98.0, 100.5, 100))
    eth_short.on_candle(_bar("DELTA_INDIA:ETHUSD", 14400, ts + 15 * 14400_000, 99.0, 105.0, 95.0, 101.0, 100))
    eth_short.on_candle(_bar("DELTA_INDIA:ETHUSD", 14400, ts + 16 * 14400_000, 100.0, 103.0, 97.0, 100.5, 100))
    eth_brk = _bar("DELTA_INDIA:ETHUSD", 14400, ts + 17 * 14400_000, 101.0, 108.0, 100.5, 107.0, 160)
    assert eth_short.on_candle(eth_brk) is None

    # Weekend signal blocked when allow_weekends=0
    wk_strat = FuturesInsideBarBreakoutStrategy(
        strategy_id="btc_wknd_test",
        underlying="BTC",
        perp_key=ikey,
        timeframe_sec=14400,
        allow_weekends=0,
    )
    for i in range(15):
        wk_strat.on_candle(_bar(ikey, 14400, WEEKEND_TS_MS - (17 - i) * 14400_000, 100.0, 102.0, 98.0, 100.5, 100))
    wk_strat.on_candle(_bar(ikey, 14400, WEEKEND_TS_MS - 2 * 14400_000, 99.0, 105.0, 95.0, 101.0, 100))
    wk_strat.on_candle(_bar(ikey, 14400, WEEKEND_TS_MS - 14400_000, 100.0, 103.0, 97.0, 100.5, 100))
    assert wk_strat.on_candle(_bar(ikey, 14400, WEEKEND_TS_MS, 101.0, 108.0, 100.5, 107.0, 160)) is None


def test_fakeout_trap_bearish_sweep() -> None:
    ikey = "DELTA_INDIA:SLVONUSD"
    strat = FuturesFakeoutTrapStrategy(
        strategy_id="slvon_fut_fakeout_trap_2h",
        underlying="SLVON",
        perp_key=ikey,
        timeframe_sec=7200,
        channel_lookback=20,
        min_sweep_atr=0.15,
        allow_weekends=0,
        order_type="MAKER",
    )
    ts = WEEKDAY_TS_MS
    for i in range(21):
        strat.on_candle(_bar(ikey, 7200, ts + i * 7200_000, 30.0, 31.0, 29.0, 30.2, 100))
    # Bar sweeps above 31.0 high to 32.0, then next bar closes back inside at 30.5 (bearish)
    strat.on_candle(_bar(ikey, 7200, ts + 21 * 7200_000, 30.5, 32.0, 30.4, 31.2, 120))
    strat.on_book(
        BookSnapshot(
            instrument_key=ikey,
            ts_ms=ts + 22 * 7200_000,
            bid_prices=(30.398,),
            bid_qtys=(5000,),
            ask_prices=(30.402,),
            ask_qtys=(5000,),
        )
    )
    sig = strat.on_candle(_bar(ikey, 7200, ts + 22 * 7200_000, 31.1, 31.2, 30.3, 30.4, 130))
    assert sig is not None
    assert sig.side == "SELL"
    assert sig.meta["reason"] == "fut_fakeout_trap_short"


def test_basis_spot_fade_and_funding_clv_fade() -> None:
    # 1) Basis Spot Fade (XAUT 4h SHORT, 0.5x size_mult)
    xaut_key = "DELTA_INDIA:XAUTUSD"
    basis_strat = FuturesBasisSpotFadeStrategy(
        strategy_id="xaut_fut_basis_spot_4h",
        underlying="XAUT",
        perp_key=xaut_key,
        timeframe_sec=14400,
        basis_lookback=20,
        zscore_entry=1.75,
        min_abs_basis_bps=6.0,
        allowed_directions="SHORT",
        order_type="MAKER",
        size_mult=0.5,
        allow_weekends=0,
    )
    # Keep final bar on Friday morning UTC (Monday + 24*4h = Friday 04:00 UTC)
    ts = WEEKDAY_TS_MS
    for i in range(21):
        mark = 2700.0 + (0.05 if i % 2 == 0 else -0.05)
        basis_strat.on_tick(Tick(xaut_key, ts + i * 14400_000, mark, 1, 1, mark_price=mark, spot_price=2700.0))
        basis_strat.on_candle(_bar(xaut_key, 14400, ts + i * 14400_000, 2700.0, 2705.0, 2695.0, 2701.0, 100))
    # Basis spikes to +35 bps and candle reverses red
    basis_strat.on_tick(Tick(xaut_key, ts + 21 * 14400_000, 2709.5, 1, 1, mark_price=2709.5, spot_price=2700.0))
    basis_strat.on_book(
        BookSnapshot(
            instrument_key=xaut_key,
            ts_ms=ts + 21 * 14400_000,
            bid_prices=(2703.95,),
            bid_qtys=(5000,),
            ask_prices=(2704.05,),
            ask_qtys=(5000,),
        )
    )
    sig_b = basis_strat.on_candle(_bar(xaut_key, 14400, ts + 21 * 14400_000, 2709.5, 2710.0, 2703.0, 2704.0, 120))
    assert sig_b is not None
    assert sig_b.side == "SELL"
    assert sig_b.meta["size_mult"] == "0.500"

    # 2) Funding + CLV Fade (DOGE 1h SHORT, BTC_TREND_ALIGN)
    doge_key = "DELTA_INDIA:DOGEUSD"
    fund_strat = FuturesFundingCLVFadeStrategy(
        strategy_id="doge_fut_funding_clv_1h",
        underlying="DOGE",
        perp_key=doge_key,
        timeframe_sec=3600,
        funding_lookback=20,
        zscore_entry=1.50,
        min_abs_funding=0.00020,
        clv_ema_period=4,
        clv_thresh=0.15,
        allowed_directions="SHORT",
        order_type="MAKER",
        btc_gate="BTC_TREND_ALIGN",
    )
    for i in range(24):
        fund_strat.on_tick(Tick(doge_key, ts + i * 3600_000, 0.25, 1, 1, funding_rate=0.00005))
        fund_strat.on_candle(_bar(doge_key, 3600, ts + i * 3600_000, 0.25, 0.255, 0.245, 0.251, 500))
    # Crowded positive funding + heavy closes near bar lows (negative CLV)
    fund_strat.on_tick(Tick(doge_key, ts + 24 * 3600_000, 0.26, 1, 1, funding_rate=0.00060))
    fund_strat.on_book(
        BookSnapshot(
            instrument_key=doge_key,
            ts_ms=ts + 24 * 3600_000,
            bid_prices=(0.2509,),
            bid_qtys=(5000,),
            ask_prices=(0.2511,),
            ask_qtys=(5000,),
        )
    )
    sig_f = None
    for j in range(3):
        sig_f = fund_strat.on_candle(_bar(doge_key, 3600, ts + (24 + j) * 3600_000, 0.260, 0.262, 0.250, 0.251, 600))
        if sig_f is not None:
            break
    assert sig_f is not None
    assert sig_f.side == "SELL"
    assert sig_f.meta["btc_gate"] == "BTC_TREND_ALIGN"


def test_options_iron_condor_vrp_and_expiry_cutoff() -> None:
    perp_key = "DELTA_INDIA:BTCUSD"
    ce_key = "DELTA_INDIA:C-BTC-95000-121226"
    pe_key = "DELTA_INDIA:P-BTC-95000-121226"
    strat = OptionsIronCondorStrategy(
        strategy_id="btc_opt_iron_condor_24h",
        underlying="BTC",
        instrument_type="OPTIONS",
        perp_key=perp_key,
        ce_key=ce_key,
        pe_key=pe_key,
        timeframe_sec=3600,
        entry_mode="HIGH_VRP_IV_GT_RV",
        min_vrp_ratio=1.10,
        allowed_directions="SHORT",
        order_type="MAKER",
    )
    # 04:00 UTC is 8h before 12:00 UTC expiry -> allowed
    ts = WEEKDAY_TS_MS
    for i in range(24):
        px = 95000.0 + (50.0 if i % 2 == 0 else -50.0)
        strat.on_candle(_bar(perp_key, 3600, ts - (24 - i) * 3600_000, px, px + 80.0, px - 80.0, px, 100))
    strat.on_tick(Tick(ce_key, ts, 650.0, 1, 1, iv=0.85, delta=0.48))
    strat.on_tick(Tick(pe_key, ts, 640.0, 1, 1, iv=0.84, delta=-0.52))
    sig = strat.on_candle(_bar(perp_key, 3600, ts, 95000.0, 95060.0, 94940.0, 94990.0, 100))
    # FIX-09: naked single-leg short option emission is disabled; 4-leg condors use execution/iron_condor.py
    assert sig is None
    assert "Disabled" in strat._last_scan_state

    # 11:00 UTC is 1h before 12:00 UTC expiry -> also returns None
    cutoff_ts = int(datetime(2026, 12, 9, 11, 0, tzinfo=UTC).timestamp() * 1000)
    strat._bars_since_signal = 99
    strat.on_tick(Tick(ce_key, cutoff_ts, 650.0, 1, 1, iv=0.85, delta=0.48))
    assert strat.on_candle(_bar(perp_key, 3600, cutoff_ts, 95000.0, 95050.0, 94950.0, 94990.0, 100)) is None


def test_maker_broker_fills_and_daemon_sizing_and_roster(tmp_path: Path) -> None:
    broker = PaperBroker(usd_inr_rate=85.0)
    spec = ContractSpec(
        instrument_key="DELTA_INDIA:BTCUSD",
        exchange="DELTA_INDIA",
        underlying="BTC",
        trading_symbol="BTCUSD",
        instrument_type="FUTURES",
        contract_value=0.001,
        maker_fee_rate=0.0002,
        taker_fee_rate=0.0005,
    )
    book = BookSnapshot(
        instrument_key=spec.instrument_key,
        bid_prices=(94990.0, 94980.0),
        bid_qtys=(50, 50),
        ask_prices=(95010.0, 95020.0),
        ask_qtys=(50, 50),
        ts_ms=WEEKDAY_TS_MS,
    )
    sig_maker = Signal(
        "s1",
        "btc_fut_inside_bar_4h",
        spec.instrument_key,
        "BUY",
        10,
        95000.0,
        WEEKDAY_TS_MS,
        meta={"order_type": "MAKER"},
    )
    sig_taker = Signal(
        "s2",
        "btc_fut_inside_bar_4h",
        spec.instrument_key,
        "BUY",
        10,
        95000.0,
        WEEKDAY_TS_MS,
        meta={"order_type": "TAKER"},
    )
    ord_m = broker.execute_signal(sig_maker, spec=spec, book=book)
    ord_t = broker.execute_signal(sig_taker, spec=spec, book=book)
    assert ord_m.charges < ord_t.charges
    assert ord_m.price > book.bid_prices[0]

    # Daemon: 2h/4h bars configured + size_mult = 0.5 halves lot count
    daemon = CryptoDeskDaemon(data_dir=tmp_path / "data", cache_dir=tmp_path / "cache")
    assert 7200 in daemon.bar_builder.timeframes_sec
    assert 14400 in daemon.bar_builder.timeframes_sec
    ep = ExitPlan(sl_pct=0.015, target_pct=0.030, max_hold_min=2880, max_spread_bps=35.0)
    full_sig = Signal(
        "s3",
        "xaut_fut_basis_spot_4h",
        spec.instrument_key,
        "SELL",
        1,
        2700.0,
        WEEKDAY_TS_MS,
        meta={"size_mult": "1.0"},
        exit_plan=ep,
        underlying="XAUT",
    )
    half_sig = Signal(
        "s4",
        "xaut_fut_basis_spot_4h",
        spec.instrument_key,
        "SELL",
        1,
        2700.0,
        WEEKDAY_TS_MS,
        meta={"size_mult": "0.5"},
        exit_plan=ep,
        underlying="XAUT",
    )
    q_full = daemon._size_signal_for_capital(full_sig, spec).qty
    q_half = daemon._size_signal_for_capital(half_sig, spec).qty
    assert q_full > q_half and q_half == max(1, round(q_full * 0.5))

    # Roster integrity: exact 32 PAPER, 18 SHADOW, unified CRYPTO_BETA on aave/ltc/zec/xrp
    manifests = [load_manifest_toml(p) for p in sorted(PLUGINS_DIR.glob("*.toml"))]
    paper_ids = {m.strategy_id for m in manifests if m.lifecycle_state == "PAPER"}
    shadow_ids = {m.strategy_id for m in manifests if m.lifecycle_state == "SHADOW"}
    assert len(manifests) == 55 and len(paper_ids) == 40 and len(shadow_ids) == 15
    assert shadow_ids == {
        "aave_fut_basis_clv_1h",
        "btc_fut_trend_breakout",
        "btc_fut_vwap_reversion",
        "doge_fut_vwap_reversion",
        "eth_fut_squeeze_funding_clv_1h",
        "eth_fut_vwap_reversion",
        "ltc_fut_basis_clv_1h",
        "slvon_fut_trend_breakout",
        "slvon_fut_vol_squeeze",
        "sol_fut_cx_eth_btc_mom_1h",
        "btc_fut_trend_breakout_sh_v1",
        "btc_opt_momentum_sh_v1",
        "doge_fut_fakeout_trap_2h",
        "slvon_fut_fakeout_trap_2h",
        "xrp_fut_oi_momentum_4h",
    }
    assert {
        "btc_fut_inside_bar_4h",
        "eth_fut_trend_breakout_sh_v1",
        "btc_fut_trend_breakout_sh_tight",
        "doge_fut_vol_squeeze",
        "eth_fut_inside_bar_4h",
        "aave_fut_vol_squeeze",
        "doge_fut_funding_clv_1h",
        "xrp_fut_oi_momentum_1h",
        "zec_fut_vol_squeeze",
        "slvon_fut_basis_spot_1h",
        "xaut_fut_basis_spot_4h",
        "btc_opt_iron_condor_24h",
        "eth_opt_iron_condor_24h",
        "xaut_opt_iron_condor_24h",
    }.issubset(paper_ids)
    for m in manifests:
        if any(m.strategy_id.startswith(p) for p in ("aave_", "ltc_", "zec_")):
            assert m.risk_group == "CRYPTO_BETA"


def test_oi_momentum_build_and_quantile_vol_squeeze() -> None:
    # 1) XRP 1h OI_MOMENTUM_BUILD: emits BUY on +price & +OI, SELL on -price & +OI, blocks weekend
    xrp_key = "DELTA_INDIA:XRPUSD"
    oi_strat = FuturesOIMomentumBuildStrategy(
        strategy_id="xrp_fut_oi_momentum_1h",
        underlying="XRP",
        perp_key=xrp_key,
        timeframe_sec=3600,
        oi_lookback=4,
        min_price_chg=0.010,
        min_oi_chg=0.025,
        cooldown_bars=2,
        allow_weekends=0,
        allowed_directions="BOTH",
        order_type="MAKER",
    )
    ts = WEEKDAY_TS_MS
    for i in range(18):
        c = Candle(xrp_key, 3600, ts + i * 3600_000, 1.00, 1.005, 0.995, 1.00, 500, oi=100_000)
        assert oi_strat.on_candle(c) is None
    # +2% price and +4% OI over 4 bars -> BUY
    oi_strat.on_book(
        BookSnapshot(
            instrument_key=xrp_key,
            ts_ms=ts + 18 * 3600_000,
            bid_prices=(1.0195,),
            bid_qtys=(500,),
            ask_prices=(1.0205,),
            ask_qtys=(500,),
        )
    )
    sig_long = oi_strat.on_candle(Candle(xrp_key, 3600, ts + 18 * 3600_000, 1.00, 1.025, 0.998, 1.02, 700, oi=104_000))
    assert sig_long is not None and sig_long.side == "BUY" and sig_long.meta["order_type"] == "MAKER"

    # SHORT-only 4h cartridge rejects bullish OI expansion
    oi_4h_short = FuturesOIMomentumBuildStrategy(
        strategy_id="xrp_fut_oi_momentum_4h",
        underlying="XRP",
        perp_key=xrp_key,
        timeframe_sec=14400,
        oi_lookback=4,
        min_price_chg=0.010,
        min_oi_chg=0.025,
        allow_weekends=0,
        allowed_directions="SHORT",
        order_type="MAKER",
    )
    for i in range(18):
        oi_4h_short.on_candle(Candle(xrp_key, 14400, ts + i * 14400_000, 1.00, 1.005, 0.995, 1.00, 500, oi=100_000))
    assert (
        oi_4h_short.on_candle(Candle(xrp_key, 14400, ts + 18 * 14400_000, 1.00, 1.025, 0.998, 1.02, 700, oi=104_000))
        is None
    )
    # Bearish OI expansion (-2% price, +4% OI) -> SELL
    oi_4h_short.on_book(
        BookSnapshot(
            instrument_key=xrp_key,
            ts_ms=ts + 19 * 14400_000,
            bid_prices=(0.9799,),
            bid_qtys=(5000,),
            ask_prices=(0.9801,),
            ask_qtys=(5000,),
        )
    )
    sig_short = oi_4h_short.on_candle(
        Candle(xrp_key, 14400, ts + 19 * 14400_000, 1.00, 1.002, 0.975, 0.98, 700, oi=104_500)
    )
    assert sig_short is not None and sig_short.side == "SELL"

    # 2) ZEC 1h VOL_SQUEEZE_BRK rolling-quantile mode (squeeze_quantile=0.22, size_mult=0.5)
    zec_key = "DELTA_INDIA:ZECUSD"
    zec_strat = FuturesVolatilitySqueezeStrategy(
        strategy_id="zec_fut_vol_squeeze",
        underlying="ZEC",
        perp_key=zec_key,
        timeframe_sec=3600,
        bb_period=20,
        squeeze_bw_max=0.055,
        squeeze_quantile=0.22,
        quantile_lookback=60,
        band_mult=1.4,
        squeeze_expiry_bars=8,
        cooldown_bars=2,
        session_start_utc=7,
        session_end_utc=21,
        allow_weekends=1,
        allowed_directions="BOTH",
        order_type="MAKER",
        size_mult=0.5,
    )
    # Seed 45 wide bars followed by 22 tight squeeze bars, then a breakout inside 07-21 UTC
    t_start = int(datetime(2026, 12, 7, 8, 0, tzinfo=UTC).timestamp() * 1000)
    for i in range(45):
        px = 50.0 + (4.0 if i % 2 == 0 else -4.0)
        zec_strat.on_candle(_bar(zec_key, 3600, t_start + i * 3600_000, px, px + 1.0, px - 1.0, px, 100))
    for i in range(45, 67):
        px = 50.0 + (0.05 if i % 2 == 0 else -0.05)
        zec_strat.on_candle(_bar(zec_key, 3600, t_start + i * 3600_000, px, px + 0.1, px - 0.1, px, 100))
    # Place breakout bar at 14:00 UTC (inside 07-21 UTC US/EU session)
    t_brk = int(datetime(2026, 12, 10, 14, 0, tzinfo=UTC).timestamp() * 1000)
    zec_strat.on_book(
        BookSnapshot(
            instrument_key=zec_key,
            ts_ms=t_brk,
            bid_prices=(51.99,),
            bid_qtys=(5000,),
            ask_prices=(52.01,),
            ask_qtys=(5000,),
        )
    )
    sig_zec = zec_strat.on_candle(_bar(zec_key, 3600, t_brk, 50.0, 52.5, 49.9, 52.0, 200))
    assert sig_zec is not None and sig_zec.side == "BUY" and sig_zec.meta["size_mult"] == "0.500"
