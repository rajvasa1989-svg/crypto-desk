"""Comprehensive test suite for the 24/7 Delta Exchange India Crypto & Metals/RWA Desk."""

from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient

from config import OPTIONS_ENABLED_UNDERLYINGS, ROOT_DIR, SUPPORTED_UNDERLYINGS, Settings
from core.clock import is_live_market_hours, is_market_session_window, now_ms
from core.models import BookSnapshot, ExitPlan, Signal
from core.store import DeskStore
from daemon import CryptoDeskDaemon
from dashboard.app import CSRF_HEADER, create_app
from execution.delta_live_mirror import DeltaLiveMirror, sign_delta_request
from execution.paper_broker import (
    PaperBroker,
    calculate_delta_charges,
    compute_funding_payment_inr,
)
from execution.position_book import PositionBook
from execution.risk_gate import RiskGate
from feed.delta_resolver import DeltaProductResolver
from feed.delta_ws import parse_delta_message
from strategy.base import StrategyRegistry
from strategy.loader import DynamicPluginManager


def test_247_clock_always_active() -> None:
    assert is_market_session_window() is True
    assert is_live_market_hours() is True


def test_resolver_8_perpetuals_and_3_options_underlyings() -> None:
    resolver = DeltaProductResolver()
    perps = resolver.all_perpetuals()
    assert set(perps.keys()) == set(SUPPORTED_UNDERLYINGS)
    assert len(perps) == 11
    for u in OPTIONS_ENABLED_UNDERLYINGS:
        ce = resolver.resolve_atm_option(u, "CE")
        pe = resolver.resolve_atm_option(u, "PE")
        assert ce.instrument_type == "OPTIONS" and ce.option_type == "CE"
        assert pe.instrument_type == "OPTIONS" and pe.option_type == "PE"


def test_delta_ws_v2_parser_ob_l2_and_ticker() -> None:
    sym_map = {"BTCUSD": "DELTA_PERP:BTCUSD"}
    tick, book = parse_delta_message(
        {
            "type": "v2/ticker",
            "symbol": "BTCUSD",
            "close": "95120.5",
            "mark_price": "95125.0",
            "funding_rate": "0.0001",
            "quotes": {"best_bid": "95119.5", "best_ask": "95121.5"},
        },
        sym_map,
    )
    assert tick is not None and book is None
    assert tick.ltp == 95120.5
    assert tick.funding_rate == 0.0001

    tick2, book2 = parse_delta_message(
        {
            "type": "ob_l2",
            "symbol": "BTCUSD",
            "buy": [{"limit_price": "95119.5", "size": 5}],
            "sell": [{"limit_price": "95121.5", "size": 4}],
        },
        sym_map,
    )
    assert tick2 is None and book2 is not None
    assert book2.bid_prices == (95119.5,)
    assert book2.ask_prices == (95121.5,)


def test_all_cartridges_load_cleanly() -> None:
    registry = StrategyRegistry()
    mgr = DynamicPluginManager(registry, plugins_dir=ROOT_DIR / "strategy" / "plugins")
    resolver = DeltaProductResolver()
    for u in SUPPORTED_UNDERLYINGS:
        perp = resolver.resolve_perpetual(u)
        ce = resolver.resolve_atm_option(u, "CE").instrument_key if u in OPTIONS_ENABLED_UNDERLYINGS else ""
        pe = resolver.resolve_atm_option(u, "PE").instrument_key if u in OPTIONS_ENABLED_UNDERLYINGS else ""
        mgr.bind_underlying(u, perp_key=perp.instrument_key, ce_key=ce, pe_key=pe, qty=1, perp_qty=1)

    recs = mgr.records()
    assert len(recs) == 53
    futures = [r for r in recs.values() if r.manifest.instrument_type == "FUTURES"]
    options = [r for r in recs.values() if r.manifest.instrument_type == "OPTIONS"]
    assert len(futures) == 43
    assert len(options) == 10
    assert all(r.state == ("ACTIVE" if r.manifest.enabled else "DISABLED") and not r.error for r in recs.values())


def test_delta_fees_gst_options_cap_and_funding() -> None:
    resolver = DeltaProductResolver()
    btc_perp = resolver.resolve_perpetual("BTC")
    gold_perp = resolver.resolve_perpetual("XAUT")
    btc_opt = resolver.resolve_atm_option("BTC", "CE", spot_price=95_000.0)

    # Crypto taker 0.05% + 18% GST
    f_btc = calculate_delta_charges(spec=btc_perp, fill_price=95_000.0, qty=10, usd_inr_rate=85.0)
    expected_base = 95_000.0 * 10 * 0.001 * 85.0 * 0.0005
    assert abs(f_btc.base_fee_inr - expected_base) < 0.01
    assert abs(f_btc.total_charges_inr - expected_base * 1.18) < 0.01

    # Gold promotional taker 0.01% + 18% GST
    f_gold = calculate_delta_charges(spec=gold_perp, fill_price=2_700.0, qty=10, usd_inr_rate=85.0)
    assert f_gold.total_charges_inr < f_btc.total_charges_inr

    # Options 3.5% premium cap when option is very cheap
    f_opt = calculate_delta_charges(spec=btc_opt, fill_price=2.0, qty=1, usd_inr_rate=85.0, spot_price=95_000.0)
    prem_inr = 2.0 * 1 * btc_opt.contract_value * 85.0
    assert abs(f_opt.base_fee_inr - prem_inr * 0.035) < 0.001

    # Positive funding rate: LONG pays, SHORT receives
    assert compute_funding_payment_inr(notional_inr=100_000.0, side="BUY", funding_rate=0.0001) == -10.0
    assert compute_funding_payment_inr(notional_inr=100_000.0, side="SELL", funding_rate=0.0001) == 10.0


def test_risk_gate_50k_shared_pool_5k_daily_sl_and_open_risk_cap() -> None:
    from core.models import Position

    gate = RiskGate(initial_capital=50_000.0, max_capital_util_pct=0.95, daily_loss_limit_pct=0.10)
    assert gate.rolling_capital == 50_000.0
    assert gate.usable_capital == 47_500.0
    assert gate.daily_loss_limit_inr == 5_000.0
    assert gate.open_risk_cap_inr == 0.0

    gate.sync_utc_day("2026-12-11")
    gate.record_realized_pnl(-5_050.0)
    assert gate.halted is True
    assert gate.halt_reason == "DAILY_LOSS_LIMIT"

    from tests._factories import make_btc_signal

    sig = make_btc_signal(
        ref_price=95_000.0,
        ts_ms=now_ms(),
        exit_plan=ExitPlan(sl_pct=0.015, target_pct=0.036),
    )
    dec = gate.evaluate(sig, open_positions=[], contract_value=0.001)
    assert dec.allowed is False
    assert "DAILY_LOSS_LIMIT" in dec.reason

    # 00:00 UTC rollover resets daily SL lockout
    assert gate.sync_utc_day("2026-12-12") is True
    assert gate.halted is False
    assert gate.daily_realized_pnl == 0.0

    # Default gate has no open-risk cap (10% Rolling Daily SL is sole hard SL blocker)
    from execution.risk_gate import UNDERLYING_CLUSTER

    assert set(SUPPORTED_UNDERLYINGS).issubset(set(UNDERLYING_CLUSTER.keys()))

    open_3 = [
        Position(
            position_id=f"p{i}",
            instrument_key=f"DELTA_PERP:{u}USD",
            side="BUY",
            qty=10,
            entry_price=78_431.0,
            opened_ts_ms=now_ms(),
            last_price=78_431.0,
            stop_price=77_254.5,
            target_price=81_254.5,
            strategy_id=f"{u.lower()}_fut_trend_breakout",
            underlying=u,
            direction="BULL",
            instrument_type="FUTURES",
            contract_value=0.001,
        )
        for i, u in enumerate(("BTC", "ETH", "XAUT"))
    ]
    sig_4th = Signal(
        signal_id="s4",
        strategy_id="crude_fut_trend_breakout",
        instrument_key="DELTA_PERP:OILUSD",
        side="BUY",
        qty=60,
        ref_price=150.0,
        ts_ms=now_ms(),
        exit_plan=ExitPlan(sl_pct=0.015, target_pct=0.036),
        underlying="CRUDE",
        direction="BULL",
        instrument_type="FUTURES",
    )
    dec4_uncapped = gate.evaluate(sig_4th, open_positions=open_3, contract_value=0.1)
    assert dec4_uncapped.allowed is True and dec4_uncapped.reason == "OK"

    # Explicit opt-in open-risk cap (80% of daily SL = ₹4,000 rolling) still enforces MAX_OPEN_RISK_CAP when enabled
    gate_capped = RiskGate(
        initial_capital=50_000.0,
        max_capital_util_pct=0.95,
        daily_loss_limit_pct=0.10,
        max_open_risk_pct_of_daily_sl=0.80,
    )
    assert gate_capped.open_risk_cap_inr == 4_000.0
    dec4 = gate_capped.evaluate(sig_4th, open_positions=open_3, contract_value=0.1)
    assert dec4.allowed is False and dec4.reason == "MAX_OPEN_RISK_CAP"

    # Smaller signal within ₹4,000 open-risk cap & ₹47,500 usable margin is allowed
    dec_ok = gate_capped.evaluate(sig_4th, open_positions=open_3[:1], contract_value=0.1)
    assert dec_ok.allowed is True and dec_ok.reason == "OK"

    # 95% usable margin cap (₹47,500 rolling) blocks oversized margin requests
    sig_oversized = Signal(
        signal_id="s_big",
        strategy_id="fixture_opt_directional",
        instrument_key="DELTA_OPT:C-BTC-95000",
        side="BUY",
        qty=1000,
        ref_price=600.0,
        ts_ms=now_ms(),
        exit_plan=ExitPlan(sl_pct=0.01, target_pct=0.02),
        underlying="BTC",
        direction="BULL",
        instrument_type="OPTIONS",
    )
    dec_big = gate.evaluate(sig_oversized, open_positions=[], contract_value=0.001)
    assert dec_big.allowed is False and dec_big.reason == "MAX_CAPITAL_UTILIZATION"


def test_position_book_crash_hydration_and_short_trailing_sl(tmp_path: Path) -> None:
    store = DeskStore(tmp_path / "desk.db")
    broker = PaperBroker(usd_inr_rate=85.0)
    book_mgr = PositionBook(store, usd_inr_rate=85.0)
    resolver = DeltaProductResolver()
    eth_spec = resolver.resolve_perpetual("ETH")

    sig = Signal(
        signal_id="sig_short",
        strategy_id="eth_fut_trend_breakout",
        instrument_key=eth_spec.instrument_key,
        side="SELL",
        qty=2,
        ref_price=3_400.0,
        ts_ms=now_ms(),
        exit_plan=ExitPlan(sl_pct=0.015, target_pct=0.03, trail_activate_pct=0.01, trail_step_pct=0.005),
        underlying="ETH",
        direction="BEAR",
        instrument_type="FUTURES",
    )
    order = broker.execute_signal(sig, spec=eth_spec)
    pos = book_mgr.open_position(sig, order, spec=eth_spec)
    assert pos.side == "SELL"

    # Simulate restart hydration
    book_mgr2 = PositionBook(store, usd_inr_rate=85.0)
    assert len(book_mgr2.all_positions()) == 1

    # Apply 8h funding credit to SHORT when funding > 0
    delta_f = book_mgr2.apply_funding_settlement(eth_spec.instrument_key, 0.0002)
    assert delta_f > 0.0

    # Price drops 1.5% -> activates trailing stop
    exits = book_mgr2.mark_to_market(eth_spec.instrument_key, 3_340.0, now_ms())
    assert exits == []
    assert book_mgr2.all_positions()[0].trail_active is True


def test_delta_live_mirror_paused_by_default_and_hmac(tmp_path: Path) -> None:
    store = DeskStore(tmp_path / "mirror.db")
    mirror = DeltaLiveMirror(store, paused=True)
    assert mirror.paused is True
    from tests._factories import btc_mirror_order_kwargs

    res = mirror.mirror_order(**btc_mirror_order_kwargs(paper_ref_id="ord_1", paper_qty=1, price=95_000.0))
    assert res["status"] == "SKIPPED_PAUSED"
    sig = sign_delta_request(secret="test_secret", method="GET", timestamp="1700000000", path="/v2/wallet/balances")
    assert len(sig) == 64


def test_dashboard_api_csrf_and_toml_workbench(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(
        data_dir=tmp_path / "data",
        cache_dir=tmp_path / "cache",
        plugins_dir=ROOT_DIR / "strategy" / "plugins",
    )
    daemon.bootstrap_universe(fetch_live_products=False)
    app = create_app(
        daemon.store,
        plugins_dir=daemon.plugins_dir,
        state_provider=daemon.state_snapshot,
        command_handler=daemon.handle_command,
    )
    client = TestClient(app)

    h = client.get("/api/health")
    assert h.status_code == 200
    hdata = h.json()
    assert hdata["port"] == 8503
    assert hdata["strategies_count"] == 53
    assert "csrf_token" not in hdata
    import re as _re

    m_csrf = _re.search(r'<meta name="desk-token" content="([^"]+)"', client.get("/").text)
    assert m_csrf is not None
    csrf = m_csrf.group(1)

    # Rejects missing CSRF
    assert client.post("/api/control/halt", json={"halted": True}).status_code == 403
    # Accepts valid CSRF
    r = client.post("/api/control/halt", json={"halted": True}, headers={CSRF_HEADER: csrf})
    assert r.status_code == 200
    assert r.json()["halted"] is True

    # Orphan TOML route is pruned (404); strategy metadata is exposed via canonical /api/state
    assert client.get("/api/strategies/btc_fut_trend_breakout/toml").status_code == 404
    assert client.get("/api/strategies/..%2Fconfig/toml").status_code in {400, 404}
    snap_strats = client.get("/api/state").json()["strategies"]
    assert any(s["strategy_id"] == "btc_fut_trend_breakout" for s in snap_strats)


def test_strategy_fixes_squeeze_expiry_option_quote_and_funding_units() -> None:
    from core.models import Candle, Tick
    from strategy.plugins._engines import (
        FuturesVolatilitySqueezeStrategy,
        OptionsDirectionalMomentumStrategy,
    )
    from strategy.plugins._helpers import rsi_value, vwap_and_std

    # 1) Delta percent funding_rate -> decimal when funding_is_percent=True
    t_pct, _ = parse_delta_message(
        {"type": "v2/ticker", "symbol": "BTCUSD", "close": "47200", "funding_rate": "0.01"},
        {"BTCUSD": "DELTA_PERP:BTCUSD"},
        funding_is_percent=True,
    )
    assert t_pct is not None and abs((t_pct.funding_rate or 0.0) - 0.0001) < 1e-9

    # 2) Options strategy does NOT invent a fake price when option tick is missing
    opt_strat = OptionsDirectionalMomentumStrategy(
        strategy_id="fixture_opt_directional",
        underlying="BTC",
        instrument_type="OPTIONS",
        perp_key="DELTA_PERP:BTCUSD",
        ce_key="DELTA_OPT:C-BTC-47200-121226",
        pe_key="DELTA_OPT:P-BTC-47200-121226",
        fast_ema=3,
        slow_ema=5,
        impulse_atr_mult=0.5,
        cooldown_bars=1,
    )
    base_ts = 1_797_000_000_000
    for i in range(10):
        c = Candle(
            "DELTA_PERP:BTCUSD",
            300,
            base_ts + i * 300_000,
            47000 + i * 50,
            47080 + i * 50,
            46990 + i * 50,
            47060 + i * 50,
            100,
        )
        assert opt_strat.on_candle(c) is None  # no live option tick -> skipped, never fake 0.015 * close

    # Once a live option tick arrives, healthy impulse (within 2.2 ATR cap) emits with the real option price
    opt_strat.on_tick(Tick("DELTA_OPT:C-BTC-47200-121226", base_ts + 10 * 300_000, 145.5, 10, 50, bid=145.0, ask=146.0))
    sig = opt_strat.on_candle(
        Candle("DELTA_PERP:BTCUSD", 300, base_ts + 10 * 300_000, 47500.0, 47640.0, 47495.0, 47620.0, 200)
    )
    assert sig is not None and sig.ref_price == 145.5

    # 3) Squeeze window expires instead of staying sticky forever
    sq_strat = FuturesVolatilitySqueezeStrategy(
        strategy_id="sol_fut_vol_squeeze",
        underlying="SOL",
        instrument_type="FUTURES",
        perp_key="DELTA_PERP:SOLUSD",
        bb_period=5,
        squeeze_bw_max=0.05,
        band_mult=1.5,
        squeeze_expiry_bars=2,
        cooldown_bars=1,
    )
    for i in range(7):
        px = 57.0 + (0.02 if i % 2 == 0 else -0.02)
        sq_strat.on_candle(Candle("DELTA_PERP:SOLUSD", 300, base_ts + i * 300_000, px, px + 0.05, px - 0.05, px, 10))
    assert sq_strat._squeeze_bars_ago == 0
    # Feed 4 wider non-squeeze bars so squeeze window expires (>2 bars)
    for i in range(7, 11):
        p = 57.0 + (1.5 if i % 2 == 0 else -1.5)
        sq_strat.on_candle(Candle("DELTA_PERP:SOLUSD", 300, base_ts + i * 300_000, p, p + 0.5, p - 0.5, p, 10))
    assert sq_strat._squeeze_bars_ago is None

    # 4) VWAP zero-volume fallback & Wilder RSI bounds
    zero_vol_bars = [
        Candle("X", 300, base_ts + i * 300_000, 100.0 + i, 101.0 + i, 99.0 + i, 100.0 + i, 0) for i in range(6)
    ]
    vwap, std = vwap_and_std(zero_vol_bars, 6)
    assert abs(vwap - 102.5) < 1e-6 and std > 0.0
    assert rsi_value([100.0 + i for i in range(20)], 14) == 100.0


def test_session_filter_reversal_bar_and_dte_roll() -> None:
    from datetime import UTC, datetime, timedelta

    from core.models import Candle
    from strategy.plugins._engines import FuturesVWAPMeanReversionStrategy

    # 1) Session hour + weekend filter
    strat = FuturesVWAPMeanReversionStrategy(
        strategy_id="crude_fut_vwap_reversion",
        underlying="CRUDE",
        instrument_type="FUTURES",
        perp_key="DELTA_PERP:OILUSD",
        vwap_lookback=10,
        zscore_entry=1.0,
        rsi_oversold=45.0,
        rsi_overbought=55.0,
        require_reversal_bar=1,
        session_start_utc=8,
        session_end_utc=20,
        allow_weekends=0,
        cooldown_bars=1,
    )
    # 03:00 UTC Wednesday -> blocked; 12:00 UTC Wednesday -> allowed; 12:00 UTC Saturday -> blocked
    ts_wed_03 = int(datetime(2026, 12, 9, 3, 0, tzinfo=UTC).timestamp() * 1000)
    ts_wed_12 = int(datetime(2026, 12, 9, 12, 0, tzinfo=UTC).timestamp() * 1000)
    ts_sat_12 = int(datetime(2026, 12, 12, 12, 0, tzinfo=UTC).timestamp() * 1000)
    assert strat._session_ok(ts_wed_03) is False
    assert strat._session_ok(ts_wed_12) is True
    assert strat._session_ok(ts_sat_12) is False

    # 2) Reversal-bar confirmation prevents catching a red falling knife
    for i in range(24):
        strat.on_candle(
            Candle("DELTA_PERP:OILUSD", 300, ts_wed_12 - (25 - i) * 300_000, 130.0, 130.2, 129.8, 130.0, 50)
        )
    # Red crash bar -> close < open -> must NOT emit BUY
    assert strat.on_candle(Candle("DELTA_PERP:OILUSD", 300, ts_wed_12, 129.8, 129.9, 125.0, 125.5, 50)) is None
    # Green reversal bar -> close > open while still stretched -> emits BUY
    strat.on_book(
        BookSnapshot(
            instrument_key="DELTA_PERP:OILUSD",
            ts_ms=ts_wed_12 + 300_000,
            bid_prices=(125.95,),
            bid_qtys=(50,),
            ask_prices=(126.05,),
            ask_qtys=(50,),
        )
    )
    sig = strat.on_candle(Candle("DELTA_PERP:OILUSD", 300, ts_wed_12 + 300_000, 125.0, 126.2, 124.9, 126.0, 50))
    assert sig is not None and sig.side == "BUY"

    # 3) Options resolver skips contracts within < 2h of settlement
    now_dt = datetime.now(UTC)
    soon_dt = now_dt + timedelta(minutes=30)
    later_dt = now_dt + timedelta(hours=25)
    resolver = DeltaProductResolver()
    resolver.ingest_products(
        [
            {
                "symbol": "BTCUSD",
                "contract_type": "perpetual_futures",
                "underlying_asset": {"symbol": "BTC"},
                "contract_value": "0.001",
                "tick_size": "0.5",
            },
            {
                "symbol": "C-BTC-95000-SOON",
                "contract_type": "call_options",
                "underlying_asset": {"symbol": "BTC"},
                "strike_price": "95000",
                "settlement_time": soon_dt.isoformat(),
                "contract_value": "0.001",
            },
            {
                "symbol": "C-BTC-95000-NEXT",
                "contract_type": "call_options",
                "underlying_asset": {"symbol": "BTC"},
                "strike_price": "95000",
                "settlement_time": later_dt.isoformat(),
                "contract_value": "0.001",
            },
        ]
    )
    picked = resolver.resolve_atm_option("BTC", "CE", spot_price=95_000.0, min_dte_hours=2.0)
    assert picked.trading_symbol == "C-BTC-95000-NEXT"


def test_dynamic_risk_parity_lot_sizing(tmp_path: Path) -> None:
    from config import Settings
    from core.models import ContractSpec

    daemon = CryptoDeskDaemon(
        settings=Settings(paper_capital_pool=50_000.0),
        data_dir=tmp_path / "data",
        cache_dir=tmp_path / "cache",
        plugins_dir=ROOT_DIR / "strategy" / "plugins",
    )
    # ₹50k shared pool (unified 3.0% 1R parity + 3.0x max futures notional + SL-safe isolated leverage up to 20x):
    # BTC Futures (cv=0.001, px=47,400 -> 1 lot = ₹4,029; 3% risk = ₹1,500; sl=1.5% -> target ₹100,000 -> ~24 lots)
    q_btc_fut = daemon._compute_paper_qty(0.001, 47_400.0, sl_pct=0.015, instrument_type="FUTURES")
    assert 22 <= q_btc_fut <= 27

    # XRP Futures (cv=1.0, px=0.78 -> 1 lot = ₹66.3; 3% risk = ₹1,500; sl=1.8% -> target ₹83,333 -> ~1,256 lots)
    q_xrp_fut = daemon._compute_paper_qty(1.0, 0.78, sl_pct=0.018, instrument_type="FUTURES")
    assert 1200 <= q_xrp_fut <= 1320

    # BTC Options (cv=0.001, px=235 -> 1 lot = ₹19.98; unified 3.0% risk = ₹1,500; sl=24% -> prem ₹6,250 -> ~312 lots)
    opt_spec = ContractSpec(
        instrument_key="DELTA_OPT:C-BTC-47400-121226",
        exchange="DELTA_INDIA",
        underlying="BTC",
        trading_symbol="C-BTC-47400-121226",
        instrument_type="OPTIONS",
        contract_value=0.001,
    )
    sig = Signal(
        signal_id="s_opt",
        strategy_id="fixture_opt_directional",
        instrument_key=opt_spec.instrument_key,
        side="BUY",
        qty=1,
        ref_price=235.0,
        ts_ms=now_ms(),
        exit_plan=ExitPlan(sl_pct=0.24, target_pct=0.58),
        underlying="BTC",
        direction="BULL",
        instrument_type="OPTIONS",
    )
    sized = daemon._size_signal_for_capital(sig, opt_spec)
    assert 295 <= sized.qty <= 330


def test_dashboard_v2_upgrade_gate_funnel_toggle_reconcile_and_public_ws(tmp_path: Path) -> None:
    import shutil

    from config import DELTA_WS_PUBLIC_URL

    # 1) Public WS endpoint for ob_l2 + compact ob_l2 parser keys
    assert DELTA_WS_PUBLIC_URL == "wss://public-socket.india.delta.exchange"
    _, book = parse_delta_message(
        {"type": "ob_l2", "sy": "BTCUSD", "b": [["95000.0", "12"]], "a": [["95002.0", "8"]]},
        {"BTCUSD": "DELTA_PERP:BTCUSD"},
    )
    assert book is not None and book.bid_prices == (95000.0,) and book.ask_prices == (95002.0,)

    # 2) Isolated copy of plugins so toggle test never mutates live strategy TOMLs
    tmp_plugins = tmp_path / "plugins"
    shutil.copytree(ROOT_DIR / "strategy" / "plugins", tmp_plugins)
    daemon = CryptoDeskDaemon(
        data_dir=tmp_path / "data",
        cache_dir=tmp_path / "cache",
        plugins_dir=tmp_plugins,
    )
    daemon.bootstrap_universe(fetch_live_products=False)
    daemon._last_data_ts_ms = now_ms()
    app = create_app(
        daemon.store,
        plugins_dir=tmp_plugins,
        state_provider=daemon.state_snapshot,
        command_handler=daemon.handle_command,
    )
    client = TestClient(app)
    import re as _re

    m_csrf = _re.search(r'<meta name="desk-token" content="([^"]+)"', client.get("/").text)
    assert m_csrf is not None
    csrf = m_csrf.group(1)

    # 3) Force a paper trade via daemon handler (orphan HTTP route pruned) -> logs gate_pass, populates R/MFE
    assert client.post("/api/control/test-paper-trade", json={}, headers={CSRF_HEADER: csrf}).status_code == 404
    r_trade = daemon.handle_command("force_paper_trade", {"underlying": "BTC", "side": "BUY", "ref_price": 95_000.0})
    assert r_trade["status"] == "ok"

    # 4) Halt desk and attempt another trade -> logs gate_block
    client.post("/api/control/halt", json={"halted": True}, headers={CSRF_HEADER: csrf})
    r_blk = daemon.handle_command("force_paper_trade", {"underlying": "ETH", "side": "BUY", "ref_price": 3_400.0})
    assert r_blk["status"] == "blocked"

    # 5) Verify /api/state (including 5 crypto-native telemetry blocks) and /api/gate-funnel
    snap = client.get("/api/state").json()
    assert snap["positions"][0]["r_multiple"] == 0.0
    assert snap["positions"][0]["mfe_pct"] == 0.0
    assert "session_regime" in snap and snap["session_regime"]["total_strategies"] == 53
    assert "funding_telemetry" in snap and len(snap["funding_telemetry"]["instruments"]) == 11
    assert "options_telemetry" in snap and len(snap["options_telemetry"]) == 3
    assert snap["risk"]["open_risk_at_stop_inr"] > 0.0
    assert snap["risk"]["effective_leverage"] > 0.0
    assert snap["risk"]["portfolio_rr"] > 0.0
    gf = client.get("/api/gate-funnel?range=ALL").json()
    assert gf["passed"] >= 1 and gf["blocked"] >= 1

    # 6) Verify live strategy toggle + plugin reconcile
    t_res = client.post(
        "/api/strategies/btc_fut_inside_bar_4h/toggle",
        json={},
        headers={CSRF_HEADER: csrf},
    )
    assert t_res.status_code == 200 and t_res.json()["enabled"] is False
    rec_res = client.post("/api/plugins/reconcile", json={}, headers={CSRF_HEADER: csrf})
    assert rec_res.status_code == 200 and rec_res.json()["status"] == "ok"


def test_plumbing_persistent_freeze_instrument_pause_trade_detail_logs_and_idempotent_close(
    tmp_path: Path,
) -> None:
    import shutil

    tmp_plugins = tmp_path / "plugins"
    shutil.copytree(ROOT_DIR / "strategy" / "plugins", tmp_plugins)
    daemon = CryptoDeskDaemon(
        data_dir=tmp_path / "data",
        cache_dir=tmp_path / "cache",
        plugins_dir=tmp_plugins,
    )
    daemon.bootstrap_universe(fetch_live_products=False)
    daemon._last_data_ts_ms = now_ms()
    app = create_app(
        daemon.store,
        plugins_dir=tmp_plugins,
        state_provider=daemon.state_snapshot,
        command_handler=daemon.handle_command,
    )
    client = TestClient(app)
    import re as _re

    m_csrf = _re.search(r'<meta name="desk-token" content="([^"]+)"', client.get("/").text)
    assert m_csrf is not None
    csrf = m_csrf.group(1)

    # 1) Orphan /freeze and /toml routes are pruned (404)
    assert client.post("/api/strategies/btc_fut_trend_breakout/freeze", headers={CSRF_HEADER: csrf}).status_code == 404
    assert client.get("/api/strategies/btc_fut_trend_breakout/toml").status_code == 404

    # 2) Per-instrument pause blocks only SOL while allowing BTC
    p_res = client.post(
        "/api/instrument/SOL/pause",
        json={"paused": True},
        headers={CSRF_HEADER: csrf},
    )
    assert p_res.status_code == 200 and p_res.json()["paused"] is True
    sol_try = daemon.handle_command("force_paper_trade", {"underlying": "SOL", "side": "BUY", "ref_price": 60.0})
    assert sol_try["status"] == "blocked"
    assert "UNDERLYING_PAUSED:SOL" in sol_try["reason"]

    btc_try = daemon.handle_command("force_paper_trade", {"underlying": "BTC", "side": "BUY", "ref_price": 95_000.0})
    assert btc_try["status"] == "ok"
    pid = btc_try["position_id"]

    # 3) Idempotent double-close: second close returns not_found and creates only 1 trade row
    c1 = client.post(f"/api/positions/{pid}/close", headers={CSRF_HEADER: csrf}).json()
    c2 = client.post(f"/api/positions/{pid}/close", headers={CSRF_HEADER: csrf}).json()
    assert c1["status"] == "ok" and c1["trade_id"]
    assert c2["status"] == "not_found"
    assert len(daemon.store.query("SELECT * FROM trades")) == 1

    # 4) GET /api/trade/{trade_id} returns trade + matched entry/exit orders
    td = client.get(f"/api/trade/{c1['trade_id']}")
    assert td.status_code == 200
    td_json = td.json()
    assert td_json["trade"]["trade_id"] == c1["trade_id"]
    assert len(td_json["orders"]) >= 2

    # 5) GET /api/logs returns structured log lists
    lg = client.get("/api/logs?lines=50")
    assert lg.status_code == 200
    assert "err_lines" in lg.json() and "out_lines" in lg.json()


def test_24h_quant_digest_generation_api_and_csrf(tmp_path: Path) -> None:
    daemon = CryptoDeskDaemon(
        data_dir=tmp_path / "data",
        cache_dir=tmp_path / "cache",
        plugins_dir=ROOT_DIR / "strategy" / "plugins",
    )
    daemon.bootstrap_universe(fetch_live_products=False)
    daemon._last_data_ts_ms = now_ms()
    app = create_app(
        daemon.store,
        plugins_dir=daemon.plugins_dir,
        state_provider=daemon.state_snapshot,
        command_handler=daemon.handle_command,
    )
    client = TestClient(app)
    import re as _re

    m_csrf = _re.search(r'<meta name="desk-token" content="([^"]+)"', client.get("/").text)
    assert m_csrf is not None
    csrf = m_csrf.group(1)

    # Create and close one paper trade so the 24h digest has non-empty trade attribution
    t_open = daemon.handle_command("force_paper_trade", {"underlying": "BTC", "side": "BUY", "ref_price": 95_000.0})
    assert t_open["status"] == "ok"
    pid = t_open["position_id"]
    t_close = client.post(f"/api/positions/{pid}/close", headers={CSRF_HEADER: csrf})
    assert t_close.status_code == 200 and t_close.json()["status"] == "ok"

    # 1) POST /api/digest/generate rejects missing CSRF
    assert client.post("/api/digest/generate", json={}).status_code == 403

    # 2) Valid CSRF generates and persists .json + .md in data/digests
    gen = client.post("/api/digest/generate", json={}, headers={CSRF_HEADER: csrf})
    assert gen.status_code == 200
    gdata = gen.json()
    assert gdata["status"] == "ok"
    digest = gdata["digest"]
    did = digest["digest_id"]
    assert did.startswith("digest_")
    assert digest["tier1"]["ops"]["state"] in {"CLEAN", "FIXED", "FIXED_RESTART", "ACTIVE"}
    assert digest["tier1"]["trades_count"] == 1
    assert (tmp_path / "data" / "digests" / f"{did}.json").exists()
    assert (tmp_path / "data" / "digests" / f"{did}.md").exists()

    # 3) GET /api/digest/latest returns the generated digest + archive list
    lat = client.get("/api/digest/latest")
    assert lat.status_code == 200
    ldata = lat.json()
    assert ldata["latest"]["digest_id"] == did
    assert any(item["digest_id"] == did for item in ldata["archive"])

    # 4) GET /api/digest/{digest_id} returns exact digest and blocks traversal / unknown IDs
    by_id = client.get(f"/api/digest/{did}")
    assert by_id.status_code == 200
    assert by_id.json()["digest"]["digest_id"] == did
    assert client.get("/api/digest/nonexistent_id").status_code == 404
    assert client.get("/api/digest/..%2Fconfig").status_code in {400, 404}

    # 5) GET /api/state includes latest_digest metadata for automatic dashboard popup
    snap = client.get("/api/state").json()
    ld = snap.get("latest_digest")
    assert ld is not None
    assert ld["digest_id"] == did
    assert ld["ops_badge"] == digest["tier1"]["ops"]["badge"]
    assert ld["one_big_thing"]


def test_delta_fee_accuracy_all_tiers_and_rolled_option_fallback(tmp_path: Path) -> None:
    from core.models import Position

    resolver = DeltaProductResolver()
    # 1) Offline fallback contract values match live Delta Exchange India specs
    assert resolver.resolve_perpetual("BTC").contract_value == 0.001
    assert resolver.resolve_perpetual("ETH").contract_value == 0.01
    assert resolver.resolve_perpetual("DOGE").contract_value == 100.0
    assert resolver.resolve_perpetual("SLVON").contract_value == 0.1
    assert resolver.resolve_perpetual("CRUDE").contract_value == 0.1
    assert resolver.resolve_perpetual("CRUDE").trading_symbol == "OILUSD"

    # 2) Exact tier rates + 18% GST:
    # Crypto Perp taker = 0.05% * 1.18 = 0.059%
    f_btc = calculate_delta_charges(
        spec=resolver.resolve_perpetual("BTC"),
        fill_price=100_000.0,
        qty=10,
        usd_inr_rate=85.0,
    )
    assert abs(f_btc.total_charges_inr - (100_000.0 * 10 * 0.001 * 85.0 * 0.0005 * 1.18)) < 0.001

    # Gold/Silver taker = 0.01% * 1.18 = 0.0118%
    f_slv = calculate_delta_charges(
        spec=resolver.resolve_perpetual("SLVON"),
        fill_price=40.0,
        qty=100,
        usd_inr_rate=85.0,
    )
    assert abs(f_slv.total_charges_inr - (40.0 * 100 * 0.1 * 85.0 * 0.0001 * 1.18)) < 0.001

    # Crude RWA taker = 0.02% * 1.18 = 0.0236%
    f_oil = calculate_delta_charges(
        spec=resolver.resolve_perpetual("CRUDE"),
        fill_price=70.0,
        qty=100,
        usd_inr_rate=85.0,
    )
    assert abs(f_oil.total_charges_inr - (70.0 * 100 * 0.1 * 85.0 * 0.0002 * 1.18)) < 0.001

    # Options: min(0.01% * Spot Notional, 3.5% * Premium) * 1.18
    opt_spec = resolver.resolve_atm_option("BTC", "CE", spot_price=90_000.0)
    # Uncapped case: premium $500 (3.5% = $17.5 > 0.01% * $90,000 = $9)
    f_opt_uncap = calculate_delta_charges(
        spec=opt_spec,
        fill_price=500.0,
        qty=300,
        usd_inr_rate=85.0,
        spot_price=90_000.0,
    )
    assert abs(f_opt_uncap.base_fee_inr - (90_000.0 * 300 * 0.001 * 85.0 * 0.0001)) < 0.01
    assert abs(f_opt_uncap.total_charges_inr - f_opt_uncap.base_fee_inr * 1.18) < 0.01
    # Capped case: premium $150 (3.5% * $45 = $1.575 < 0.01% * $27,000 = $2.70)
    f_opt_cap = calculate_delta_charges(
        spec=opt_spec,
        fill_price=150.0,
        qty=300,
        usd_inr_rate=85.0,
        spot_price=90_000.0,
    )
    assert abs(f_opt_cap.base_fee_inr - (150.0 * 300 * 0.001 * 85.0 * 0.035)) < 0.01

    # 3) Rolled option fallback spec on exit preserves 0.01% OPTIONS fee rate & contract_value
    daemon = CryptoDeskDaemon(
        data_dir=tmp_path / "data",
        cache_dir=tmp_path / "cache",
        plugins_dir=ROOT_DIR / "strategy" / "plugins",
    )
    rolled_pos = Position(
        position_id="pos_rolled",
        instrument_key="DELTA_OPT:C-BTC-90000-010126",
        side="BUY",
        qty=100,
        entry_price=200.0,
        opened_ts_ms=now_ms(),
        last_price=220.0,
        strategy_id="fixture_opt_directional",
        underlying="BTC",
        direction="BULL",
        instrument_type="OPTIONS",
        contract_value=0.001,
    )
    fb = daemon._fallback_spec_for_position(rolled_pos)
    assert fb.instrument_type == "OPTIONS"
    assert fb.contract_value == 0.001
    assert fb.taker_fee_rate == 0.0001


def test_smart_exits_streak_lock_regime_filter_and_scanner(tmp_path: Path) -> None:
    store = DeskStore(tmp_path / "smart.db")
    broker = PaperBroker(usd_inr_rate=85.0)
    book_mgr = PositionBook(store, usd_inr_rate=85.0)
    resolver = DeltaProductResolver()
    btc_spec = resolver.resolve_perpetual("BTC")

    # 1) Auto-breakeven on +1.2R and TIME_STOP only at full max_hold_min (DEAD_SCRATCH removed)
    t0 = now_ms() - 100 * 60_000
    sig = Signal(
        signal_id="s_be",
        strategy_id="btc_fut_trend_breakout",
        instrument_key=btc_spec.instrument_key,
        side="BUY",
        qty=2,
        ref_price=50_000.0,
        ts_ms=t0,
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.06, max_hold_min=120),
        underlying="BTC",
        direction="BULL",
        instrument_type="FUTURES",
    )
    ord1 = broker.execute_signal(sig, spec=btc_spec, ts_ms=t0)
    pos1 = book_mgr.open_position(sig, ord1, spec=btc_spec)
    # Move +1.25R -> stop_price moves above entry (+0.15% buffer)
    exits = book_mgr.mark_to_market(btc_spec.instrument_key, pos1.entry_price * 1.025, t0 + 10 * 60_000)
    assert exits == []
    stop1 = book_mgr.all_positions()[0].stop_price
    assert stop1 is not None and stop1 > pos1.entry_price

    # No premature DEAD_SCRATCH at 82m; exits cleanly on TIME_STOP at 120m
    sig2 = Signal(
        signal_id="s_hold",
        strategy_id="sol_fut_trend_breakout",
        instrument_key="DELTA_PERP:SOLUSD",
        side="BUY",
        qty=2,
        ref_price=60.0,
        ts_ms=t0,
        exit_plan=ExitPlan(sl_pct=0.03, target_pct=0.07, max_hold_min=120),
        underlying="SOL",
        direction="BULL",
        instrument_type="FUTURES",
    )
    sol_spec = resolver.resolve_perpetual("SOL")
    ord2 = broker.execute_signal(sig2, spec=sol_spec, ts_ms=t0)
    book_mgr.open_position(sig2, ord2, spec=sol_spec)
    assert book_mgr.mark_to_market("DELTA_PERP:SOLUSD", 59.95, t0 + 82 * 60_000) == []
    exits2 = book_mgr.mark_to_market("DELTA_PERP:SOLUSD", 59.95, t0 + 120 * 60_000)
    assert len(exits2) == 1 and exits2[0][1] == "TIME_STOP"

    # 2) Streak counter hard-blocks strategies after 2 consecutive losses until 00:00 UTC reset
    gate = RiskGate(initial_capital=50_000.0)
    gate.sync_utc_day("2026-12-12")
    gate.record_realized_pnl(-200.0, strategy_id="btc_fut_trend_breakout")
    gate.record_realized_pnl(-200.0, strategy_id="btc_fut_trend_breakout")
    assert "btc_fut_trend_breakout" in gate.locked_strategies()
    dec = gate.evaluate(sig, open_positions=[], contract_value=0.001)
    assert dec.allowed is False and "STRATEGY_LOSS_STREAK_LOCK" in dec.reason
    gate.sync_utc_day("2026-12-13")
    assert gate.locked_strategies() == []
    assert gate.evaluate(sig, open_positions=[], contract_value=0.001).allowed is True

    # 2b) OPTION_DUPLICATE_LOCK blocks second same-underlying same-direction option position
    from core.models import Position

    open_btc_ce = Position(
        position_id="p_opt_1",
        instrument_key="DELTA_OPT:C-BTC-95000",
        side="BUY",
        qty=5,
        entry_price=200.0,
        opened_ts_ms=now_ms(),
        last_price=200.0,
        stop_price=140.0,
        target_price=270.0,
        strategy_id="fixture_opt_directional",
        underlying="BTC",
        direction="BULL",
        instrument_type="OPTIONS",
        contract_value=0.001,
    )
    sig_opt_dup = Signal(
        signal_id="s_opt_dup",
        strategy_id="btc_opt_gamma_squeeze",
        instrument_key="DELTA_OPT:C-BTC-95000",
        side="BUY",
        qty=5,
        ref_price=200.0,
        ts_ms=now_ms(),
        exit_plan=ExitPlan(sl_pct=0.30, target_pct=0.35),
        underlying="BTC",
        direction="BULL",
        instrument_type="OPTIONS",
    )
    dec_dup = gate.evaluate(sig_opt_dup, open_positions=[open_btc_ce], contract_value=0.001)
    assert dec_dup.allowed is False and dec_dup.reason == "OPTION_DUPLICATE_LOCK:BTC:BULL"
    sig_opt_eth = Signal(
        signal_id="s_opt_eth",
        strategy_id="eth_opt_gamma_squeeze",
        instrument_key="DELTA_OPT:C-ETH-3400",
        side="BUY",
        qty=5,
        ref_price=30.0,
        ts_ms=now_ms(),
        exit_plan=ExitPlan(sl_pct=0.30, target_pct=0.35),
        underlying="ETH",
        direction="BULL",
        instrument_type="OPTIONS",
    )
    assert gate.evaluate(sig_opt_eth, open_positions=[open_btc_ce], contract_value=0.01).allowed is True

    # 3) Daemon: 39 PAPER + 7 SHADOW (full restored + Bang-On portfolio), vwap_reversion exempt from BTC 1h trend block
    daemon = CryptoDeskDaemon(
        settings=Settings(paper_allocation_trial=False),
        data_dir=tmp_path / "d2",
        cache_dir=tmp_path / "c2",
        plugins_dir=ROOT_DIR / "strategy" / "plugins",
    )
    daemon.bootstrap_universe(fetch_live_products=False)
    daemon._last_data_ts_ms = now_ms()
    snap = daemon.state_snapshot()
    assert len(snap["scanner"]) == 53
    assert sum(1 for r in snap["scanner"] if r["lifecycle_state"] == "PAPER") == 39
    assert sum(1 for r in snap["scanner"] if r["lifecycle_state"] == "SHADOW") == 14

    # BTC 1h bearish regime blocks SOL trend_breakout BULL, while allowing vwap_reversion fade & AAVE NONE gate
    daemon._regime_1h["BTC"] = {"trend": "BEAR", "ema_gap_pct": -0.005, "atr_pct": 0.003}
    daemon._regime_1h["SOL"] = {"trend": "BULL", "ema_gap_pct": 0.003, "atr_pct": 0.004}
    daemon._regime_1h["DOGE"] = {"trend": "BULL", "ema_gap_pct": 0.003, "atr_pct": 0.004}
    sol_bull = Signal(
        signal_id="s_sol",
        strategy_id="sol_fut_trend_breakout",
        instrument_key="DELTA_PERP:SOLUSD",
        side="BUY",
        qty=2,
        ref_price=60.0,
        ts_ms=now_ms(),
        underlying="SOL",
        direction="BULL",
        instrument_type="FUTURES",
    )
    pos_sol, reason_sol = daemon._process_signal(sol_bull)
    assert pos_sol is None and reason_sol == "BTC_1H_BEAR_BLOCK"

    doge_fade = Signal(
        signal_id="s_doge_fade",
        strategy_id="doge_fut_vwap_reversion",
        instrument_key="DELTA_PERP:DOGEUSD",
        side="BUY",
        qty=10,
        ref_price=0.05,
        ts_ms=now_ms(),
        underlying="DOGE",
        direction="BULL",
        instrument_type="FUTURES",
    )
    pos_doge, reason_doge = daemon._process_signal(doge_fade)
    assert pos_doge is not None and reason_doge in {"OK", "SHADOW_OK"}


def test_ws_l2_orderbook_expiry_iso_ops_health_and_recorder_replay(tmp_path: Path) -> None:
    from datetime import UTC, datetime, timedelta

    from core.models import Candle, Tick
    from core.quant_digest import _scan_ops_health
    from feed.market_recorder import MarketDataRecorder
    from replay import replay_recorded_day

    # 1) parse_delta_message supports live l2_orderbook channel payload
    _, book = parse_delta_message(
        {
            "type": "l2_orderbook",
            "symbol": "BTCUSD",
            "last_updated_at": 1_797_072_000_000_000,
            "buy": [{"limit_price": "47600.0", "size": 25}],
            "sell": [{"limit_price": "47601.5", "size": 30}],
        },
        {"BTCUSD": "DELTA_PERP:BTCUSD"},
    )
    assert book is not None and book.bid_prices == (47600.0,) and book.ask_prices == (47601.5,)

    # 2) DeltaProductResolver preserves full ISO settlement_time (fixes 12h roll offset)
    resolver = DeltaProductResolver()
    resolver.ingest_products(
        [
            {
                "symbol": "C-XAUT-3560-121226",
                "contract_type": "call_options",
                "underlying_asset": {"symbol": "XAUT"},
                "strike_price": 3560.0,
                "settlement_time": "2026-12-12T16:00:00Z",
                "id": 999,
            }
        ]
    )
    xaut_ce = resolver.resolve_atm_option("XAUT", "CE", spot_price=3560.0, min_dte_hours=0.0)
    assert xaut_ce.expiry_iso == "2026-12-12T16:00:00Z"

    # 3) _scan_ops_health ignores undated setup preamble & RuntimeWarning allocation traceback
    logs_dir = tmp_path / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    now_dt = datetime.now(UTC)
    now_local = datetime.now().astimezone()
    ts_recent = now_local.strftime("%Y-%m-%d %H:%M:%S")
    (logs_dir / "com.raj.crypto-v2.desk.err.log").write_text(
        "Traceback (most recent call last):\n"
        "  File 'run_desk.py', line 8\n"
        "ModuleNotFoundError: No module named 'uvicorn'\n"
        f"{ts_recent},000 WARNING [feed.delta_ws] Delta WS disconnected\n"
        "RuntimeWarning: Enable tracemalloc to get the object allocation traceback\n",
        encoding="utf-8",
    )
    ops = _scan_ops_health(logs_dir=logs_dir, window_start_utc=now_dt - timedelta(hours=24))
    assert ops["error_count"] == 0 and ops["state"] == "CLEAN"

    # 4) MarketDataRecorder writes zstd Parquet and replay_recorded_day replays deterministically
    rec_dir = tmp_path / "market_history"
    rec = MarketDataRecorder(rec_dir, min_snap_interval_ms=0, batch_size=1)
    base_ts = 1_797_000_000_000  # 2026-12-12 UTC
    rec.record_tick(Tick("DELTA_PERP:BTCUSD", base_ts, 47600.0, 100, 50, bid=47599.0, ask=47601.0))
    for i in range(5):
        rec.record_candle(
            Candle("DELTA_PERP:BTCUSD", 300, base_ts + i * 300_000, 47600.0, 47650.0, 47550.0, 47620.0, 20)
        )
    rec.flush()
    day_str = datetime.fromtimestamp(base_ts / 1000.0, tz=UTC).date().isoformat()
    rep = replay_recorded_day(
        market_dir=rec_dir,
        utc_day=day_str,
        plugins_dir=ROOT_DIR / "strategy" / "plugins",
        work_dir=tmp_path / "replay_out",
    )
    assert rep["events_replayed"] >= 6


def test_solo_cockpit_purges_and_diagnostics(tmp_path: Path) -> None:
    import json

    from fastapi.testclient import TestClient

    from config import ROOT_DIR, SUPPORTED_UNDERLYINGS
    from core.clock import now_ms
    from core.store import DeskStore
    from dashboard.app import create_app
    from execution.delta_live_mirror import DeltaLiveMirror

    html = (ROOT_DIR / "dashboard" / "static" / "index.html").read_text(encoding="utf-8")
    for dom_id in (
        'id="kpiCapital"',
        'id="kpiTodayPnl"',
        'id="kpiRealized"',
        'id="kpiDayFees"',
        'id="kpiTodayDd"',
        'id="laneCardsGrid"',
        'id="openPosBody"',
        'id="kpiLossBufSub"',
        'id="slRiskFill"',
        'id="kpiCorr"',
        'id="kpiPulseSub"',
        'id="btnCmdPalette"',
        'id="btnTopbarRestart"',
        'id="feedAlertPopup"',
        'id="btnPauseDesk"',
        'id="btnAllTrades"',
        'id="heroEngineSplit"',
        'id="telemetryDetails"',
        'id="capBarMarginVal"',
        'id="capBarOpenRiskVal"',
        'id="instDiagCards"',
        'id="instDiagSummaryPills"',
        'id="deltaLastSyncSub"',
        'id="badgeShadow"',
        'id="shadowCountPill"',
        'class="card card-muted-hover"',
    ):
        assert dom_id in html

    # Confirm Pause Desk lives under Delta (Live) tab and not inside global header
    topbar_html = html.split("</header>", 1)[0]
    assert 'id="btnPauseDesk"' not in topbar_html
    assert 'id="btnPauseDesk"' in html.split('id="tab-mirror"', 1)[1]

    # Verify purged cards and removed topbar clutter are completely absent
    for removed in (
        'id="poolPill"',
        'id="feedPill"',
        'id="btnSoundToggle"',
        'id="heroPnlChart"',
        'id="kpiUnrealized"',
        'id="focusChartCard"',
        'id="focusChartCanvas"',
        'id="focusTfPills"',
        'id="btnFocusToggle"',
        'id="liveScannerBody"',
        'id="ordersBody"',
        'id="equityDrawdownChart"',
        'id="wbStrategySelect"',
        'id="wbFieldsGrid"',
        'id="labRunsBody"',
        'id="labGraveyardBody"',
    ):
        assert removed not in html

    store = DeskStore(tmp_path / "cockpit.db")
    # Seed a persisted wallet sync event and confirm DeltaLiveMirror hydrates it on startup
    store.execute(
        "INSERT INTO events (topic, payload_json, ts_ms) VALUES (?, ?, ?)",
        ("wallet_sync", json.dumps({"wallet_balance_inr": 12450.5, "usd_inr_rate": 86.2}), now_ms()),
    )
    mirror = DeltaLiveMirror(store, api_key="k", api_secret="s")
    assert mirror.last_wallet_inr == 12450.5
    assert mirror.usd_inr_rate == 86.2
    assert mirror.last_sync_ts_ms > 0

    app = create_app(store, plugins_dir=ROOT_DIR / "strategy" / "plugins")
    client = TestClient(app)

    # GET / serves cache-busted static asset URLs with no-store so browser never runs stale JS after edits
    idx_resp = client.get("/")
    assert "no-store" in idx_resp.headers.get("cache-control", "")
    idx_html = idx_resp.text
    assert "/static/dashboard.js?v=" in idx_html
    assert "/static/dashboard.css?v=" in idx_html

    # /api/health and /api/state include non-empty boot_id for clean restart polling
    health = client.get("/api/health").json()
    assert health.get("boot_id")

    # /api/market/candles must be purged (404)
    assert client.get("/api/market/candles?symbol=BTC&tf=5m").status_code == 404

    # /api/state returns 11-instrument quant diagnostics, boot_id, and omits equity_drawdown
    state_resp = client.get("/api/state")
    assert state_resp.status_code == 200
    snap = state_resp.json()
    assert snap.get("boot_id") == health["boot_id"]
    assert "equity_drawdown" not in snap
    diags = snap["attribution"]["instrument_diagnostics"]
    assert len(diags) == len(SUPPORTED_UNDERLYINGS)
    assert all("status" in d and "diagnosis" in d and "fee_drag_pct" in d for d in diags)
    assert "day_charges_inr" in snap["kpis"]
    assert "FUTURES" in snap["kpis"]["day_by_type"] and "OPTIONS" in snap["kpis"]["day_by_type"]

    # Enriched open position includes capital/margin, leverage, and honest lock floor fields
    from dashboard.app import _enrich_position_metrics

    enriched = _enrich_position_metrics(
        {
            "position_id": "p_test",
            "side": "SELL",
            "instrument_type": "FUTURES",
            "qty": 6,
            "contract_value": 1.0,
            "entry_price": 57.7849,
            "last_price": 57.998,
            "stop_price": 59.634,
            "initial_stop_price": 59.634,
            "target_price": 53.451,
            "trail_activate_pct": 0.02,
            "trail_step_pct": 0.009,
        },
        usd_inr_rate=85.0,
    )
    assert enriched["leverage_x"] > 10.0 and enriched["leverage_x"] <= 20.0
    assert enriched["notional_inr"] > 0 and enriched["margin_used_inr"] > 0
    assert enriched["margin_used_inr"] == round(enriched["notional_inr"] / enriched["leverage_x"], 2)
    assert enriched["trail_trigger_price"] < 57.7849
    assert enriched["planned_lock_floor_inr"] > 0
    assert enriched["locked_profit_inr"] is None


def test_rich_ws_telemetry_mfe_mae_context_and_l2_replay(tmp_path: Path) -> None:
    import json
    from datetime import UTC, datetime

    from core.models import BookSnapshot, Candle
    from feed.market_recorder import MarketDataRecorder
    from replay import replay_recorded_day

    # 1) parse_delta_message extracts contract volume/OI, mark_basis, oi_change_6h, bid_iv/ask_iv
    t_opt, _ = parse_delta_message(
        {
            "type": "v2/ticker",
            "symbol": "C-BTC-47800-131226",
            "close": "340.0",
            "volume": 122775,
            "oi_contracts": 41937,
            "mark_basis": "-0.0005",
            "oi_change_usd_6h": "1469090.98",
            "quotes": {"best_bid": "338", "best_ask": "341", "mark_iv": "0.374", "bid_iv": "0.372", "ask_iv": "0.376"},
        },
        {"C-BTC-47800-131226": "DELTA_OPT:C-BTC-47800-131226"},
    )
    assert t_opt is not None
    assert t_opt.volume == 122775 and t_opt.oi == 41937
    assert t_opt.bid_iv == 0.372 and t_opt.ask_iv == 0.376
    assert t_opt.mark_basis == -0.0005 and t_opt.oi_change_6h_usd == 1469090.98

    # 2) PositionBook persists MFE%, MAE%, R-multiple, entry_context, and exit_context
    store = DeskStore(tmp_path / "forensics.db")
    broker = PaperBroker(usd_inr_rate=85.0)
    book_mgr = PositionBook(store, usd_inr_rate=85.0)
    resolver = DeltaProductResolver()
    btc_spec = resolver.resolve_perpetual("BTC")
    t0 = now_ms()
    sig = Signal(
        signal_id="s_f1",
        strategy_id="btc_fut_trend_breakout",
        instrument_key=btc_spec.instrument_key,
        side="BUY",
        qty=2,
        ref_price=50_000.0,
        ts_ms=t0,
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.05, max_hold_min=240),
        underlying="BTC",
        direction="BULL",
        instrument_type="FUTURES",
    )
    o_in = broker.execute_signal(sig, spec=btc_spec, ts_ms=t0)
    pos = book_mgr.open_position(
        sig,
        o_in,
        spec=btc_spec,
        entry_context={"reg_1h_trend": "BULL", "spread_bps": 1.2},
    )
    assert pos.initial_risk_inr > 0.0
    book_mgr.mark_to_market(btc_spec.instrument_key, o_in.price * 0.99, t0 + 60_000)  # 1% adverse (MAE)
    book_mgr.mark_to_market(btc_spec.instrument_key, o_in.price * 1.03, t0 + 120_000)  # 3% favorable (MFE)
    o_out = broker.execute_exit(
        instrument_key=pos.instrument_key,
        side=pos.side,
        qty=pos.qty,
        ref_price=o_in.price * 1.02,
        ts_ms=t0 + 180_000,
        spec=btc_spec,
    )
    tr = book_mgr.close_position(pos.position_id, o_out, "MANUAL_EXIT", exit_context={"reg_1h_trend": "BULL"})
    assert tr is not None
    assert tr.mfe_pct >= 2.9 and tr.mae_pct >= 0.9
    assert tr.r_multiple > 0.5
    assert json.loads(tr.entry_context_json)["reg_1h_trend"] == "BULL"
    assert json.loads(tr.exit_context_json)["initial_risk_inr"] == pos.initial_risk_inr
    db_row = store.query("SELECT mfe_pct, mae_pct, r_multiple, entry_context_json FROM trades")[0]
    assert db_row["mfe_pct"] >= 2.9 and db_row["mae_pct"] >= 0.9

    # 3) MarketDataRecorder persists 1m candles & top-5 L2 book ladder JSON for replay
    rec_dir = tmp_path / "mh"
    rec = MarketDataRecorder(rec_dir, min_snap_interval_ms=0, batch_size=1)
    b0 = 1_797_000_000_000
    rec.record_book(
        BookSnapshot(
            "DELTA_PERP:BTCUSD",
            b0,
            bid_prices=(47600.0, 47599.0),
            bid_qtys=(50, 100),
            ask_prices=(47601.0, 47602.0),
            ask_qtys=(40, 80),
        )
    )
    t_opt2 = parse_delta_message(
        {
            "type": "v2/ticker",
            "symbol": "BTCUSD",
            "close": "47600.5",
            "size": 500,
            "oi_contracts": 100,
            "timestamp": b0 * 1000,
        },
        {"BTCUSD": "DELTA_PERP:BTCUSD"},
    )[0]
    assert t_opt2 is not None
    rec.record_tick(t_opt2)
    rec.record_candle(Candle("DELTA_PERP:BTCUSD", 60, b0, 47600.0, 47610.0, 47590.0, 47605.0, 10))
    rec.flush()
    day_utc = datetime.fromtimestamp(b0 / 1000.0, tz=UTC).date().isoformat()
    rep = replay_recorded_day(
        market_dir=rec_dir,
        utc_day=day_utc,
        plugins_dir=ROOT_DIR / "strategy" / "plugins",
        work_dir=tmp_path / "rep_out",
    )
    assert rep["events_replayed"] >= 2


def test_quant_fixes_auto_be_atr_caps_and_isolated_shadow_execution(tmp_path: Path) -> None:
    import asyncio

    from core.models import Candle, Tick
    from strategy.plugins._engines import (
        FuturesTrendBreakoutStrategy,
        OptionsDirectionalMomentumStrategy,
    )

    # 1) Futures Auto-BE triggers at +0.80R (not +0.70R); Options stays at +1.20R; custom auto_be_r overrides work
    store = DeskStore(tmp_path / "be.db")
    broker = PaperBroker(usd_inr_rate=85.0)
    book_mgr = PositionBook(store, usd_inr_rate=85.0)
    resolver = DeltaProductResolver()
    btc_spec = resolver.resolve_perpetual("BTC")
    t0 = now_ms()

    sig_fut = Signal(
        signal_id="s_be_fut",
        strategy_id="btc_fut_trend_breakout",
        instrument_key=btc_spec.instrument_key,
        side="BUY",
        qty=1,
        ref_price=50_000.0,
        ts_ms=t0,
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.06, max_hold_min=240),
        underlying="BTC",
        direction="BULL",
        instrument_type="FUTURES",
    )
    ord_fut = broker.execute_signal(sig_fut, spec=btc_spec, ts_ms=t0)
    pos_fut = book_mgr.open_position(sig_fut, ord_fut, spec=btc_spec)
    orig_stop = pos_fut.stop_price
    # +1.00R (+2.0%) -> should NOT move stop to BE yet (default is +1.20R)
    book_mgr.mark_to_market(btc_spec.instrument_key, pos_fut.entry_price * 1.020, t0 + 60_000)
    assert book_mgr.all_positions()[0].stop_price == orig_stop
    # +1.25R (+2.5%) -> triggers Futures Auto-BE (+1.20R)
    book_mgr.mark_to_market(btc_spec.instrument_key, pos_fut.entry_price * 1.025, t0 + 120_000)
    stop_fut = book_mgr.all_positions()[0].stop_price
    assert stop_fut is not None and stop_fut > pos_fut.entry_price

    # 1b) Variable ATR-adaptive ExitPlan tightens to 0.85x in calm markets and widens to 1.20x in volatile markets
    base_ep = ExitPlan(sl_pct=0.018, target_pct=0.036, trail_activate_pct=0.0198, trail_step_pct=0.009)
    strat = FuturesTrendBreakoutStrategy(
        strategy_id="btc_fut_trend_breakout",
        underlying="BTC",
        instrument_type="FUTURES",
        perp_key=btc_spec.instrument_key,
        timeframe_sec=900,
        exit_plan=base_ep,
    )
    for i in range(20):
        strat._candles.append(Candle(btc_spec.instrument_key, 900, t0 + i * 900_000, 50000, 50025, 49975, 50000, 10))
    calm_ep, calm_ratio, _ = strat._resolve_adaptive_exit_plan(50000.0)
    assert calm_ratio == 0.85
    assert calm_ep.sl_pct == round(base_ep.sl_pct * 0.85, 5)
    assert calm_ep.target_pct == round(base_ep.target_pct * 0.85, 5)
    strat._candles.clear()
    for i in range(20):
        strat._candles.append(Candle(btc_spec.instrument_key, 900, t0 + i * 900_000, 50000, 50500, 49500, 50000, 10))
    vol_ep, vol_ratio, _ = strat._resolve_adaptive_exit_plan(50000.0)
    assert vol_ratio == 1.20
    assert vol_ep.sl_pct == round(base_ep.sl_pct * 1.20, 5)
    assert vol_ep.target_pct == round(base_ep.target_pct * 1.20, 5)

    # Custom auto_be_r=1.2 override (like sh_v1) does NOT trigger at +0.90R
    eth_spec = resolver.resolve_perpetual("ETH")
    sig_v1 = Signal(
        signal_id="s_be_v1",
        strategy_id="eth_fut_trend_breakout_sh_v1",
        instrument_key=eth_spec.instrument_key,
        side="BUY",
        qty=1,
        ref_price=3_000.0,
        ts_ms=t0,
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.06, max_hold_min=240, auto_be_r=1.2),
        underlying="ETH",
        direction="BULL",
        instrument_type="FUTURES",
    )
    ord_v1 = broker.execute_signal(sig_v1, spec=eth_spec, ts_ms=t0)
    pos_v1 = book_mgr.open_position(sig_v1, ord_v1, spec=eth_spec)
    orig_v1_stop = pos_v1.stop_price
    book_mgr.mark_to_market(eth_spec.instrument_key, pos_v1.entry_price * 1.018, t0 + 60_000)
    assert next(p for p in book_mgr.all_positions() if p.position_id == pos_v1.position_id).stop_price == orig_v1_stop

    # Options default stays +1.20R (does not trigger at +0.90R)
    opt_spec = resolver.resolve_atm_option("BTC", "CE", spot_price=50_000.0)
    sig_opt = Signal(
        signal_id="s_be_opt",
        strategy_id="fixture_opt_directional",
        instrument_key=opt_spec.instrument_key,
        side="BUY",
        qty=1,
        ref_price=200.0,
        ts_ms=t0,
        exit_plan=ExitPlan(sl_pct=0.20, target_pct=0.60, max_hold_min=120),
        underlying="BTC",
        direction="BULL",
        instrument_type="OPTIONS",
    )
    ord_opt = broker.execute_signal(sig_opt, spec=opt_spec, ts_ms=t0, spot_price=50_000.0)
    pos_opt = book_mgr.open_position(sig_opt, ord_opt, spec=opt_spec)
    orig_opt_stop = pos_opt.stop_price
    book_mgr.mark_to_market(opt_spec.instrument_key, pos_opt.entry_price * 1.18, t0 + 60_000)
    assert next(p for p in book_mgr.all_positions() if p.position_id == pos_opt.position_id).stop_price == orig_opt_stop

    # 2) Upper ATR exhaustion caps block over-extended breakouts/impulses while 0.0 (uncapped) allows them
    base_ts = 1_797_000_000_000
    fut_capped = FuturesTrendBreakoutStrategy(
        strategy_id="btc_fut_trend_breakout",
        underlying="BTC",
        instrument_type="FUTURES",
        perp_key="DELTA_PERP:BTCUSD",
        timeframe_sec=900,
        fast_ema=3,
        slow_ema=5,
        breakout_lookback=5,
        min_atr_pct=0.0005,
        max_ext_atr=2.2,
        cooldown_bars=1,
    )
    fut_uncapped = FuturesTrendBreakoutStrategy(
        strategy_id="btc_fut_trend_breakout_sh_v1",
        underlying="BTC",
        instrument_type="FUTURES",
        perp_key="DELTA_PERP:BTCUSD",
        timeframe_sec=900,
        fast_ema=3,
        slow_ema=5,
        breakout_lookback=5,
        min_atr_pct=0.0005,
        max_ext_atr=0.0,
        cooldown_bars=1,
    )
    for i in range(16):
        # Gentle drift inside a tight ceiling so no breakout triggers during warmup
        base_p = 50000.0 + (i % 3) * 10.0
        c = Candle("DELTA_PERP:BTCUSD", 900, base_ts + i * 900_000, base_p, 50080.0, 49960.0, base_p + 15.0, 100)
        fut_capped.on_candle(c)
        fut_uncapped.on_candle(c)
    huge_bar = Candle("DELTA_PERP:BTCUSD", 900, base_ts + 16 * 900_000, 50040.0, 52000.0, 50030.0, 51900.0, 500)
    _b_huge = BookSnapshot(
        instrument_key="DELTA_PERP:BTCUSD",
        ts_ms=base_ts + 16 * 900_000,
        bid_prices=(51899.0,),
        bid_qtys=(5000,),
        ask_prices=(51901.0,),
        ask_qtys=(5000,),
    )
    fut_capped.on_book(_b_huge)
    fut_uncapped.on_book(_b_huge)
    assert fut_capped.on_candle(huge_bar) is None
    assert fut_uncapped.on_candle(huge_bar) is not None

    opt_capped = OptionsDirectionalMomentumStrategy(
        strategy_id="fixture_opt_directional",
        underlying="BTC",
        instrument_type="OPTIONS",
        perp_key="DELTA_PERP:BTCUSD",
        ce_key="DELTA_OPT:C-BTC-50000-121226",
        pe_key="DELTA_OPT:P-BTC-50000-121226",
        fast_ema=3,
        slow_ema=5,
        impulse_atr_mult=0.5,
        max_impulse_atr_mult=2.2,
        cooldown_bars=1,
    )
    opt_uncapped = OptionsDirectionalMomentumStrategy(
        strategy_id="fixture_opt_uncapped",
        underlying="BTC",
        instrument_type="OPTIONS",
        perp_key="DELTA_PERP:BTCUSD",
        ce_key="DELTA_OPT:C-BTC-50000-121226",
        pe_key="DELTA_OPT:P-BTC-50000-121226",
        fast_ema=3,
        slow_ema=5,
        impulse_atr_mult=0.5,
        max_impulse_atr_mult=0.0,
        cooldown_bars=1,
    )
    for i in range(16):
        c = Candle(
            "DELTA_PERP:BTCUSD",
            300,
            base_ts + i * 300_000,
            50000 + i * 20,
            50060 + i * 20,
            49980 + i * 20,
            50040 + i * 20,
            100,
        )
        opt_capped.on_candle(c)
        opt_uncapped.on_candle(c)
    opt_tick = Tick("DELTA_OPT:C-BTC-50000-121226", base_ts + 16 * 300_000, 150.0, 10, 50, bid=149.5, ask=150.5)
    opt_capped.on_tick(opt_tick)
    opt_uncapped.on_tick(opt_tick)
    blowoff = Candle("DELTA_PERP:BTCUSD", 300, base_ts + 16 * 300_000, 50360.0, 52500.0, 50350.0, 52400.0, 500)
    assert opt_capped.on_candle(blowoff) is None
    assert opt_uncapped.on_candle(blowoff) is not None

    # 3) Isolated SHADOW execution in daemon -> shadow_desk.db only, Paper pool & RiskGate untouched
    daemon = CryptoDeskDaemon(
        data_dir=tmp_path / "sh_data",
        cache_dir=tmp_path / "sh_cache",
        plugins_dir=ROOT_DIR / "strategy" / "plugins",
    )
    daemon.bootstrap_universe(fetch_live_products=False)
    daemon._last_data_ts_ms = now_ms()
    sh_sig = Signal(
        signal_id="s_shadow_1",
        strategy_id="btc_fut_trend_breakout_sh_v1",
        instrument_key=btc_spec.instrument_key,
        side="BUY",
        qty=1,
        ref_price=50_000.0,
        ts_ms=now_ms(),
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.04, auto_be_r=1.2),
        underlying="BTC",
        direction="BULL",
        instrument_type="FUTURES",
    )
    spos, sreason = daemon._process_signal(sh_sig)
    assert spos is not None and sreason == "SHADOW_OK"
    assert len(daemon.shadow_book.all_positions()) == 1
    assert len(daemon.position_book.all_positions()) == 0
    assert daemon.risk_gate.daily_realized_pnl == 0.0

    app = create_app(
        daemon.store,
        plugins_dir=daemon.plugins_dir,
        state_provider=daemon.state_snapshot,
        command_handler=daemon.handle_command,
    )
    client = TestClient(app)
    snap1 = client.get("/api/state").json()
    assert snap1["shadow_open_count"] == 1
    sh_meta = next(s for s in snap1["strategies"] if s["strategy_id"] == "btc_fut_trend_breakout_sh_v1")
    assert sh_meta["telemetry"]["open_positions"] == 1

    # Hit target via on_tick -> closes shadow position cleanly in shadow_desk.db without touching Paper trades
    assert spos.target_price is not None
    asyncio.run(daemon.on_tick(Tick(btc_spec.instrument_key, now_ms() + 60_000, spos.target_price + 50.0, 10, 50)))
    assert len(daemon.shadow_book.all_positions()) == 0
    assert len(daemon.shadow_store.query("SELECT * FROM trades")) == 1
    assert len(daemon.store.query("SELECT * FROM trades")) == 0
    assert daemon.risk_gate.daily_realized_pnl == 0.0
    snap2 = client.get("/api/state").json()
    assert snap2["shadow_open_count"] == 0
    sh_meta2 = next(s for s in snap2["strategies"] if s["strategy_id"] == "btc_fut_trend_breakout_sh_v1")
    assert sh_meta2["telemetry"]["trades"] == 1


def test_bar_builder_tracks_rolling_24h_volume_dips() -> None:
    """Rolling 24h volume fluctuations must accumulate positive steps instead of locking at 0."""
    from core.models import Tick
    from feed.bar_builder import BarBuilder

    bb = BarBuilder(timeframes_sec=(60,))
    t0 = 1_700_000_040_000  # inside 60s bucket 1_700_000_040_000
    assert bb.on_tick(Tick("DELTA_PERP:BTCUSD", t0, 50_000.0, volume=1000, oi=100)) == []
    # Rolling 24h volume drops (-20), rises (+15), drops (-5), rises (+30) => +45 net positive
    assert bb.on_tick(Tick("DELTA_PERP:BTCUSD", t0 + 5_000, 50_010.0, volume=980, oi=101)) == []
    assert bb.on_tick(Tick("DELTA_PERP:BTCUSD", t0 + 10_000, 50_020.0, volume=995, oi=102)) == []
    assert bb.on_tick(Tick("DELTA_PERP:BTCUSD", t0 + 15_000, 50_005.0, volume=990, oi=102)) == []
    assert bb.on_tick(Tick("DELTA_PERP:BTCUSD", t0 + 20_000, 50_030.0, volume=1020, oi=103)) == []

    # Roll into next minute with +15 opening delta, then +20 inside bar 2
    closed1 = bb.on_tick(Tick("DELTA_PERP:BTCUSD", t0 + 60_000, 50_040.0, volume=1035, oi=104))
    assert len(closed1) == 1
    assert closed1[0].volume == 45
    assert closed1[0].open == 50_000.0
    assert closed1[0].high == 50_030.0
    assert closed1[0].low == 50_000.0
    assert closed1[0].close == 50_030.0

    assert bb.on_tick(Tick("DELTA_PERP:BTCUSD", t0 + 65_000, 50_050.0, volume=1055, oi=105)) == []
    closed2 = bb.on_tick(Tick("DELTA_PERP:BTCUSD", t0 + 120_000, 50_060.0, volume=1050, oi=105))
    assert len(closed2) == 1
    assert closed2[0].volume == 35


def test_options_exit_context_uses_contract_spread_not_perp(tmp_path: Path) -> None:
    """Options trade exit context must record option bid/ask spread rather than Perp telemetry."""
    import json

    import pytest

    from core.models import BookSnapshot, Tick

    daemon = CryptoDeskDaemon(
        data_dir=tmp_path / "opt_ctx_data",
        cache_dir=tmp_path / "opt_ctx_cache",
        plugins_dir=ROOT_DIR / "strategy" / "plugins",
    )
    daemon.bootstrap_universe(fetch_live_products=False)
    daemon._last_data_ts_ms = now_ms()
    opt_spec = daemon.resolver.resolve_atm_option("BTC", "CE")

    # Seed tight Perp telemetry (0.10 bps) vs wide Option contract L1/L2 (bid=190, ask=210 => 1000 bps)
    daemon._market_telemetry["BTC"] = {
        "ltp": 50_000.0,
        "spread_bps": 0.1,
        "bid_qty": 999,
        "ask_qty": 888,
        "basis_bps": 1.5,
        "funding_rate": 0.0001,
    }
    ts = now_ms()
    daemon._last_ticks[opt_spec.instrument_key] = Tick(
        instrument_key=opt_spec.instrument_key,
        ts_ms=ts,
        ltp=200.0,
        volume=500,
        oi=120,
        bid=190.0,
        ask=210.0,
        iv=0.55,
        delta=0.48,
        gamma=0.002,
        theta=-12.0,
        vega=9.5,
        bid_iv=0.53,
        ask_iv=0.57,
    )
    daemon._books[opt_spec.instrument_key] = BookSnapshot(
        instrument_key=opt_spec.instrument_key,
        ts_ms=ts,
        bid_prices=(190.0, 188.0),
        bid_qtys=(12, 20),
        ask_prices=(210.0, 212.0),
        ask_qtys=(15, 25),
    )
    sig = Signal(
        signal_id="s_opt_ctx_1",
        strategy_id="fixture_opt_directional",
        instrument_key=opt_spec.instrument_key,
        side="BUY",
        qty=2,
        ref_price=200.0,
        ts_ms=ts,
        exit_plan=ExitPlan(sl_pct=0.25, target_pct=0.5, max_spread_bps=1500.0),
        underlying="BTC",
        direction="BULL",
        instrument_type="OPTIONS",
    )
    pos, reason = daemon._process_signal(sig, apply_smart_filters=False)
    assert pos is not None and reason == "OK"

    trade = daemon._close_position(pos.position_id, "MANUAL_EXIT")
    assert trade is not None
    rows = daemon.store.query(
        "SELECT entry_context_json, exit_context_json FROM trades WHERE trade_id = ?",
        (trade.trade_id,),
    )
    assert len(rows) == 1
    entry_ctx = json.loads(rows[0]["entry_context_json"])
    exit_ctx = json.loads(rows[0]["exit_context_json"])
    assert entry_ctx["spread_bps"] == pytest.approx(1000.0, rel=1e-2)
    assert exit_ctx["spread_bps"] == pytest.approx(1000.0, rel=1e-2)
    assert exit_ctx["top5_bid_qty"] == 32
    assert exit_ctx["top5_ask_qty"] == 40
    assert exit_ctx["opt_iv"] == pytest.approx(0.55)

    # Without an Option book or bid/ask tick, options context must omit spread/depth instead of copying Perp 0.1 bps
    daemon._books.pop(opt_spec.instrument_key, None)
    daemon._last_ticks.pop(opt_spec.instrument_key, None)
    no_quote_ctx = daemon._collect_trade_context(
        underlying="BTC",
        instrument_key=opt_spec.instrument_key,
        instrument_type="OPTIONS",
    )
    assert "spread_bps" not in no_quote_ctx
    assert "top5_bid_qty" not in no_quote_ctx
    assert "top5_ask_qty" not in no_quote_ctx


def test_restart_banner_persists_across_refresh_until_restart(tmp_path: Path, monkeypatch) -> None:
    """When code changes on disk, GET / must render the restart banner visible immediately across refreshes."""
    from fastapi.testclient import TestClient

    import dashboard.app as dash_app
    from config import ROOT_DIR
    from core.store import DeskStore

    calls = {"n": 0}
    real_scan = dash_app._scan_code_mtimes

    def fake_scan(root):
        m = real_scan(root)
        calls["n"] += 1
        if calls["n"] >= 2 and m:
            first_key = next(iter(m.keys()))
            m[first_key] = m[first_key] + 1
        return m

    monkeypatch.setattr(dash_app, "_scan_code_mtimes", fake_scan)
    store = DeskStore(tmp_path / "banner.db")
    app = dash_app.create_app(store, plugins_dir=ROOT_DIR / "strategy" / "plugins")
    client = TestClient(app)

    # Refresh after disk change: banner is immediately visible (no hidden class) on GET /
    r1 = client.get("/")
    assert 'id="codeChangeBanner" class="code-change-banner"' in r1.text
    assert 'id="codeChangeBanner" class="code-change-banner hidden"' not in r1.text

    # Subsequent refresh stays visible too
    r2 = client.get("/")
    assert 'id="codeChangeBanner" class="code-change-banner"' in r2.text
    assert client.get("/api/state").json()["code_changed"] is True


def test_audit_regressions_live_fx_mirror_capital_replay_funding_and_backtest(tmp_path: Path) -> None:
    import inspect
    import tomllib
    from datetime import UTC, datetime

    import backtest_delta
    from config import DEFAULT_CAPITAL_POOL
    from core.models import Tick
    from dashboard.app import _compute_funding_telemetry
    from feed.market_recorder import MarketDataRecorder
    from replay import replay_recorded_day

    # 1) _compute_funding_telemetry respects live usd_inr_rate
    pos = [
        {
            "underlying": "BTC",
            "instrument_type": "FUTURES",
            "last_price": 100_000.0,
            "qty": 10,
            "contract_value": 0.001,
            "side": "BUY",
        }
    ]
    mkt = {"BTC": {"funding_rate": 0.001}}
    ft_85 = _compute_funding_telemetry(mkt, pos, usd_inr_rate=85.0)
    ft_90 = _compute_funding_telemetry(mkt, pos, usd_inr_rate=90.0)
    assert ft_85["projected_net_inr"] == -85.0
    assert ft_90["projected_net_inr"] == -90.0

    # 2) DeltaLiveMirror.mirror_order defaults to DEFAULT_CAPITAL_POOL (₹50,000)
    sig_mirror = inspect.signature(DeltaLiveMirror.mirror_order)
    assert sig_mirror.parameters["paper_capital"].default == DEFAULT_CAPITAL_POOL

    # 3) backtest_delta ENGINE_MAP covers all 39 PAPER cartridges and ignores SHADOW
    paper_ids = []
    for p in sorted((ROOT_DIR / "strategy" / "plugins").glob("*.toml")):
        cfg = tomllib.loads(p.read_text(encoding="utf-8"))
        if str(cfg.get("lifecycle_state") or "PAPER").upper() != "SHADOW":
            paper_ids.append(cfg["strategy_id"])
    assert len(paper_ids) == 39
    assert set(paper_ids).issubset(set(backtest_delta.ENGINE_MAP.keys()))

    # 4) replay_recorded_day handles 08:00 UTC funding boundary + UTC rollover cleanly
    rec_dir = tmp_path / "mh_fund"
    rec = MarketDataRecorder(rec_dir, min_snap_interval_ms=0, batch_size=1)
    t_08 = int(datetime(2026, 12, 12, 8, 0, 0, tzinfo=UTC).timestamp() * 1000)
    rec.record_tick(Tick("DELTA_PERP:BTCUSD", t_08, 50_000.0, 100, 50, bid=49_999.0, ask=50_001.0, funding_rate=0.0002))
    rec.flush()
    rep = replay_recorded_day(
        market_dir=rec_dir,
        utc_day="2026-12-12",
        plugins_dir=ROOT_DIR / "strategy" / "plugins",
        work_dir=tmp_path / "rep_fund",
    )
    assert rep["events_replayed"] == 1


def test_options_trend_breakout_and_l2_obi_wall_guard() -> None:
    """Verify new 15m OptionsTrendBreakoutStrategy plus L2 OBI wall & option delta guards."""
    from core.models import BookSnapshot, Candle, Tick
    from strategy.plugins._engines import OptionsTrendBreakoutStrategy

    strat = OptionsTrendBreakoutStrategy(
        strategy_id="btc_opt_trend_breakout",
        underlying="BTC",
        instrument_type="OPTIONS",
        perp_key="DELTA_PERP:BTCUSD",
        ce_key="DELTA_OPT:C-BTC-48200-131226",
        pe_key="DELTA_OPT:P-BTC-48200-131226",
        timeframe_sec=900,
        fast_ema=5,
        slow_ema=12,
        breakout_lookback=8,
        min_atr_pct=0.001,
        min_body_atr=0.3,
        min_vol_mult=1.2,
        max_opposing_obi=0.45,
        cooldown_bars=1,
    )
    t0 = 1_797_000_000_000
    for i in range(22):
        # Gentle range/uptrend consolidation before breakout
        px = 48_000.0 + (i * 15.0)
        assert (
            strat.on_candle(
                Candle("DELTA_PERP:BTCUSD", 900, t0 + i * 900_000, px, px + 70.0, px - 50.0, px + 10.0, 100)
            )
            is None
        )

    # 1) Opposing L2 ask wall (top5 OBI = -0.60) + illiquid OTM delta=0.12 must reject breakout
    strat.on_book(
        BookSnapshot(
            "DELTA_PERP:BTCUSD",
            t0 + 22 * 900_000,
            bid_prices=(48_400.0,),
            bid_qtys=(200,),
            ask_prices=(48_401.0,),
            ask_qtys=(800,),
        )
    )
    strat.on_tick(
        Tick(
            "DELTA_OPT:C-BTC-48200-131226",
            t0 + 22 * 900_000,
            260.0,
            50,
            100,
            bid=259.0,
            ask=261.0,
            delta=0.12,
        )
    )
    assert (
        strat.on_candle(
            Candle("DELTA_PERP:BTCUSD", 900, t0 + 22 * 900_000, 48_350.0, 48_520.0, 48_340.0, 48_500.0, 200)
        )
        is None
    )

    # 2) Balanced/bid-supported L2 OBI (+0.50) + healthy ATM delta=0.48 emits BUY CE cleanly
    strat.on_book(
        BookSnapshot(
            "DELTA_PERP:BTCUSD",
            t0 + 23 * 900_000,
            bid_prices=(48_550.0,),
            bid_qtys=(750,),
            ask_prices=(48_551.0,),
            ask_qtys=(250,),
        )
    )
    strat.on_tick(
        Tick(
            "DELTA_OPT:C-BTC-48200-131226",
            t0 + 23 * 900_000,
            310.0,
            80,
            120,
            bid=309.0,
            ask=311.0,
            delta=0.48,
            iv=0.35,
        )
    )
    sig = strat.on_candle(
        Candle("DELTA_PERP:BTCUSD", 900, t0 + 23 * 900_000, 48_500.0, 48_720.0, 48_495.0, 48_700.0, 250)
    )
    assert sig is not None
    assert sig.instrument_key == "DELTA_OPT:C-BTC-48200-131226"
    assert sig.side == "BUY"
    assert sig.direction == "BULL"
    assert sig.ref_price == 310.0
    assert sig.meta["reason"] == "opt_trend_breakout_ce"
    assert sig.meta["opt_delta"] == "+0.480"


def test_sl_safe_isolated_leverage_margin_and_live_sync(tmp_path: Path) -> None:
    from core.utils import compute_isolated_margin_pct
    from execution.delta_live_mirror import DeltaLiveMirror

    # 1) Tight-SL BTC perp gets capped at 20x (5.0% IM), never forced down to 8x (12.5%)
    assert (
        compute_isolated_margin_pct(
            instrument_type="FUTURES",
            sl_pct=0.0175,
            initial_margin_pct=0.005,
            maintenance_margin_pct=0.0025,
        )
        == 0.05
    )
    # 2) Wide-SL ETH 4h inside-bar (4.8% SL) steps down to keep liquidation > 2x SL away
    wide_im = compute_isolated_margin_pct(
        instrument_type="FUTURES",
        sl_pct=0.048,
        initial_margin_pct=0.005,
        maintenance_margin_pct=0.0025,
    )
    assert abs(wide_im - 0.0985) < 1e-6  # ~10.15x isolated leverage
    # 3) High exchange-margin product (ZEC 5% IM / 2.5% MM) respects 2*SL + MM buffer
    zec_im = compute_isolated_margin_pct(
        instrument_type="FUTURES",
        sl_pct=0.0459,
        initial_margin_pct=0.05,
        maintenance_margin_pct=0.025,
    )
    assert abs(zec_im - (0.0459 * 2.0 + 0.025)) < 1e-6
    # 4) Options always require 100% premium margin
    assert compute_isolated_margin_pct(instrument_type="OPTIONS", sl_pct=0.30) == 1.0

    # 5) PositionBook stores, hydrates, and exposes per-position isolated leverage & safe liquidation price
    store = DeskStore(tmp_path / "lev_pos.db")
    broker = PaperBroker(usd_inr_rate=85.0)
    book = PositionBook(store, usd_inr_rate=85.0)
    from tests._factories import make_perp_spec

    eth_spec = make_perp_spec(
        "ETH",
        product_id=3136,
        contract_value=0.01,
        initial_margin_pct=0.005,
        maintenance_margin_pct=0.0025,
    )
    t0 = now_ms()
    sig = Signal(
        signal_id="sig_eth_wide",
        strategy_id="eth_fut_inside_bar_4h",
        instrument_key=eth_spec.instrument_key,
        side="BUY",
        qty=17,
        ref_price=1_460.0,
        ts_ms=t0,
        exit_plan=ExitPlan(sl_pct=0.048, target_pct=0.096),
        underlying="ETH",
        direction="BULL",
        instrument_type="FUTURES",
    )
    ord_open = broker.execute_signal(sig, spec=eth_spec, ts_ms=t0)
    pos = book.open_position(sig, ord_open, spec=eth_spec)
    assert abs(pos.initial_margin_pct - 0.101) < 1e-6
    assert pos.maintenance_margin_pct == 0.005

    # Re-hydrate from SQLite and verify liquidation stays outside 2x SL distance
    book2 = PositionBook(store, usd_inr_rate=85.0)
    d = book2.to_dicts()[0]
    assert abs(d["leverage_x"] - round(1.0 / 0.101, 2)) < 0.02
    assert d["liquidation_price"] < pos.stop_price
    assert d["liq_distance_pct"] >= 9.0

    # RiskGate snapshot reflects actual position isolated margin & leverage
    gate = RiskGate(initial_capital=50_000.0)
    snap = gate.snapshot(book2.all_positions())
    expected_mgn = round(pos.entry_price * pos.qty * pos.contract_value * 85.0 * 0.101, 2)
    used_mgn = snap["used_margin"]
    lev_mult = snap["leverage_multiple"]
    assert isinstance(used_mgn, (int, float)) and abs(used_mgn - expected_mgn) < 1.0
    assert isinstance(lev_mult, (int, float)) and abs(lev_mult - round(1.0 / 0.101, 1)) <= 0.1
    assert snap["max_leverage_multiple"] == 20.0

    # 6) DeltaLiveMirror sets and caches per-product isolated leverage before placing live futures orders
    mirror = DeltaLiveMirror(store, api_key="k", api_secret="s", paused=False)
    mirror.last_wallet_inr = 50_000.0
    calls: list[tuple[str, str, dict | None]] = []

    def _fake_signed(method: str, path: str, *, query_string: str = "", body=None, timeout_sec: float = 10.0):
        calls.append((method, path, body))
        if path.endswith("/orders"):
            return {"result": {"id": "ord_live_1"}}
        return {"success": True}

    mirror._signed_request = _fake_signed  # type: ignore[method-assign]
    res = mirror.mirror_order(
        paper_ref_id=ord_open.order_id,
        product_id=3136,
        instrument_key=eth_spec.instrument_key,
        underlying="ETH",
        instrument_type="FUTURES",
        strategy_id="eth_fut_inside_bar_4h",
        side="BUY",
        paper_qty=17,
        price=1_460.0,
        target_leverage=10,
    )
    assert res["status"] == "SUBMITTED"
    assert calls[0] == ("POST", "/v2/products/3136/orders/leverage", {"leverage": "10"})
    assert calls[1][1] == "/v2/orders"

    # Second order at same leverage skips redundant leverage POST
    mirror.mirror_order(
        paper_ref_id="ord_2",
        product_id=3136,
        instrument_key=eth_spec.instrument_key,
        underlying="ETH",
        instrument_type="FUTURES",
        strategy_id="eth_fut_inside_bar_4h",
        side="BUY",
        paper_qty=17,
        price=1_460.0,
        target_leverage=10,
    )
    assert len(calls) == 3


def test_trade_logging_atomic_dedup_exact_timestamps_and_drawer(tmp_path: Path) -> None:
    from fastapi.testclient import TestClient

    from dashboard.app import create_app

    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    daemon = CryptoDeskDaemon(
        data_dir=data_dir,
        cache_dir=tmp_path / "cache",
        plugins_dir=ROOT_DIR / "strategy" / "plugins",
    )
    spec = daemon.resolver.resolve_perpetual("BTC")
    bar_open_ts = now_ms() - 900_000  # 15m candle start timestamp
    sig = Signal(
        signal_id="sig_ts_check",
        strategy_id="btc_fut_trend_breakout",
        instrument_key=spec.instrument_key,
        side="BUY",
        qty=5,
        ref_price=48_000.0,
        ts_ms=bar_open_ts,
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.05),
        underlying="BTC",
        direction="BULL",
        instrument_type="FUTURES",
    )
    pos, status = daemon._process_signal(sig, allow_mirror=False, auto_size=False, apply_smart_filters=False)
    assert status == "OK" and pos is not None
    # opened_ts_ms must reflect actual execution time, not the stale 15m candle-start ts
    assert pos.opened_ts_ms > bar_open_ts + 800_000
    assert pos.entry_order_id.startswith("ord_")

    # Simulate a second PositionBook instance hydrated concurrently on the same SQLite DB
    stale_book = PositionBook(daemon.store, usd_inr_rate=85.0)
    assert len(stale_book.all_positions()) == 1

    # First close succeeds and logs exactly 1 trade with position_id, entry_order_id, exit_order_id
    t_first = daemon._close_position(pos.position_id, "TARGET")
    assert t_first is not None
    assert t_first.position_id == pos.position_id
    assert t_first.entry_order_id == pos.entry_order_id
    assert t_first.exit_order_id.startswith("ord_")

    # Second concurrent close on the same position_id must be rejected atomically (0 duplicate trades/orders)
    exit_ord_dup = daemon.broker.execute_exit(
        instrument_key=pos.instrument_key,
        side=pos.side,
        qty=pos.qty,
        ref_price=49_000.0,
        ts_ms=now_ms(),
        spec=spec,
    )
    t_dup = stale_book.close_position(pos.position_id, exit_ord_dup, "TARGET")
    assert t_dup is None
    assert len(daemon.store.query("SELECT * FROM trades")) == 1
    assert len(daemon.store.query("SELECT * FROM orders")) == 2

    # Verify Shadow trade logging & /api/trade/{id} drawer lookup for both PAPER and SHADOW
    sh_sig = Signal(
        signal_id="sig_sh_1",
        strategy_id="btc_fut_trend_breakout_sh_v1",
        instrument_key=spec.instrument_key,
        side="SELL",
        qty=4,
        ref_price=48_000.0,
        ts_ms=bar_open_ts,
        exit_plan=ExitPlan(sl_pct=0.02, target_pct=0.05),
        underlying="BTC",
        direction="BEAR",
        instrument_type="FUTURES",
    )
    sh_pos, sh_status = daemon._process_shadow_signal(sh_sig, spec, None, 2.0, now_ms())
    assert sh_status == "SHADOW_OK" and sh_pos is not None
    sh_tr = daemon._close_shadow_position(sh_pos.position_id, "TRAIL_SL")
    assert sh_tr is not None

    app = create_app(daemon.store, plugins_dir=ROOT_DIR / "strategy" / "plugins")
    client = TestClient(app)

    r_paper = client.get(f"/api/trade/{t_first.trade_id}")
    assert r_paper.status_code == 200
    d_paper = r_paper.json()
    assert [o["order_id"] for o in d_paper["orders"]] == [t_first.entry_order_id, t_first.exit_order_id]

    r_shadow = client.get(f"/api/trade/{sh_tr.trade_id}?book=SHADOW")
    assert r_shadow.status_code == 200
    d_shadow = r_shadow.json()
    assert [o["order_id"] for o in d_shadow["orders"]] == [sh_tr.entry_order_id, sh_tr.exit_order_id]


def test_wallet_sync_loop_skips_private_poll_when_mirror_paused(tmp_path: Path) -> None:
    """Paper-only desk (mirror.paused=True) must never poll private Delta wallet endpoint."""
    import asyncio

    daemon = CryptoDeskDaemon(data_dir=tmp_path / "data", cache_dir=tmp_path / "cache")
    daemon.mirror.api_key = "test_key"
    daemon.mirror.api_secret = "test_secret"
    assert daemon.mirror.configured is True
    assert daemon.mirror.paused is True

    called = {"count": 0}

    def _boom() -> float:
        called["count"] += 1
        daemon.mirror.last_error = "HTTP Error 401: Unauthorized"
        return 0.0

    daemon.mirror.sync_wallet_balance = _boom  # type: ignore[method-assign]

    async def _run_briefly() -> None:
        task = asyncio.create_task(daemon.wallet_sync_loop(interval_sec=0.01))
        await asyncio.sleep(0.05)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    asyncio.run(_run_briefly())
    assert called["count"] == 0
    assert daemon.mirror.last_error == ""


def test_dashboard_restart_is_guarded_and_idempotent(tmp_path: Path) -> None:
    store = DeskStore(tmp_path / "restart.db")
    calls = []

    def restart(cmd, payload):
        calls.append(cmd)
        return {"status": "restarting"}

    for handler in (None, restart):
        client = TestClient(create_app(store, plugins_dir=tmp_path, command_handler=handler))
        boot = client.get("/api/boot").json()
        assert "csrf_token" not in boot
        import re as _re

        m_csrf = _re.search(r'<meta name="desk-token" content="([^"]+)"', client.get("/").text)
        assert m_csrf is not None
        csrf_tok = m_csrf.group(1)
        headers = {"X-Crypto-CSRF": csrf_tok}
        url = "/api/control/restart"
        assert client.post(url).status_code == 403
        if handler is None:
            assert client.post(url, headers=headers).status_code == 503
            continue
        for _ in range(2):
            assert client.post(url, headers=headers).json()["status"] == "restarting"
        assert calls == ["restart_desk"]
        assert client.get("/api/boot").json()["status"] == "restarting"
        assert client.get("/api/stream").content == b""


def test_public_ticker_batch_and_channels() -> None:
    from core.event_bus import EventBus
    from feed.delta_ws import DeltaFeed, expand_delta_frame

    payload = DeltaFeed(EventBus()).build_subscribe_payload(["BTCUSD"])
    assert [ch["name"] for ch in payload["payload"]["channels"]] == ["ticker", "ob_l2", "all_trades"]
    stamp = now_ms()
    rows = expand_delta_frame(
        {
            "type": "ticker",
            "ts": stamp * 1000,
            "sp": "50001",
            "d": [
                {"s": "BTCUSD", "ohlc": [1, 2, 3, 50000], "q": [50001, 1, 49999, 2], "oi": [42, 3]},
                {"s": "ETHUSD", "m": "1500", "g": [0.2, 0.1, 0, -1, 2], "qiv": [1, 2, 3]},
            ],
        }
    )
    mapping = {"BTCUSD": "BTC", "ETHUSD": "ETH"}
    btc, eth = [parse_delta_message(row, mapping)[0] for row in rows]
    assert btc and (btc.ts_ms, btc.ltp, btc.bid, btc.ask, btc.oi) == (stamp, 50000, 49999, 50001, 42)
    assert eth and (eth.ltp, eth.delta, eth.theta, eth.iv) == (1500, 0.2, -1, 3)


def test_repeated_rest_snapshot_cannot_revive_feed(tmp_path, monkeypatch) -> None:
    import asyncio

    desk = CryptoDeskDaemon(data_dir=tmp_path / "data", cache_dir=tmp_path / "cache")
    desk.bootstrap_universe(fetch_live_products=False)
    row = {"timestamp": (now_ms() - 1800000) * 1000, "close": 47955}
    monkeypatch.setattr(desk.resolver, "fetch_live_tickers", lambda symbols: {"BTCUSD": row})
    assert asyncio.run(desk.poll_rest_tickers_once()) == 0
    assert not desk.state_snapshot()["feed"]["connected"]
    row["timestamp"] = (now_ms() - 2000) * 1000
    assert asyncio.run(desk.poll_rest_tickers_once()) == 1
    assert asyncio.run(desk.poll_rest_tickers_once()) == 0
    assert desk.state_snapshot()["feed"]["last_data_ts_ms"] == row["timestamp"] // 1000


def test_exchange_cancel_only_and_recovery(tmp_path, monkeypatch) -> None:
    import asyncio

    desk = CryptoDeskDaemon(data_dir=tmp_path / "data", cache_dir=tmp_path / "cache")
    rows = [
        {"symbol": spec.trading_symbol, "trading_status": "disrupted_cancel_only"}
        for spec in desk.resolver.all_perpetuals().values()
    ]
    monkeypatch.setattr(desk.resolver, "fetch_products", lambda: rows)
    asyncio.run(desk.check_exchange_status())
    assert len(desk.state_snapshot()["feed"]["cancel_only"]) == 11
    for row in rows:
        row["trading_status"] = "operational"
    asyncio.run(desk.check_exchange_status())
    assert desk.state_snapshot()["feed"]["cancel_only"] == []
