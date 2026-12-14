"""Layer 6: 24/7 Delta Exchange India Crypto + Metals/RWA Paper & Live-Mirror Desk Daemon.

Orchestrates:
  - DeltaProductResolver (11 perpetuals + ATM options on BTC/ETH/XAUT)
  - DeltaFeed (async WS v2 using `v2/ticker` + `ob_l2`, zero legacy channels)
  - BarBuilder (1m/5m/15m/30m/1h/2h/4h OHLCV bars across all 46 cartridges)
  - DynamicPluginManager (zero-edit hot-reload of 34 Futures + 12 Options TOML cartridges)
  - RiskGate (₹50,000 shared rolling pool, 95% usable, ₹5,000 / 10% daily SL resetting at 00:00 UTC)
  - PaperBroker (L2 sweep + Delta tiered fees + 18% GST + 8h funding settlements)
  - PositionBook (crash-hydrated SQLite WAL)
  - DeltaLiveMirror (PAUSED by default)
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
import uuid
from collections import deque
from pathlib import Path
from typing import Any

import msgspec

from config import (
    OPTIONS_ENABLED_UNDERLYINGS,
    ROOT_DIR,
    SUPPORTED_UNDERLYINGS,
    Settings,
    load_settings,
)
from core.clock import FUNDING_HOURS_UTC, now_ms, now_utc, utc_day_iso
from core.event_bus import EventBus
from core.models import BookSnapshot, Candle, ContractSpec, ExitPlan, Position, Signal, Tick, Trade
from core.quant_digest import generate_24h_digest, latest_digest_meta, seconds_until_next_utc_rollover
from core.store import DeskStore
from core.utils import compute_isolated_margin_pct
from execution.delta_live_mirror import DeltaLiveMirror
from execution.paper_broker import PaperBroker, calculate_delta_charges
from execution.position_book import PositionBook
from execution.risk_gate import RiskGate
from feature_bridge import FeatureBridge
from feed.bar_builder import BarBuilder
from feed.delta_resolver import UNDERLYING_PROFILES, DeltaProductResolver
from feed.delta_ws import DeltaFeed, parse_delta_message
from feed.market_recorder import MarketDataRecorder
from ml_meta_filter import MetaScore, MLMetaFilter
from strategy.base import StrategyRegistry
from strategy.loader import DynamicPluginManager
from strategy.plugins._helpers import atr_value, ema_series

logger = logging.getLogger(__name__)


class CryptoDeskDaemon:
    """Complete 24/7 Delta Exchange India trading engine."""

    def __init__(
        self,
        settings: Settings | None = None,
        *,
        data_dir: Path | None = None,
        cache_dir: Path | None = None,
        plugins_dir: Path | None = None,
    ) -> None:
        self.settings = settings or load_settings()
        self.data_dir = Path(data_dir or self.settings.data_dir or (ROOT_DIR / "data"))
        self.cache_dir = Path(cache_dir or self.settings.cache_dir or (ROOT_DIR / "cache"))
        self.plugins_dir = Path(plugins_dir or (ROOT_DIR / "strategy" / "plugins"))
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.digests_dir = self.data_dir / "digests"
        self.digests_dir.mkdir(parents=True, exist_ok=True)
        self._last_digest_utc_day: str = ""

        self.store = DeskStore(self.data_dir / "crypto_desk.db")
        self.shadow_store = DeskStore(self.data_dir / "shadow_desk.db")
        self.bus = EventBus()
        self.recorder = MarketDataRecorder(self.data_dir / "market_history", auto_flush=False)
        self.resolver = DeltaProductResolver(
            rest_base_url=self.settings.delta_rest_url,
            cache_dir=self.cache_dir,
        )
        self.feed = DeltaFeed(self.bus, ws_url=self.settings.delta_ws_url)
        self.bar_builder = BarBuilder(timeframes_sec=(60, 300, 900, 1800, 3600, 7200, 14400))
        self.registry = StrategyRegistry()
        self.broker = PaperBroker(usd_inr_rate=self.settings.usd_inr_rate)
        self.position_book = PositionBook(
            self.store,
            usd_inr_rate=self.settings.usd_inr_rate,
            default_leverage_margin_pct=self.settings.futures_min_margin_pct,
        )
        self.shadow_book = PositionBook(
            self.shadow_store,
            usd_inr_rate=self.settings.usd_inr_rate,
            default_leverage_margin_pct=self.settings.futures_min_margin_pct,
        )
        self.risk_gate = RiskGate(
            initial_capital=self.settings.paper_capital_pool,
            max_capital_util_pct=self.settings.max_capital_util_pct,
            daily_loss_limit_pct=self.settings.daily_loss_limit_pct,
            usd_inr_rate=self.settings.usd_inr_rate,
            default_leverage_margin_pct=self.settings.futures_min_margin_pct,
            max_open_risk_pct_of_daily_sl=self.settings.open_risk_pct_of_daily_sl,
        )
        self.mirror = DeltaLiveMirror(
            self.store,
            api_key=self.settings.delta_api_key,
            api_secret=self.settings.delta_api_secret,
            rest_base_url=self.settings.delta_rest_url,
            paused=True,
            usd_inr_rate=self.settings.usd_inr_rate,
        )
        self.plugin_manager = DynamicPluginManager(
            self.registry,
            plugins_dir=self.plugins_dir,
            has_open_position=lambda sid: (
                self.position_book.has_open_for_strategy(sid)
                or self.shadow_book.has_open_for_strategy(sid)
            ),
        )

        self._trade_lock = threading.RLock()
        self._books: dict[str, BookSnapshot] = {}
        self._last_ticks: dict[str, Tick] = {}
        self._market_telemetry: dict[str, dict[str, Any]] = {}
        self._symbol_to_key: dict[str, str] = {}
        self._last_data_ts_ms: int = 0
        self._cancel_only: list[str] = []
        self._status_checked_ms = 0
        self._feed_mode: str = "standby"
        self._last_funding_slot: str = ""
        self._last_funding_slot_by_key: dict[str, str] = {}
        self._last_flip_ts_by_underlying: dict[str, int] = {}
        self._last_candle_ts: dict[tuple[str, int], int] = {}
        self._last_entry_candle_ts: dict[str, int] = {}
        self._last_gate_by_strategy: dict[str, dict[str, Any]] = {}
        self._candles_1h: dict[str, deque[Candle]] = {}
        self._regime_1h: dict[str, dict[str, Any]] = {}
        self._pending_signals: dict[str, list[Signal]] = {}
        self._last_meta_by_strategy: dict[str, dict[str, Any]] = {}
        self.feature_bridge = FeatureBridge()
        self.ml_meta_filter = MLMetaFilter(state_path=self.data_dir / "ml_meta_state.bin")
        try:
            self.ml_meta_filter.load_state()
        except Exception as exc:
            logger.warning("ML meta-filter state load skipped (%s)", exc)
        self._hydrate_risk_pnl()

    def _hydrate_risk_pnl(self) -> None:
        today = utc_day_iso()
        self.risk_gate.sync_utc_day(today)
        rows = self.store.query("SELECT net_pnl, closed_ts_ms, strategy_id FROM trades ORDER BY closed_ts_ms ASC")
        cum = 0.0
        day = 0.0
        for r in rows:
            pnl = float(r["net_pnl"])
            cum += pnl
            d_iso = now_utc().fromtimestamp(int(r["closed_ts_ms"]) / 1000.0, tz=now_utc().tzinfo).date().isoformat()
            if d_iso == today:
                day += pnl
                sid = str(r.get("strategy_id") or "")
                if sid:
                    if pnl < 0.0:
                        self.risk_gate._strategy_loss_streak[sid] = (
                            self.risk_gate._strategy_loss_streak.get(sid, 0) + 1
                        )
                    elif pnl > 0.0:
                        self.risk_gate._strategy_loss_streak[sid] = 0
        self.risk_gate.hydrate_pnl(daily_realized_inr=day, cumulative_realized_inr=cum)

    def _compute_paper_qty(
        self,
        contract_value: float,
        price: float | None,
        *,
        sl_pct: float | None = None,
        instrument_type: str = "FUTURES",
        target_notional_inr: float | None = None,
        max_qty: int | None = None,
        spec: ContractSpec | None = None,
        book: BookSnapshot | None = None,
    ) -> int:
        """Shared-pool risk-parity integer lot sizing bounded by Delta API liquidity & contract limits."""
        if price is None or price <= 0.0 or contract_value <= 0.0:
            return 1
        fx = self.risk_gate.usd_inr_rate
        lot_inr = price * contract_value * fx
        if lot_inr <= 0.0:
            return 1

        cap = self.risk_gate.rolling_capital
        used_margin = sum(
            self.risk_gate.estimate_margin_inr(
                price=p.entry_price,
                qty=p.qty,
                contract_value=p.contract_value,
                instrument_type=p.instrument_type,
                initial_margin_pct=(
                    p.initial_margin_pct
                    if p.initial_margin_pct > 0.0
                    else (
                        self.resolver.get_spec(p.instrument_key).initial_margin_pct
                        if self.resolver.get_spec(p.instrument_key) is not None
                        else 0.0
                    )
                ),
                maintenance_margin_pct=(
                    p.maintenance_margin_pct
                    if p.maintenance_margin_pct > 0.0
                    else (
                        self.resolver.get_spec(p.instrument_key).maintenance_margin_pct
                        if self.resolver.get_spec(p.instrument_key) is not None
                        else 0.0
                    )
                ),
                sl_pct=float(p.exit_plan.sl_pct) if p.exit_plan is not None else 0.0,
            )
            for p in self.position_book.all_positions()
        )
        free_margin = max(0.0, self.risk_gate.usable_capital - used_margin)
        itype = instrument_type.upper()
        if target_notional_inr is None:
            if itype == "OPTIONS":
                risk_inr = cap * self.settings.options_risk_pct
                sl = max(float(sl_pct or 0.25), 0.08)
                desired_notional = risk_inr / sl
                target_notional_inr = min(desired_notional, free_margin) if free_margin > 0.0 else desired_notional
            else:
                risk_inr = cap * self.settings.futures_risk_pct
                sl = max(float(sl_pct or 0.015), 0.005)
                desired_notional = risk_inr / sl
                eff_margin_pct = compute_isolated_margin_pct(
                    instrument_type=itype,
                    sl_pct=sl,
                    initial_margin_pct=spec.initial_margin_pct if spec is not None else 0.0,
                    maintenance_margin_pct=spec.maintenance_margin_pct if spec is not None else 0.0,
                    min_margin_pct=self.risk_gate.default_leverage_margin_pct,
                )
                pool_notional_cap = free_margin / eff_margin_pct
                target_notional_inr = (
                    min(desired_notional, pool_notional_cap) if free_margin > 0.0 else desired_notional
                )

        cap_lots = max_qty if max_qty is not None else (2_000 if itype == "OPTIONS" else 10_000)
        if spec is not None:
            if spec.position_size_limit > 0:
                cap_lots = min(cap_lots, spec.position_size_limit)
            if itype == "OPTIONS" and spec.impact_size > 0:
                cap_lots = min(cap_lots, spec.impact_size)
        if itype == "OPTIONS" and book is not None and book.ask_qtys:
            # Keep option order size within visible L2 depth so a single paper trade doesn't blow the book
            visible_ask = int(sum(q for q in book.ask_qtys[:15] if q > 0))
            if visible_ask > 0:
                cap_lots = min(cap_lots, visible_ask)
        return max(1, min(cap_lots, round(target_notional_inr / lot_inr)))

    def _size_signal_for_capital(
        self,
        sig: Signal,
        spec: ContractSpec | None,
        book: BookSnapshot | None = None,
    ) -> Signal:
        """Resize a strategy signal to exact integer Delta lots for current capital, SL & API liquidity."""
        if spec is None or sig.ref_price <= 0.0:
            return sig
        sl_pct = sig.exit_plan.sl_pct if sig.exit_plan else None
        qty = self._compute_paper_qty(
            spec.contract_value,
            sig.ref_price,
            sl_pct=sl_pct,
            instrument_type=sig.instrument_type,
            spec=spec,
            book=book,
        )
        raw_mult = sig.meta.get("size_mult")
        if raw_mult:
            try:
                mult = max(0.1, min(2.0, float(raw_mult)))
                if mult != 1.0:
                    qty = max(1, round(qty * mult))
            except (TypeError, ValueError):
                pass
        if qty == sig.qty:
            return sig
        return msgspec.structs.replace(sig, qty=qty)

    def _sync_live_option_bindings(self, underlying: str, ce_key: str, pe_key: str, opt_qty: int) -> None:
        """Update ATM option keys in place on idle strategies so 24/7 roll preserves candle history."""
        for sid in self.registry.list_ids():
            strat = self.registry.get(sid)
            if strat is None or getattr(strat, "underlying", "") != underlying:
                continue
            if getattr(strat, "instrument_type", "") != "OPTIONS":
                continue
            if self.position_book.has_open_for_strategy(sid) or self.shadow_book.has_open_for_strategy(sid):
                continue
            if ce_key:
                strat.ce_key = ce_key  # type: ignore[attr-defined]
            if pe_key:
                strat.pe_key = pe_key  # type: ignore[attr-defined]
            strat.qty = opt_qty  # type: ignore[attr-defined]

    def bootstrap_universe(self, *, fetch_live_products: bool = True) -> dict[str, str]:
        """Resolve all 11 perpetuals + ATM options on BTC/ETH/XAUT and bind all 46 cartridges."""
        live_tickers: dict[str, dict[str, Any]] = {}
        if fetch_live_products:
            try:
                self.resolver.refresh_from_api()
            except Exception as exc:
                logger.warning("Delta /v2/products live fetch failed (%s); using cache/fallback", exc)
                self.resolver.load_from_cache()
            try:
                live_tickers = self.resolver.fetch_live_tickers()
            except Exception as exc:
                logger.warning("Delta /v2/tickers live fetch failed (%s); using fallback spot prices", exc)
        else:
            self.resolver.load_from_cache()

        symbol_to_key: dict[str, str] = {}
        for u in SUPPORTED_UNDERLYINGS:
            perp = self.resolver.resolve_perpetual(u)
            symbol_to_key[perp.trading_symbol] = perp.instrument_key
            self.feature_bridge.register_symbol(perp.instrument_key, u)
            spot_px: float | None = None
            t_row = live_tickers.get(perp.trading_symbol.upper())
            if isinstance(t_row, dict):
                raw_px = t_row.get("spot_price") or t_row.get("mark_price") or t_row.get("close")
                try:
                    val = float(raw_px)
                    if val > 0.0:
                        spot_px = val
                except (TypeError, ValueError):
                    spot_px = None
            perp_qty = self._compute_paper_qty(
                perp.contract_value,
                spot_px,
                sl_pct=0.015,
                instrument_type="FUTURES",
                spec=perp,
            )
            ce_key = ""
            pe_key = ""
            opt_qty = 1
            if u in OPTIONS_ENABLED_UNDERLYINGS:
                ce = self.resolver.resolve_atm_option(u, "CE", spot_price=spot_px)
                pe = self.resolver.resolve_atm_option(u, "PE", spot_price=spot_px)
                ce_key = ce.instrument_key
                pe_key = pe.instrument_key
                symbol_to_key[ce.trading_symbol] = ce_key
                symbol_to_key[pe.trading_symbol] = pe_key
                self.feature_bridge.register_symbol(ce_key, u)
                self.feature_bridge.register_symbol(pe_key, u)
                ce_row = live_tickers.get(ce.trading_symbol.upper()) or {}
                opt_px = None
                try:
                    v = float(ce_row.get("mark_price") or ce_row.get("close") or 0.0)
                    if v > 0.0:
                        opt_px = v
                except (TypeError, ValueError):
                    opt_px = None
                opt_qty = self._compute_paper_qty(
                    ce.contract_value,
                    opt_px,
                    sl_pct=0.25,
                    instrument_type="OPTIONS",
                    spec=ce,
                )
            self.plugin_manager.bind_underlying(
                u,
                perp_key=perp.instrument_key,
                ce_key=ce_key,
                pe_key=pe_key,
                qty=opt_qty,
                perp_qty=perp_qty,
            )
            self._sync_live_option_bindings(u, ce_key, pe_key, opt_qty)

        # Preserve live WS + REST subscriptions for any open positions whose option strike rolled
        for pos in (*self.position_book.all_positions(), *self.shadow_book.all_positions()):
            sym = pos.instrument_key.split(":", 1)[-1].upper().strip()
            if sym and sym not in symbol_to_key:
                symbol_to_key[sym] = pos.instrument_key

        self._symbol_to_key = dict(symbol_to_key)
        self.feed.set_subscriptions(symbol_to_key)
        # Ensure BarBuilder includes every timeframe requested by active cartridges
        active_tfs = {
            int(tf)
            for rec in self.plugin_manager.records().values()
            if rec.state == "ACTIVE"
            for tf in rec.manifest.timeframes_sec
            if int(tf) > 0
        }
        if active_tfs:
            self.bar_builder.set_timeframes(tuple(sorted(active_tfs | {60, 300, 3600})))
        return symbol_to_key

    def _check_funding_settlement(self) -> None:
        dt = now_utc()
        if dt.minute != 0:
            return
        slot = f"{dt.date().isoformat()}T{dt.hour:02d}"
        for ikey, tick in self._last_ticks.items():
            if not tick.funding_rate:
                continue
            spec = self.resolver.get_spec(ikey)
            interval_hr = max(1, (spec.funding_interval_sec // 3600) if (spec and spec.funding_interval_sec > 0) else 8)
            due = (dt.hour % interval_hr == 0) if interval_hr != 8 else (dt.hour in FUNDING_HOURS_UTC)
            if due and self._last_funding_slot_by_key.get(ikey) != slot:
                self._last_funding_slot_by_key[ikey] = slot
                self._last_funding_slot = slot
                self.position_book.apply_funding_settlement(ikey, tick.funding_rate)
                self.shadow_book.apply_funding_settlement(ikey, tick.funding_rate)

    def _update_1h_regime(self, underlying: str, candle: Candle) -> None:
        """Track 1h trend & volatility regime per underlying for leader/chop filtering."""
        u = underlying.upper()
        if (
            candle.open == candle.high == candle.low == candle.close
            and candle.volume <= 0
            and u in {"XAUT", "SLVON", "CRUDE"}
        ):
            return
        buf = self._candles_1h.setdefault(u, deque(maxlen=60))
        if buf and candle.ts_ms <= buf[-1].ts_ms:
            return
        buf.append(candle)
        if len(buf) < 22:
            return
        closes = [c.close for c in buf]
        ef = ema_series(closes, 9)
        es = ema_series(closes, 21)
        atr = atr_value(buf, 14)
        px = candle.close
        if px <= 0.0:
            return
        ema_gap_pct = (ef - es) / px
        atr_pct = atr / px
        trend = "BULL" if ema_gap_pct > 0.0015 else ("BEAR" if ema_gap_pct < -0.0015 else "CHOP")
        self._regime_1h[u] = {
            "trend": trend,
            "ema_gap_pct": round(ema_gap_pct, 5),
            "atr_pct": round(atr_pct, 5),
            "ts_ms": candle.ts_ms,
        }

    def _record_gate_event(
        self,
        sig: Signal,
        *,
        allowed: bool,
        reason: str,
        spread_bps: float | None,
        eval_ts: int,
    ) -> None:
        self._last_gate_by_strategy[sig.strategy_id] = {
            "topic": "gate_pass" if allowed else "gate_block",
            "reason": reason,
            "side": sig.side,
            "ts_ms": eval_ts,
        }
        try:
            self.store.execute(
                "INSERT INTO events (topic, payload_json, ts_ms) VALUES (?, ?, ?)",
                (
                    "gate_pass" if allowed else "gate_block",
                    json.dumps(
                        {
                            "strategy_id": sig.strategy_id,
                            "underlying": sig.underlying.upper(),
                            "instrument_type": sig.instrument_type.upper(),
                            "side": sig.side,
                            "reason": "OK" if allowed else reason,
                            "ref_price": sig.ref_price,
                            "spread_bps": round(spread_bps, 2) if spread_bps is not None else None,
                        }
                    ),
                    eval_ts,
                ),
            )
        except Exception:
            pass

    def _score_opposite_futures_flip(
        self,
        sig: Signal,
        opp_positions: list[Position],
        *,
        spread_bps: float | None,
        eval_ts: int,
    ) -> tuple[bool, int, str, dict[str, Any]]:
        """Score an opposing Futures signal (0-100) to decide whether to cut existing opposing trade(s).

        Hard anti-whipsaw gates must ALL pass before scoring:
          1. Every opposing position held >= 15 minutes.
          2. No opposing position has trailing stop active or unrealized >= +0.75R.
          3. No prior flip on this underlying within the last 30 minutes.
        Conviction threshold: >= 75 / 100 across 5 quantitative factors.
        """
        u = sig.underlying.upper()
        new_dir = (sig.direction or ("BULL" if sig.side.upper() == "BUY" else "BEAR")).upper()
        sign = 1.0 if new_dir == "BULL" else -1.0

        # Hard anti-whipsaw gates
        last_flip_ts = self._last_flip_ts_by_underlying.get(u, 0)
        if last_flip_ts > 0 and (eval_ts - last_flip_ts) < 30 * 60_000:
            return False, 0, "FLIP_COOLDOWN_30M", {"guard": "FLIP_COOLDOWN_30M"}

        opp_r_values: list[float] = []
        min_held_min = 1e9
        for pos in opp_positions:
            held_min = max(0.0, (eval_ts - pos.opened_ts_ms) / 60_000.0)
            min_held_min = min(min_held_min, held_min)
            if held_min < 15.0:
                return False, 0, "MIN_HOLD_15M", {"guard": "MIN_HOLD_15M", "held_min": round(held_min, 1)}
            r_now = (pos.unrealized_pnl / pos.initial_risk_inr) if pos.initial_risk_inr > 0.0 else 0.0
            opp_r_values.append(r_now)
            if pos.trail_active or r_now >= 0.75:
                return (
                    False,
                    0,
                    "PROTECT_WINNER",
                    {"guard": "PROTECT_WINNER", "trail_active": pos.trail_active, "opp_r": round(r_now, 2)},
                )

        # Factor 1: Own-coin 1h regime alignment (0..30)
        u_reg = self._regime_1h.get(u) or {}
        u_gap = float(u_reg.get("ema_gap_pct") or 0.0) * sign
        if u_gap >= 0.0025:
            s_regime = 30
        elif u_gap >= 0.0010:
            s_regime = 20
        elif u_gap > 0.0002:
            s_regime = 10
        else:
            s_regime = 0

        # Factor 2: Leader / macro 1h alignment (0..20)
        if u in {"ETH", "SOL", "XRP", "DOGE", "ZEC", "LTC", "AAVE"}:
            btc_reg = self._regime_1h.get("BTC") or {}
            btc_gap = float(btc_reg.get("ema_gap_pct") or 0.0) * sign
            if btc_gap >= 0.0020:
                s_leader = 20
            elif btc_gap > 0.0003:
                s_leader = 10
            else:
                s_leader = 0
        else:
            u_atr = float(u_reg.get("atr_pct") or 0.0)
            if u_gap >= 0.0015 and u_atr >= 0.0010:
                s_leader = 20
            elif u_gap > 0.0003 and u_atr >= 0.0004:
                s_leader = 10
            else:
                s_leader = 0

        # Factor 3: Strategy archetype hierarchy (0..20)
        sid_l = sig.strategy_id.lower()
        if any(k in sid_l for k in ("trend_breakout", "vol_squeeze", "trend_pullback")):
            s_arch = 20
        else:
            s_arch = 8

        # Factor 4: Existing opposing trade health / underwater confirmation (0..20)
        avg_opp_r = sum(opp_r_values) / max(len(opp_r_values), 1)
        if avg_opp_r <= -0.50:
            s_health = 20
        elif avg_opp_r < 0.0:
            s_health = 12
        elif avg_opp_r <= 0.30 and min_held_min >= 45.0:
            s_health = 5
        else:
            s_health = 0

        # Factor 5: Microstructure & funding alignment (0..10)
        mkt = self._market_telemetry.get(u) or {}
        fr = float(mkt.get("funding_rate") or 0.0)
        funding_ok = (fr <= 0.0005) if new_dir == "BULL" else (fr >= -0.0005)
        if spread_bps is not None and spread_bps <= 15.0 and funding_ok:
            s_micro = 10
        elif spread_bps is not None and spread_bps <= 30.0:
            s_micro = 5
        else:
            s_micro = 0

        total = s_regime + s_leader + s_arch + s_health + s_micro
        breakdown = {
            "score": total,
            "threshold": 75,
            "own_1h": s_regime,
            "leader_1h": s_leader,
            "archetype": s_arch,
            "opp_health": s_health,
            "micro": s_micro,
            "avg_opp_r": round(avg_opp_r, 3),
            "min_held_min": round(min_held_min, 1),
        }
        return (total >= 75), total, ("FLIP_APPROVED" if total >= 75 else "SCORE_BELOW_75"), breakdown

    def _check_strategy_filters(self, sig: Signal, spec: ContractSpec | None) -> str | None:
        """Enforce SHADOW state, API contract status, concurrency/fee guards, 1h regime, and option quality."""
        rec = self.plugin_manager.records().get(sig.strategy_id)
        if rec is not None and rec.manifest.lifecycle_state == "SHADOW":
            return "SHADOW_BENCHED"
        if self.position_book.has_open_for_strategy(sig.strategy_id):
            return "STRATEGY_POSITION_OPEN"
        if self._last_entry_candle_ts.get(sig.strategy_id) == sig.ts_ms:
            return "DUPLICATE_CANDLE_GUARD"
        if spec is not None:
            if spec.trading_status and spec.trading_status.lower() != "operational":
                return f"CONTRACT_NOT_OPERATIONAL:{spec.trading_status}"
            if spec.only_reduce_only:
                return "CONTRACT_REDUCE_ONLY"

        u = sig.underlying.upper()
        itype = sig.instrument_type.upper()
        direction = (sig.direction or ("BULL" if sig.side.upper() == "BUY" else "BEAR")).upper()
        if itype == "OPTIONS":
            for open_pos in self.position_book.all_positions():
                if open_pos.instrument_type.upper() == "OPTIONS" and open_pos.underlying.upper() == u:
                    return "OPT_UNDERLYING_ALREADY_OPEN"
        elif itype == "FUTURES":
            same_dir_open = [
                p
                for p in self.position_book.all_positions()
                if p.instrument_type.upper() == "FUTURES"
                and p.underlying.upper() == u
                and (p.direction or ("BULL" if p.side.upper() == "BUY" else "BEAR")).upper() == direction
            ]
            if len(same_dir_open) >= 2:
                return "FUT_MAX_SAME_DIR_OPEN"

        # Fail-closed 1h regime warmup guard (blocks reg=UNK entries before 22x1h bars hydrate)
        if self._regime_1h.get(u) is None:
            return "1H_REGIME_UNWARMED"

        # Selective BTC 1h leader guard honoring per-strategy btc_gate override
        btc_gate = str(sig.meta.get("btc_gate") or "AUTO").upper()
        exempt_btc = any(
            k in sig.strategy_id for k in ("vwap_reversion", "basis_spot", "iron_condor", "inside_bar", "fakeout_trap")
        )
        if btc_gate == "BTC_TREND_ALIGN":
            btc_reg = self._regime_1h.get("BTC")
            if btc_reg:
                gap = float(btc_reg.get("ema_gap_pct") or 0.0)
                if direction == "BULL" and gap < -0.0010:
                    return "BTC_TREND_ALIGN_BEAR_BLOCK"
                if direction == "BEAR" and gap > 0.0010:
                    return "BTC_TREND_ALIGN_BULL_BLOCK"
        elif btc_gate != "NONE" and u in {"ETH", "SOL", "XRP", "DOGE", "ZEC", "LTC", "AAVE"} and not exempt_btc:
            btc_reg = self._regime_1h.get("BTC")
            if btc_reg:
                gap = float(btc_reg.get("ema_gap_pct") or 0.0)
                if direction == "BULL" and gap < -0.0025:
                    return "BTC_1H_BEAR_BLOCK"
                if direction == "BEAR" and gap > 0.0025:
                    return "BTC_1H_BULL_BLOCK"

        # Own-coin 1h EMA alignment + 1h dead-chop filter for legacy intraday Futures trend/squeeze engines
        if itype == "FUTURES" and btc_gate != "NONE" and any(
            k in sig.strategy_id for k in ("trend_breakout", "vol_squeeze")
        ):
            u_reg = self._regime_1h.get(u)
            if u_reg:
                u_gap = float(u_reg.get("ema_gap_pct") or 0.0)
                if direction == "BULL" and u_gap < -0.0002:
                    return "OWN_1H_TREND_MISMATCH"
                if direction == "BEAR" and u_gap > 0.0002:
                    return "OWN_1H_TREND_MISMATCH"

        if any(k in sig.strategy_id for k in ("trend_breakout", "opt_momentum")):
            u_reg = self._regime_1h.get(u)
            if u_reg:
                min_1h_atr = 0.0002 if u in {"XAUT", "SLVON"} else 0.0004
                if float(u_reg.get("atr_pct") or 0.0) < min_1h_atr:
                    return "1H_LOW_ATR_CHOP"

        # Option delta, minimum-tick, and Delta API round-trip fee-drag guard
        if itype == "OPTIONS" and spec is not None:
            opt_tick = self._last_ticks.get(sig.instrument_key)
            if opt_tick is not None:
                if opt_tick.ltp < max(spec.tick_size * 5.0, 0.5):
                    return "OPT_TOO_CHEAP_TICK_NOISE"
                if opt_tick.delta is not None and not (0.20 <= abs(float(opt_tick.delta)) <= 0.80):
                    return f"OPT_DELTA_OUT_OF_BAND:{opt_tick.delta:.2f}"
            if sig.ref_price > 0.0 and sig.qty > 0:
                perp_spec = self.resolver.resolve_perpetual(u)
                perp_tick = self._last_ticks.get(perp_spec.instrument_key)
                spot_px = (perp_tick.spot_price or perp_tick.mark_price or perp_tick.ltp) if perp_tick else None
                is_maker_opt = str(sig.meta.get("order_type") or "").upper() == "MAKER"
                one_way = calculate_delta_charges(
                    spec=spec,
                    fill_price=sig.ref_price,
                    qty=sig.qty,
                    usd_inr_rate=self.broker.usd_inr_rate,
                    is_maker=is_maker_opt,
                    spot_price=spot_px,
                )
                rt_charges = one_way.total_charges_inr * 2.0
                prem_val_inr = sig.ref_price * sig.qty * spec.contract_value * self.broker.usd_inr_rate
                if prem_val_inr > 0.0:
                    fee_pct = rt_charges / prem_val_inr
                    tgt_pct = (
                        float(sig.exit_plan.target_pct)
                        if (sig.exit_plan and sig.exit_plan.target_pct > 0)
                        else 0.45
                    )
                    if fee_pct > 0.10 or fee_pct > (tgt_pct * 0.25):
                        return f"OPT_FEE_DRAG_TOO_HIGH:{fee_pct * 100.0:.1f}%"
        return None

    @staticmethod
    def _live_spread_bps(
        book: BookSnapshot | None,
        tick: Tick | None,
        *,
        eval_ts: int | None = None,
        max_book_age_ms: int = 15_000,
    ) -> float | None:
        """Compute top-of-book spread in bps from fresh L2 book or fallback contract tick."""
        book_fresh = book is not None and book.ts_ms <= 0
        if book is not None and not book_fresh:
            if eval_ts is not None:
                book_fresh = (eval_ts - book.ts_ms) <= max_book_age_ms
            elif tick is not None and tick.ts_ms > 0:
                book_fresh = (tick.ts_ms - book.ts_ms) <= max_book_age_ms
            else:
                book_fresh = True
        if (
            book_fresh
            and book
            and book.bid_prices
            and book.ask_prices
            and book.ask_prices[0] > book.bid_prices[0] > 0.0
        ):
            mid = 0.5 * (book.bid_prices[0] + book.ask_prices[0])
            if mid > 0.0:
                return ((book.ask_prices[0] - book.bid_prices[0]) / mid) * 10_000.0
        if tick is not None and tick.bid > 0.0 and tick.ask > tick.bid:
            mid = 0.5 * (tick.bid + tick.ask)
            if mid > 0.0:
                return ((tick.ask - tick.bid) / mid) * 10_000.0
        return None

    def _collect_trade_context(
        self,
        *,
        underlying: str,
        instrument_key: str,
        instrument_type: str,
        spread_bps: float | None = None,
        signal_reason: str = "",
    ) -> dict[str, Any]:
        """Snapshot live microstructure, 1h regime, funding, and option Greeks at trade entry/exit."""
        u = underlying.upper()
        is_options = instrument_type.upper() == "OPTIONS"
        mkt = self._market_telemetry.get(u, {})
        tick = self._last_ticks.get(instrument_key)
        book = self._books.get(instrument_key)
        reg_u = self._regime_1h.get(u, {})
        reg_btc = self._regime_1h.get("BTC", {})
        resolved_spread = spread_bps if spread_bps is not None else self._live_spread_bps(book, tick)
        if resolved_spread is None and not is_options:
            resolved_spread = mkt.get("spread_bps")
        if book and book.bid_qtys:
            top5_bid: int | None = int(sum(book.bid_qtys[:5]))
        else:
            top5_bid = int(mkt.get("bid_qty") or 0) if not is_options else None
        if book and book.ask_qtys:
            top5_ask: int | None = int(sum(book.ask_qtys[:5]))
        else:
            top5_ask = int(mkt.get("ask_qty") or 0) if not is_options else None
        ctx: dict[str, Any] = {
            "spot_ltp": mkt.get("ltp"),
            "spread_bps": round(float(resolved_spread), 2) if resolved_spread is not None else None,
            "basis_bps": mkt.get("basis_bps"),
            "funding_rate": mkt.get("funding_rate"),
            "top5_bid_qty": top5_bid,
            "top5_ask_qty": top5_ask,
            "reg_1h_trend": reg_u.get("trend"),
            "reg_1h_gap": reg_u.get("ema_gap_pct"),
            "reg_1h_atr": reg_u.get("atr_pct"),
            "btc_1h_trend": reg_btc.get("trend"),
            "btc_1h_gap": reg_btc.get("ema_gap_pct"),
        }
        if signal_reason:
            ctx["signal_reason"] = signal_reason
        if tick is not None:
            if tick.oi_change_6h_usd is not None:
                ctx["oi_chg_6h_usd"] = tick.oi_change_6h_usd
            if is_options:
                ctx["opt_iv"] = tick.iv
                ctx["opt_delta"] = tick.delta
                ctx["opt_gamma"] = tick.gamma
                ctx["opt_theta"] = tick.theta
                ctx["opt_vega"] = tick.vega
                ctx["bid_iv"] = tick.bid_iv
                ctx["ask_iv"] = tick.ask_iv
        return {k: v for k, v in ctx.items() if v is not None}

    def _process_shadow_signal(
        self,
        sig: Signal,
        spec: ContractSpec | None,
        book: BookSnapshot | None,
        spread_bps: float | None,
        eval_ts: int,
        *,
        shadow_reason: str = "",
    ) -> tuple[Position | None, str]:
        """Execute a SHADOW A/B variant or budget-overflow signal in isolated shadow_desk.db."""
        if self.shadow_book.has_open_for_strategy(sig.strategy_id):
            return None, "SHADOW_ALREADY_OPEN"
        if self._last_entry_candle_ts.get(sig.strategy_id) == sig.ts_ms:
            return None, "DUPLICATE_CANDLE_GUARD"
        if spec is not None:
            if spec.trading_status and spec.trading_status.lower() != "operational":
                return None, f"CONTRACT_NOT_OPERATIONAL:{spec.trading_status}"
            if spec.only_reduce_only:
                return None, "CONTRACT_REDUCE_ONLY"
        if spread_bps is not None and sig.exit_plan and sig.exit_plan.max_spread_bps:
            if spread_bps > sig.exit_plan.max_spread_bps:
                return None, "SHADOW_SPREAD_TOO_WIDE"

        u = sig.underlying.upper()
        itype = sig.instrument_type.upper()
        direction = (sig.direction or ("BULL" if sig.side.upper() == "BUY" else "BEAR")).upper()
        btc_gate = str(sig.meta.get("btc_gate") or "AUTO").upper()
        exempt_btc = any(
            k in sig.strategy_id for k in ("vwap_reversion", "basis_spot", "iron_condor", "inside_bar", "fakeout_trap")
        )
        if btc_gate == "BTC_TREND_ALIGN":
            btc_reg = self._regime_1h.get("BTC")
            if btc_reg:
                gap = float(btc_reg.get("ema_gap_pct") or 0.0)
                if direction == "BULL" and gap < -0.0010:
                    return None, "BTC_TREND_ALIGN_BEAR_BLOCK"
                if direction == "BEAR" and gap > 0.0010:
                    return None, "BTC_TREND_ALIGN_BULL_BLOCK"
        elif btc_gate != "NONE" and u in {"ETH", "SOL", "XRP", "DOGE", "ZEC", "LTC", "AAVE"} and not exempt_btc:
            btc_reg = self._regime_1h.get("BTC")
            if btc_reg:
                gap = float(btc_reg.get("ema_gap_pct") or 0.0)
                if direction == "BULL" and gap < -0.0025:
                    return None, "BTC_1H_BEAR_BLOCK"
                if direction == "BEAR" and gap > 0.0025:
                    return None, "BTC_1H_BULL_BLOCK"
        if itype == "FUTURES" and btc_gate != "NONE" and any(
            k in sig.strategy_id for k in ("trend_breakout", "vol_squeeze")
        ):
            u_reg = self._regime_1h.get(u)
            if u_reg:
                u_gap = float(u_reg.get("ema_gap_pct") or 0.0)
                if direction == "BULL" and u_gap < -0.0002:
                    return None, "OWN_1H_TREND_MISMATCH"
                if direction == "BEAR" and u_gap > 0.0002:
                    return None, "OWN_1H_TREND_MISMATCH"
        if any(k in sig.strategy_id for k in ("trend_breakout", "opt_momentum")):
            u_reg = self._regime_1h.get(u)
            if u_reg:
                min_1h_atr = 0.0002 if u in {"XAUT", "SLVON"} else 0.0004
                if float(u_reg.get("atr_pct") or 0.0) < min_1h_atr:
                    return None, "1H_LOW_ATR_CHOP"

        spot_px = None
        if itype == "OPTIONS":
            perp_spec = self.resolver.resolve_perpetual(sig.underlying)
            perp_tick = self._last_ticks.get(perp_spec.instrument_key)
            if perp_tick:
                spot_px = perp_tick.spot_price or perp_tick.mark_price or perp_tick.ltp

        order = self.broker.execute_signal(sig, spec=spec, book=book, spot_price=spot_px, ts_ms=eval_ts)
        entry_ctx = self._collect_trade_context(
            underlying=sig.underlying,
            instrument_key=sig.instrument_key,
            instrument_type=sig.instrument_type,
            spread_bps=spread_bps,
            signal_reason=str(sig.meta.get("reason") or ""),
        )
        pos = self.shadow_book.open_position(sig, order, spec=spec, entry_context=entry_ctx)
        self._last_entry_candle_ts[sig.strategy_id] = sig.ts_ms
        return pos, "SHADOW_OK"

    def _close_shadow_position(self, position_id: str, exit_reason: str) -> Trade | None:
        """Close a virtual SHADOW position strictly inside shadow_desk.db."""
        with self._trade_lock:
            pos = next((p for p in self.shadow_book.all_positions() if p.position_id == position_id), None)
            if pos is None:
                return None
            spec = self.resolver.get_spec(pos.instrument_key) or self._fallback_spec_for_position(pos)
            book = self._books.get(pos.instrument_key)
            ref_px = pos.last_price if pos.last_price > 0.0 else pos.entry_price
            spot_px = None
            if pos.instrument_type == "OPTIONS":
                perp_spec = self.resolver.resolve_perpetual(pos.underlying)
                perp_tick = self._last_ticks.get(perp_spec.instrument_key)
                if perp_tick:
                    spot_px = perp_tick.spot_price or perp_tick.mark_price or perp_tick.ltp
            exit_ord = self.broker.execute_exit(
                instrument_key=pos.instrument_key,
                side=pos.side,
                qty=pos.qty,
                ref_price=ref_px,
                ts_ms=now_ms(),
                spec=spec,
                book=book,
                spot_price=spot_px,
                is_maker=(exit_reason == "TARGET"),
            )
            exit_ctx = self._collect_trade_context(
                underlying=pos.underlying,
                instrument_key=pos.instrument_key,
                instrument_type=pos.instrument_type,
            )
            return self.shadow_book.close_position(
                position_id,
                exit_ord,
                exit_reason,
                exit_context=exit_ctx,
            )

    def _process_signal(
        self,
        sig: Signal,
        *,
        allow_mirror: bool = True,
        auto_size: bool = True,
        apply_smart_filters: bool = True,
        meta_score: MetaScore | None = None,
        meta_features: dict[str, float] | None = None,
    ) -> tuple[Position | None, str]:
        with self._trade_lock:
            spec = self.resolver.get_spec(sig.instrument_key)
            eval_ts = now_ms()
            book = self._books.get(sig.instrument_key)
            book_fresh = book is not None and (book.ts_ms <= 0 or (eval_ts - book.ts_ms) <= 15_000)
            if auto_size:
                sig = self._size_signal_for_capital(sig, spec, book=book if book_fresh else None)
            spread_bps = self._live_spread_bps(book, self._last_ticks.get(sig.instrument_key), eval_ts=eval_ts)

            rec = self.plugin_manager.records().get(sig.strategy_id)
            if apply_smart_filters and rec is not None and rec.manifest.lifecycle_state == "SHADOW":
                return self._process_shadow_signal(sig, spec, book, spread_bps, eval_ts)

            if apply_smart_filters:
                block_reason = self._check_strategy_filters(sig, spec)
                if block_reason is not None:
                    self._record_gate_event(
                        sig, allowed=False, reason=block_reason, spread_bps=spread_bps, eval_ts=eval_ts
                    )
                    return None, block_reason

            # Futures opposing-direction guard + institutional conviction-flip engine
            opp_to_cut: list[Position] = []
            flip_meta: dict[str, Any] = {}
            if apply_smart_filters and sig.instrument_type.upper() == "FUTURES":
                u = sig.underlying.upper()
                new_dir = (sig.direction or ("BULL" if sig.side.upper() == "BUY" else "BEAR")).upper()
                opp_open = [
                    p
                    for p in self.position_book.all_positions()
                    if p.instrument_type.upper() == "FUTURES"
                    and p.underlying.upper() == u
                    and (p.direction or ("BULL" if p.side.upper() == "BUY" else "BEAR")).upper() != new_dir
                ]
                if opp_open:
                    can_flip, flip_score, flip_reason, flip_meta = self._score_opposite_futures_flip(
                        sig, opp_open, spread_bps=spread_bps, eval_ts=eval_ts
                    )
                    if not can_flip:
                        block_tag = (
                            f"FUT_OPPOSITE_DIR_BLOCKED:{flip_reason}({flip_score}/100)"
                            if flip_reason == "SCORE_BELOW_75"
                            else f"FUT_OPPOSITE_FLIP_GUARD:{flip_reason}"
                        )
                        self._record_gate_event(
                            sig, allowed=False, reason=block_tag, spread_bps=spread_bps, eval_ts=eval_ts
                        )
                        return None, block_tag
                    opp_to_cut = opp_open

            last_feed_ts = max(self.feed.last_data_ts_ms, self._last_data_ts_ms) or None
            opp_ids = {p.position_id for p in opp_to_cut}
            remaining_positions = [p for p in self.position_book.all_positions() if p.position_id not in opp_ids]
            require_live_spread = bool(apply_smart_filters and self._feed_mode in {"ws", "rest_fallback"})
            top_book_qty: int | None = None
            if book_fresh and book is not None and book.bid_qtys and book.ask_qtys:
                top_book_qty = int(min(book.bid_qtys[0], book.ask_qtys[0]))
            decision = self.risk_gate.evaluate(
                sig,
                open_positions=remaining_positions,
                contract_value=spec.contract_value if spec else 1.0,
                initial_margin_pct=spec.initial_margin_pct if spec else 0.0,
                maintenance_margin_pct=spec.maintenance_margin_pct if spec else 0.0,
                last_feed_ts_ms=last_feed_ts,
                now_ts_ms=eval_ts,
                spread_bps=spread_bps,
                require_spread=require_live_spread,
                top_book_qty=top_book_qty,
                require_depth=require_live_spread,
            )
            self._record_gate_event(
                sig,
                allowed=decision.allowed,
                reason="OK" if decision.allowed else decision.reason,
                spread_bps=spread_bps,
                eval_ts=eval_ts,
            )
            if not decision.allowed:
                if decision.reason in {
                    "MAX_CAPITAL_UTILIZATION",
                    "MAX_OPEN_RISK_CAP",
                    "MAX_OPEN_POSITIONS",
                    "DAILY_LOSS_LIMIT_BREACHED",
                } or decision.reason.startswith("DESK_HALTED:DAILY_LOSS_LIMIT"):
                    try:
                        self.shadow_store.execute(
                            "INSERT INTO events (topic, payload_json, ts_ms) VALUES (?, ?, ?)",
                            (
                                "SHADOW_INSUFFICIENT_FUNDS",
                                json.dumps(
                                    {
                                        "strategy_id": sig.strategy_id,
                                        "underlying": sig.underlying.upper(),
                                        "instrument_key": sig.instrument_key,
                                        "side": sig.side,
                                        "qty": sig.qty,
                                        "ref_price": sig.ref_price,
                                        "risk_reason": decision.reason,
                                        "rolling_capital": round(self.risk_gate.rolling_capital, 2),
                                        "usable_capital": round(self.risk_gate.usable_capital, 2),
                                        "ml_priority": meta_score.priority_score if meta_score else None,
                                    }
                                ),
                                eval_ts,
                            ),
                        )
                    except Exception:
                        pass
                    self._process_shadow_signal(
                        sig,
                        spec,
                        book,
                        spread_bps,
                        eval_ts,
                        shadow_reason="SHADOW_INSUFFICIENT_FUNDS",
                    )
                return None, decision.reason

            if opp_to_cut:
                for opp_pos in opp_to_cut:
                    self._close_position(opp_pos.position_id, "OPPOSITE_SIGNAL_FLIP")
                self._last_flip_ts_by_underlying[sig.underlying.upper()] = eval_ts
                try:
                    self.store.execute(
                        "INSERT INTO events (topic, payload_json, ts_ms) VALUES (?, ?, ?)",
                        (
                            "opposite_flip",
                            json.dumps(
                                {
                                    "strategy_id": sig.strategy_id,
                                    "underlying": sig.underlying.upper(),
                                    "new_side": sig.side,
                                    "closed_count": len(opp_to_cut),
                                    **flip_meta,
                                }
                            ),
                            eval_ts,
                        ),
                    )
                except Exception:
                    pass
                if self.risk_gate.halted or self.risk_gate.check_daily_drawdown(self.position_book.all_positions()):
                    halt_tag = f"DESK_HALTED:{self.risk_gate.halt_reason or 'DAILY_LOSS_LIMIT'}"
                    self._record_gate_event(
                        sig, allowed=False, reason=halt_tag, spread_bps=spread_bps, eval_ts=eval_ts
                    )
                    return None, halt_tag

            spot_px = None
            if sig.instrument_type == "OPTIONS":
                perp_spec = self.resolver.resolve_perpetual(sig.underlying)
                perp_tick = self._last_ticks.get(perp_spec.instrument_key)
                if perp_tick:
                    spot_px = perp_tick.spot_price or perp_tick.mark_price or perp_tick.ltp

            order = self.broker.execute_signal(sig, spec=spec, book=book, spot_price=spot_px, ts_ms=eval_ts)
            entry_ctx = self._collect_trade_context(
                underlying=sig.underlying,
                instrument_key=sig.instrument_key,
                instrument_type=sig.instrument_type,
                spread_bps=spread_bps,
                signal_reason=str(sig.meta.get("reason") or ""),
            )
            if meta_score is not None:
                entry_ctx["ml_priority_score"] = meta_score.priority_score
                entry_ctx["ml_conformal_lb"] = meta_score.conformal_lower_bound
                entry_ctx["ml_chronos_rr"] = meta_score.chronos_rr
            pos = self.position_book.open_position(sig, order, spec=spec, entry_context=entry_ctx)
            self._last_entry_candle_ts[sig.strategy_id] = sig.ts_ms
            if meta_score is not None and meta_features is not None:
                hold_ms = (
                    pos.exit_plan.max_hold_min * 60_000
                    if (pos.exit_plan is not None and pos.exit_plan.max_hold_min is not None)
                    else 0
                )
                self.ml_meta_filter.enqueue_pending_trade(
                    trade_key=pos.position_id,
                    symbol=pos.underlying,
                    features=meta_features,
                    raw_prob=meta_score.raw_prob,
                    entry_ts_ms=pos.opened_ts_ms,
                    horizon_ts_ms=pos.opened_ts_ms + hold_ms,
                )
            if allow_mirror and not self.mirror.paused:
                target_lev = (
                    max(1, round(1.0 / max(pos.initial_margin_pct, 0.01)))
                    if sig.instrument_type.upper() == "FUTURES" and pos.initial_margin_pct > 0.0
                    else None
                )
                self.mirror.mirror_order(
                    paper_ref_id=order.order_id,
                    product_id=spec.product_id if spec else 0,
                    instrument_key=sig.instrument_key,
                    underlying=sig.underlying,
                    instrument_type=sig.instrument_type,
                    strategy_id=sig.strategy_id,
                    side=order.side,
                    paper_qty=order.qty,
                    price=order.price,
                    paper_capital=self.risk_gate.rolling_capital,
                    target_leverage=target_lev,
                )
            return pos, "OK"

    def _fallback_spec_for_position(self, pos: Position) -> ContractSpec:
        u = pos.underlying.upper()
        profile = UNDERLYING_PROFILES.get(u)
        itype = pos.instrument_type.upper()
        if itype == "OPTIONS":
            maker_r, taker_r = 0.0001, 0.0001
        elif profile is not None:
            maker_r, taker_r = profile.maker_fee_rate, profile.taker_fee_rate
        else:
            maker_r, taker_r = 0.0002, 0.0005
        cv = pos.contract_value if pos.contract_value > 0.0 else (profile.contract_value if profile else 1.0)
        return ContractSpec(
            instrument_key=pos.instrument_key,
            exchange="DELTA_INDIA",
            underlying=u,
            trading_symbol=pos.instrument_key.split(":", 1)[-1],
            instrument_type=itype,
            contract_value=cv,
            maker_fee_rate=maker_r,
            taker_fee_rate=taker_r,
        )

    def _close_position(self, position_id: str, exit_reason: str) -> Trade | None:
        with self._trade_lock:
            self.risk_gate.sync_utc_day(utc_day_iso())
            pos = next((p for p in self.position_book.all_positions() if p.position_id == position_id), None)
            if pos is None:
                return None
            spec = self.resolver.get_spec(pos.instrument_key) or self._fallback_spec_for_position(pos)
            book = self._books.get(pos.instrument_key)
            ref_px = pos.last_price if pos.last_price > 0.0 else pos.entry_price
            spot_px = None
            if pos.instrument_type == "OPTIONS":
                perp_spec = self.resolver.resolve_perpetual(pos.underlying)
                perp_tick = self._last_ticks.get(perp_spec.instrument_key)
                if perp_tick:
                    spot_px = perp_tick.spot_price or perp_tick.mark_price or perp_tick.ltp
            exit_ord = self.broker.execute_exit(
                instrument_key=pos.instrument_key,
                side=pos.side,
                qty=pos.qty,
                ref_price=ref_px,
                ts_ms=now_ms(),
                spec=spec,
                book=book,
                spot_price=spot_px,
                is_maker=(exit_reason == "TARGET"),
            )
            exit_ctx = self._collect_trade_context(
                underlying=pos.underlying,
                instrument_key=pos.instrument_key,
                instrument_type=pos.instrument_type,
            )
            trade = self.position_book.close_position(
                position_id,
                exit_ord,
                exit_reason,
                exit_context=exit_ctx,
            )
            if trade is not None:
                self.risk_gate.record_realized_pnl(trade.net_pnl, strategy_id=pos.strategy_id)
                try:
                    self.ml_meta_filter.resolve_trade_outcome(
                        trade_key=pos.position_id,
                        net_pnl_inr=trade.net_pnl,
                        resolved_ts_ms=trade.closed_ts_ms,
                    )
                except Exception as exc:
                    logger.warning("ML meta outcome update failed for %s: %s", pos.position_id, exc)
            return trade

    def flatten_all(self, reason: str = "MANUAL_FLATTEN") -> int:
        with self._trade_lock:
            open_ids = [p.position_id for p in self.position_book.all_positions()]
            for pid in open_ids:
                self._close_position(pid, reason)
            if not self.mirror.paused:
                self.mirror.close_all_positions()
            return len(open_ids)

    def _flush_pending_signals(
        self,
        instrument_key: str,
        *,
        exec_ts_ms: int,
        book: BookSnapshot | None = None,
    ) -> list[tuple[Position | None, str]]:
        """Execute queued signals strictly on next-tick ob_l2 bid/ask sorted by ML 0-100 priority."""
        with self._trade_lock:
            queued = self._pending_signals.get(instrument_key)
            if not queued:
                return []
            live_book = book or self._books.get(instrument_key)
            if (
                live_book is None
                or not live_book.bid_prices
                or not live_book.ask_prices
                or live_book.ask_prices[0] <= live_book.bid_prices[0]
                or live_book.bid_prices[0] <= 0.0
            ):
                return []

            ready: list[Signal] = []
            still_waiting: list[Signal] = []
            for sig in queued:
                if exec_ts_ms > sig.ts_ms:
                    ready.append(sig)
                else:
                    still_waiting.append(sig)
            if still_waiting:
                self._pending_signals[instrument_key] = still_waiting
            else:
                self._pending_signals.pop(instrument_key, None)
            if not ready:
                return []

            spread_bps = self._live_spread_bps(live_book, self._last_ticks.get(instrument_key), eval_ts=exec_ts_ms)
            top_book_qty = (
                int(min(live_book.bid_qtys[0], live_book.ask_qtys[0]))
                if (live_book.bid_qtys and live_book.ask_qtys)
                else None
            )
            scored: list[tuple[tuple[Signal, dict[str, float]], MetaScore]] = []
            for sig in ready:
                base_feats = self.feature_bridge.extract_features(
                    sig.underlying,
                    side=sig.side,
                    as_of_ts_ms=exec_ts_ms,
                    spread_bps=spread_bps,
                    top_book_qty=top_book_qty,
                )
                bars_by_tf = {
                    tf: self.feature_bridge.closed_bars(sig.underlying, tf, as_of_ts_ms=exec_ts_ms, limit=96)
                    for tf in (3600, 14400, 86400)
                }
                m_score, enriched_feats = self.ml_meta_filter.score_signal(
                    symbol=sig.underlying,
                    side=sig.side,
                    base_features=base_feats,
                    as_of_ts_ms=exec_ts_ms,
                    bars_by_tf=bars_by_tf,
                )
                self._last_meta_by_strategy[sig.strategy_id] = {
                    "priority_score": m_score.priority_score,
                    "conformal_lb": m_score.conformal_lower_bound,
                    "vetoed": m_score.vetoed,
                    "veto_reason": m_score.veto_reason,
                    "ts_ms": exec_ts_ms,
                }
                scored.append(((sig, enriched_feats), m_score))

            ranked = self.ml_meta_filter.rank_simultaneous_signals(scored)
            results: list[tuple[Position | None, str]] = []
            for (sig, enriched_feats), m_score in ranked:
                if m_score.vetoed:
                    self._record_gate_event(
                        sig,
                        allowed=False,
                        reason=m_score.veto_reason,
                        spread_bps=spread_bps,
                        eval_ts=exec_ts_ms,
                    )
                    results.append((None, m_score.veto_reason))
                    continue
                results.append(
                    self._process_signal(
                        sig,
                        meta_score=m_score,
                        meta_features=enriched_feats,
                    )
                )
            return results

    async def on_tick(self, tick: Tick) -> None:
        self.risk_gate.sync_utc_day(utc_day_iso())
        self._check_funding_settlement()
        previous = self._last_ticks.get(tick.instrument_key)
        if previous and tick.ts_ms < previous.ts_ms:
            return
        if previous and tick.funding_rate is None and previous.funding_rate is not None:
            tick = msgspec.structs.replace(tick, funding_rate=previous.funding_rate)
        self._last_ticks[tick.instrument_key] = tick
        self.recorder.record_tick(tick)

        spec = self.resolver.get_spec(tick.instrument_key)
        self.feature_bridge.ingest_tick(tick, symbol=spec.underlying if spec is not None else "")
        if spec is not None and spec.instrument_type == "FUTURES":
            prev = self._market_telemetry.get(spec.underlying, {})
            spark = list(prev.get("sparkline") or [])
            if not spark or spark[-1] != tick.ltp:
                spark.append(tick.ltp)
                if len(spark) > 60:
                    spark = spark[-60:]
            spread_bps = prev.get("spread_bps", 0.0)
            if tick.bid > 0.0 and tick.ask > tick.bid:
                mid = 0.5 * (tick.bid + tick.ask)
                spread_bps = round(((tick.ask - tick.bid) / mid) * 10_000.0, 2)
            mark_px = tick.mark_price if (tick.mark_price and tick.mark_price > 0.0) else prev.get("mark_price")
            spot_px = tick.spot_price if (tick.spot_price and tick.spot_price > 0.0) else prev.get("spot_price")
            basis_bps = 0.0
            if mark_px and spot_px and spot_px > 0.0:
                basis_bps = round(((float(mark_px) - float(spot_px)) / float(spot_px)) * 10_000.0, 2)
            elif mark_px and tick.ltp > 0.0:
                basis_bps = round(((float(mark_px) - float(tick.ltp)) / float(tick.ltp)) * 10_000.0, 2)
            self._market_telemetry[spec.underlying] = {
                "ltp": tick.ltp,
                "bid": tick.bid or prev.get("bid", 0.0),
                "ask": tick.ask or prev.get("ask", 0.0),
                "bid_qty": prev.get("bid_qty", 0),
                "ask_qty": prev.get("ask_qty", 0),
                "spread_bps": spread_bps,
                "funding_rate": tick.funding_rate if tick.funding_rate is not None else prev.get("funding_rate"),
                "mark_price": mark_px,
                "spot_price": spot_px,
                "basis_bps": basis_bps,
                "oi": tick.oi,
                "ts_ms": tick.ts_ms,
                "sparkline": spark,
            }

        exits = self.position_book.mark_to_market(tick.instrument_key, tick.ltp, tick.ts_ms)
        for pos, reason in exits:
            self._close_position(pos.position_id, reason)

        shadow_exits = self.shadow_book.mark_to_market(tick.instrument_key, tick.ltp, tick.ts_ms)
        for spos, sreason in shadow_exits:
            self._close_shadow_position(spos.position_id, sreason)

        if self.risk_gate.check_daily_drawdown(self.position_book.all_positions()):
            self.flatten_all("DAILY_LOSS_LIMIT")
            return

        if self._pending_signals.get(tick.instrument_key):
            self._flush_pending_signals(tick.instrument_key, exec_ts_ms=tick.ts_ms)

        for sig in self.registry.dispatch_tick(tick):
            self._pending_signals.setdefault(sig.instrument_key, []).append(sig)

        closed_bars = self.bar_builder.on_tick(tick)
        for bar in closed_bars:
            await self.on_candle(bar)

    async def on_candle(self, candle: Candle) -> None:
        key = (candle.instrument_key, candle.timeframe_sec)
        last_ts = self._last_candle_ts.get(key, 0)
        if candle.ts_ms <= last_ts:
            return
        self._last_candle_ts[key] = candle.ts_ms
        self.recorder.record_candle(candle)
        spec = self.resolver.get_spec(candle.instrument_key)
        self.feature_bridge.ingest_candle(candle, symbol=spec.underlying if spec is not None else "")
        if candle.timeframe_sec == 3600:
            if spec is not None and spec.instrument_type == "FUTURES":
                self._update_1h_regime(spec.underlying, candle)
        # Queue emitted signals for next-tick ob_l2 bid/ask execution (zero trigger-price fills)
        for sig in self.registry.dispatch_candle(candle):
            self._pending_signals.setdefault(sig.instrument_key, []).append(sig)

    async def on_book(self, book: BookSnapshot) -> None:
        self._books[book.instrument_key] = book
        self.recorder.record_book(book)
        spec = self.resolver.get_spec(book.instrument_key)
        self.feature_bridge.ingest_book(book, symbol=spec.underlying if spec is not None else "")
        if spec is not None and spec.instrument_type == "FUTURES" and book.bid_prices and book.ask_prices:
            prev = self._market_telemetry.get(spec.underlying, {})
            b0, a0 = book.bid_prices[0], book.ask_prices[0]
            mid = 0.5 * (b0 + a0) if (b0 > 0.0 and a0 > b0) else 0.0
            self._market_telemetry[spec.underlying] = {
                **prev,
                "book_ts_ms": book.ts_ms,
                "bid": b0,
                "ask": a0,
                "bid_qty": sum(book.bid_qtys[:5]),
                "ask_qty": sum(book.ask_qtys[:5]),
                "spread_bps": round(((a0 - b0) / mid) * 10_000.0, 2) if mid > 0 else 0.0,
            }
        for sig in self.registry.dispatch_book(book):
            self._pending_signals.setdefault(sig.instrument_key, []).append(sig)
        self._flush_pending_signals(book.instrument_key, exec_ts_ms=book.ts_ms or now_ms(), book=book)

    def handle_command(self, cmd: str, payload: dict[str, Any]) -> dict[str, Any]:
        if cmd == "set_halted":
            halted = bool(payload.get("halted", True))
            self.risk_gate.set_halted(halted, "MANUAL" if halted else "")
            return {"status": "ok", "halted": self.risk_gate.halted}
        if cmd == "pause_instrument":
            u = str(payload.get("underlying") or "").upper().strip()
            if u not in SUPPORTED_UNDERLYINGS:
                return {"status": "error", "reason": f"Unsupported underlying: {u}"}
            want = payload.get("paused")
            paused = (u not in self.risk_gate.paused_underlyings) if want is None else bool(want)
            is_paused = self.risk_gate.set_underlying_paused(u, paused)
            return {
                "status": "ok",
                "underlying": u,
                "paused": is_paused,
                "paused_underlyings": sorted(self.risk_gate.paused_underlyings),
            }
        if cmd == "flatten_all":
            closed = self.flatten_all("MANUAL_FLATTEN")
            return {"status": "ok", "closed": closed}
        if cmd == "close_position":
            pid = str(payload.get("position_id") or "")
            trade = self._close_position(pid, "MANUAL_EXIT")
            return {
                "status": "ok" if trade is not None else "not_found",
                "position_id": pid,
                "trade_id": trade.trade_id if trade is not None else "",
                "net_pnl": trade.net_pnl if trade is not None else 0.0,
            }
        if cmd == "force_paper_trade":
            underlying = str(payload.get("underlying") or "BTC").upper().strip()
            side = str(payload.get("side") or "BUY").upper().strip()
            if side not in {"BUY", "SELL"}:
                return {"status": "error", "reason": "side must be BUY or SELL"}
            perp = self.resolver.resolve_perpetual(underlying)
            tick = self._last_ticks.get(perp.instrument_key)
            ref_px = tick.ltp if (tick and tick.ltp > 0.0) else float(payload.get("ref_price") or 0.0)
            if ref_px <= 0.0:
                return {"status": "error", "reason": f"No live market price yet for {underlying}"}
            explicit_qty = payload.get("qty")
            qty = int(explicit_qty) if explicit_qty else self._compute_paper_qty(perp.contract_value, ref_px)
            sid = str(payload.get("strategy_id") or f"{underlying.lower()}_fut_trend_breakout")
            sig = Signal(
                signal_id=f"test_{uuid.uuid4().hex[:10]}",
                strategy_id=sid,
                instrument_key=perp.instrument_key,
                side=side,
                qty=max(1, qty),
                ref_price=ref_px,
                ts_ms=now_ms(),
                meta={"reason": "manual_paper_smoke_test"},
                exit_plan=ExitPlan(
                    sl_pct=0.015,
                    target_pct=0.036,
                    trail_activate_pct=0.014,
                    trail_step_pct=0.006,
                    max_hold_min=240,
                    max_spread_bps=50.0,
                ),
                underlying=underlying,
                direction="BULL" if side == "BUY" else "BEAR",
                instrument_type="FUTURES",
            )
            pos, reason = self._process_signal(
                sig,
                allow_mirror=False,
                auto_size=not bool(explicit_qty),
                apply_smart_filters=False,
            )
            if pos is None:
                return {"status": "blocked", "reason": reason}
            return {
                "status": "ok",
                "position_id": pos.position_id,
                "instrument_key": pos.instrument_key,
                "side": pos.side,
                "qty": pos.qty,
                "entry_price": pos.entry_price,
                "stop_price": pos.stop_price,
                "target_price": pos.target_price,
                "strategy_id": pos.strategy_id,
            }
        if cmd == "mirror_toggle":
            want_paused = bool(payload.get("paused", True))
            if not want_paused:
                self.mirror.paused = True
                self.mirror.last_error = "Paper-only desk: live order mirroring is locked off"
                return {**self.mirror.status(), "paper_only": True}
            return {**self.mirror.set_paused(True), "paper_only": True}
        if cmd == "mirror_sync":
            bal = self.mirror.sync_wallet_balance()
            return {"status": "ok", "wallet_balance_inr": bal, "error": self.mirror.last_error}
        if cmd == "reconcile_plugins":
            res = self.plugin_manager.reconcile()
            return {
                "status": "ok",
                "loaded": list(res.loaded),
                "reloaded": list(res.reloaded),
                "draining": list(res.draining),
                "unregistered": list(res.unregistered),
                "errors": dict(res.errors),
            }
        if cmd == "generate_digest":
            digest = self.generate_daily_digest(trigger=str(payload.get("trigger") or "manual"))
            return {"status": "ok", "digest": digest}
        return {"status": "unknown_command"}

    def _build_options_telemetry(self) -> list[dict[str, Any]]:
        from datetime import UTC, datetime

        now_dt = datetime.now(UTC)
        rows: list[dict[str, Any]] = []
        for u in OPTIONS_ENABLED_UNDERLYINGS:
            ce_key = ""
            pe_key = ""
            for sid in self.registry.list_ids():
                strat = self.registry.get(sid)
                if strat is None:
                    continue
                if getattr(strat, "underlying", "") == u and getattr(strat, "instrument_type", "") == "OPTIONS":
                    ce_key = str(getattr(strat, "ce_key", "") or ce_key)
                    pe_key = str(getattr(strat, "pe_key", "") or pe_key)
                    if ce_key and pe_key:
                        break
            ce_spec = self.resolver.get_spec(ce_key) if ce_key else self.resolver.resolve_atm_option(u, "CE")
            pe_spec = self.resolver.get_spec(pe_key) if pe_key else self.resolver.resolve_atm_option(u, "PE")
            ce_tick = self._last_ticks.get(ce_spec.instrument_key) if ce_spec else None
            pe_tick = self._last_ticks.get(pe_spec.instrument_key) if pe_spec else None
            expiry_iso = (ce_spec.expiry_iso if ce_spec else "") or (pe_spec.expiry_iso if pe_spec else "")
            hours_to_expiry: float | None = None
            hours_to_roll_cutoff: float | None = None
            if expiry_iso:
                try:
                    raw_exp = expiry_iso if ("T" in expiry_iso or ":" in expiry_iso) else f"{expiry_iso}T12:00:00Z"
                    exp_dt = datetime.fromisoformat(raw_exp.replace("Z", "+00:00"))
                    if exp_dt.tzinfo is None:
                        exp_dt = exp_dt.replace(tzinfo=UTC)
                    hrs = (exp_dt - now_dt).total_seconds() / 3600.0
                    hours_to_expiry = round(max(0.0, hrs), 1)
                    hours_to_roll_cutoff = round(max(0.0, hrs - 2.0), 1)
                except Exception:
                    pass
            rows.append(
                {
                    "underlying": u,
                    "strike": ce_spec.strike if ce_spec else 0.0,
                    "ce_symbol": ce_spec.trading_symbol if ce_spec else "—",
                    "pe_symbol": pe_spec.trading_symbol if pe_spec else "—",
                    "ce_mark": round(float(ce_tick.mark_price or ce_tick.ltp), 2) if ce_tick else None,
                    "pe_mark": round(float(pe_tick.mark_price or pe_tick.ltp), 2) if pe_tick else None,
                    "expiry_iso": expiry_iso,
                    "hours_to_expiry": hours_to_expiry,
                    "hours_to_roll_cutoff": hours_to_roll_cutoff,
                }
            )
        return rows

    def _build_scanner_rows(self) -> list[dict[str, Any]]:
        now = now_ms()
        rows: list[dict[str, Any]] = []
        open_sids = {p.strategy_id for p in self.position_book.all_positions()}
        shadow_open_sids = {p.strategy_id for p in self.shadow_book.all_positions()}
        locked = set(self.risk_gate.locked_strategies(self.risk_gate.max_strategy_loss_streak))
        recs = self.plugin_manager.records()
        for sid in sorted(recs.keys()):
            rec = recs[sid]
            m = rec.manifest
            strat = self.registry.get(sid)
            sc = strat.scanner_status(now) if (strat is not None and hasattr(strat, "scanner_status")) else {}
            u = m.underlying.upper()
            reg = self._regime_1h.get(u, {})
            gate = self._last_gate_by_strategy.get(sid, {})
            contract = (
                f"{u} ATM Opt"
                if m.instrument_type == "OPTIONS"
                else (self.resolver.resolve_perpetual(u).trading_symbol if u in SUPPORTED_UNDERLYINGS else u)
            )
            if strat is not None and m.instrument_type == "OPTIONS":
                ce_k = str(getattr(strat, "ce_key", "") or "").split(":", 1)[-1]
                pe_k = str(getattr(strat, "pe_key", "") or "").split(":", 1)[-1]
                if ce_k or pe_k:
                    contract = f"{ce_k} / {pe_k}"
            if sid in open_sids:
                status_tag = "IN_POSITION"
            elif sid in shadow_open_sids:
                status_tag = "SHADOW_OPEN"
            elif sid in locked:
                status_tag = "STREAK_LOCK"
            elif m.lifecycle_state == "SHADOW":
                status_tag = "SHADOW"
            elif sc.get("session_open", True):
                status_tag = "SCANNING"
            else:
                status_tag = "OFF_SESSION"
            rows.append(
                {
                    "strategy_id": sid,
                    "underlying": u,
                    "instrument_type": m.instrument_type,
                    "lifecycle_state": m.lifecycle_state,
                    "status": status_tag,
                    "timeframe_min": sc.get("timeframe_min", max(1, m.timeframes_sec[0] // 60)),
                    "bars": sc.get("bars", 0),
                    "regime_1h": reg.get("trend", "—"),
                    "state_note": sc.get("state", "Warming up"),
                    "contract": contract,
                    "last_gate": gate.get("reason", "—"),
                }
            )
        return rows

    def state_snapshot(self) -> dict[str, Any]:
        now = now_ms()
        ws_age = now - self.feed.last_data_ts_ms if self.feed.last_data_ts_ms else 10**12
        rest_age = now - self._last_data_ts_ms if self._last_data_ts_ms else 10**12
        if self.feed.connected and ws_age < 15_000:
            mode = "ws"
        elif rest_age < 15_000:
            mode = "rest_fallback"
        else:
            mode = "standby"
        self._feed_mode = mode
        last_ts = max(self.feed.last_data_ts_ms, self._last_data_ts_ms)
        return {
            "feed": {
                "connected": mode in {"ws", "rest_fallback"},
                "ws_connected": self.feed.connected,
                "cancel_only": self._cancel_only,
                "status_checked_ms": self._status_checked_ms,
                "mode": mode,
                "last_msg_ts_ms": last_ts or self.feed.last_msg_ts_ms,
                "last_data_ts_ms": last_ts,
                "market_count": len(self._market_telemetry),
                "reconnect_count": self.feed.reconnect_count,
            },
            "market": dict(self._market_telemetry),
            "regime_1h": dict(self._regime_1h),
            "scanner": self._build_scanner_rows(),
            "options_telemetry": self._build_options_telemetry(),
            "risk": self.risk_gate.snapshot(self.position_book.all_positions()),
            "positions": self.position_book.to_dicts(),
            "strategies": self.plugin_manager.status_snapshot(),
            "shadow_positions": self.shadow_book.to_dicts(),
            "shadow_open_count": len(self.shadow_book.all_positions()),
            "mirror": {**self.mirror.status(), "paper_only": True},
            "latest_digest": latest_digest_meta(self.digests_dir),
        }

    async def poll_rest_tickers_once(self) -> int:
        """Fetch a REST /v2/tickers snapshot for subscribed symbols and feed on_tick."""
        if not self._symbol_to_key:
            return 0
        tickers = await asyncio.to_thread(
            self.resolver.fetch_live_tickers,
            set(self._symbol_to_key.keys()),
        )
        count = 0
        for sym, row in tickers.items():
            payload = dict(row)
            payload["type"] = "v2/ticker"
            payload["symbol"] = sym
            tick, _ = parse_delta_message(
                payload,
                self._symbol_to_key,
                funding_is_percent=True,
            )
            if tick is not None and row.get("timestamp"):
                if not -5000 <= now_ms() - tick.ts_ms < 15_000:
                    continue
                previous = self._last_ticks.get(tick.instrument_key)
                if previous and tick.ts_ms <= previous.ts_ms:
                    if tick.funding_rate is not None:
                        self._last_ticks[tick.instrument_key] = msgspec.structs.replace(
                            previous, funding_rate=tick.funding_rate
                        )
                    continue
                self._last_data_ts_ms = max(self._last_data_ts_ms, tick.ts_ms)
                await self.on_tick(tick)
                count += 1
        return count

    async def check_exchange_status(self) -> None:
        symbols = {spec.trading_symbol for spec in self.resolver.all_perpetuals().values()}
        rows = await asyncio.to_thread(self.resolver.fetch_products)
        statuses = {row["symbol"]: row.get("trading_status") for row in rows if row.get("symbol") in symbols}
        if len(statuses) != len(symbols) or not all(statuses.values()):
            raise ValueError("Incomplete perpetual trading status")
        restricted = sorted(sym for sym, status in statuses.items() if "cancel_only" in status)
        if restricted != self._cancel_only:
            logger.info("Delta cancel-only instruments: %s", restricted)
        self._cancel_only = restricted
        self._status_checked_ms = now_ms()

    async def exchange_status_loop(self) -> None:
        while True:
            try:
                await self.check_exchange_status()
            except Exception as exc:
                logger.warning("Delta status check failed: %s", exc)
            await asyncio.sleep(60)

    async def rest_poll_loop(self, interval_sec: float = 3.0) -> None:
        """Seed market immediately and keep quiet symbols/options fresh alongside WS."""
        last_quiet_refresh_ms = 0
        while True:
            now = now_ms()
            ws_age = now - self.feed.last_data_ts_ms if self.feed.last_data_ts_ms else 10**12
            quiet_due = (now - last_quiet_refresh_ms) >= 5_000
            has_stale_opt = any(
                (now - (self._last_ticks[k].ts_ms if k in self._last_ticks else 0)) > 6_000
                for k in self._symbol_to_key.values()
            )
            # Compact WS tickers omit funding. Refresh it even on a busy socket.
            funding_due = now - last_quiet_refresh_ms >= 30_000
            if ws_age > 5_000 or not self._market_telemetry or (quiet_due and has_stale_opt) or funding_due:
                try:
                    await self.poll_rest_tickers_once()
                    last_quiet_refresh_ms = now_ms()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning("REST /v2/tickers fallback poll failed: %s", exc)
            await asyncio.sleep(interval_sec)
            try:
                await asyncio.to_thread(self.recorder.flush)
            except Exception:
                pass

    async def wallet_sync_loop(self, interval_sec: float = 60.0) -> None:
        """Keep read-only Delta India wallet balance & live USD/INR rate synced."""
        while True:
            if self.mirror.configured and not self.mirror.paused:
                try:
                    await asyncio.to_thread(self.mirror.sync_wallet_balance)
                    live_fx = float(self.mirror.usd_inr_rate or 0.0)
                    if 50.0 <= live_fx <= 150.0:
                        self.broker.usd_inr_rate = live_fx
                        self.position_book.usd_inr_rate = live_fx
                        self.shadow_book.usd_inr_rate = live_fx
                        self.risk_gate.usd_inr_rate = live_fx
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning("Wallet sync failed: %s", exc)
            await asyncio.sleep(interval_sec)
            try:
                await asyncio.to_thread(self.recorder.flush)
            except Exception:
                pass

    async def time_stop_loop(self, interval_sec: float = 15.0) -> None:
        """Periodically enforce TIME_STOP / DEAD_SCRATCH even if ticks pause on quiet contracts."""
        while True:
            await asyncio.sleep(interval_sec)
            try:
                now = now_ms()
                exits = self.position_book.check_time_stops(now)
                for pos, reason in exits:
                    self._close_position(pos.position_id, reason)
                for spos, sreason in self.shadow_book.check_time_stops(now):
                    self._close_shadow_position(spos.position_id, sreason)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Periodic time-stop sweep failed: %s", exc)

    async def warmup_history_candles(self, *, lookback_sec: int = 86_400) -> int:
        """Seed closed 5m/15m/30m/1h/2h/4h historical candles on startup so all strategies & regimes are warm."""
        tf_res = {
            300: ("5m", 28_800),
            900: ("15m", 86_400),
            1800: ("30m", max(lookback_sec, 172_800)),
            3600: ("1h", 259_200),
            7200: ("2h", 432_000),
            14400: ("4h", 864_000),
        }
        now_sec = int(time.time())
        total_bars = 0
        for tf_sec in self.bar_builder.timeframes_sec:
            if tf_sec == 60:
                continue
            res_str, lb_sec = tf_res.get(tf_sec, (f"{tf_sec // 60}m", lookback_sec))
            current_bucket_sec = (now_sec // tf_sec) * tf_sec
            for u in SUPPORTED_UNDERLYINGS:
                perp = self.resolver.resolve_perpetual(u)
                try:
                    rows = await asyncio.to_thread(
                        self.resolver.fetch_history_candles,
                        perp.trading_symbol,
                        resolution=res_str,
                        lookback_sec=lb_sec,
                    )
                except Exception as exc:
                    logger.warning("History candle warmup failed for %s (%s): %s", perp.trading_symbol, res_str, exc)
                    continue
                for r in rows:
                    t_sec = int(r["time"])
                    if t_sec >= current_bucket_sec:
                        continue
                    candle = Candle(
                        instrument_key=perp.instrument_key,
                        timeframe_sec=tf_sec,
                        ts_ms=t_sec * 1000,
                        open=float(r["open"]),
                        high=float(r["high"]),
                        low=float(r["low"]),
                        close=float(r["close"]),
                        volume=int(float(r.get("volume") or 0)),
                        oi=0,
                    )
                    key = (perp.instrument_key, tf_sec)
                    if candle.ts_ms <= self._last_candle_ts.get(key, 0):
                        continue
                    self._last_candle_ts[key] = candle.ts_ms
                    self.feature_bridge.ingest_candle(candle, symbol=u)
                    if tf_sec == 3600:
                        self._update_1h_regime(u, candle)
                    # Warm indicator buffers only; suppress historical signal execution.
                    self.registry.dispatch_candle(candle)
                    total_bars += 1
        return total_bars

    async def universe_refresh_loop(self, interval_sec: float = 1800.0) -> None:
        """Periodically refresh Delta products & roll ATM option strikes for 24/7 operation."""
        while True:
            await asyncio.sleep(interval_sec)
            try:
                await asyncio.to_thread(self.recorder.flush)
            except Exception:
                pass
            try:
                await asyncio.to_thread(self.bootstrap_universe, fetch_live_products=True)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Periodic universe refresh failed: %s", exc)

    def generate_daily_digest(self, *, trigger: str = "manual") -> dict[str, Any]:
        """Generate and persist a past-24h institutional EOD Quant Digest."""
        frozen_path = self.data_dir / "frozen_strategies.json"
        frozen_list: list[str] = []
        if frozen_path.is_file():
            try:
                loaded = json.loads(frozen_path.read_text(encoding="utf-8"))
                if isinstance(loaded, list):
                    frozen_list = [str(x) for x in loaded if str(x).strip()]
            except Exception:
                pass
        digest = generate_24h_digest(
            self.store,
            digests_dir=self.digests_dir,
            logs_dir=ROOT_DIR / "logs",
            capital_pool=self.settings.paper_capital_pool,
            frozen_strategies=frozen_list,
            trigger=trigger,
        )
        self._last_digest_utc_day = str(digest.get("utc_day") or utc_day_iso())
        return digest

    async def daily_digest_loop(self) -> None:
        """Auto-generate one past-24h EOD Quant Digest daily right after 00:00 UTC rollover."""
        await asyncio.sleep(10.0)
        try:
            today = utc_day_iso()
            latest = latest_digest_meta(self.digests_dir)
            if not latest or str(latest.get("utc_day") or "") != today:
                await asyncio.to_thread(self.generate_daily_digest, trigger="auto_daily")
            else:
                self._last_digest_utc_day = today
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Startup daily digest catch-up failed: %s", exc)

        while True:
            sleep_sec = seconds_until_next_utc_rollover()
            await asyncio.sleep(sleep_sec)
            try:
                today = utc_day_iso()
                if self._last_digest_utc_day != today:
                    await asyncio.to_thread(self.generate_daily_digest, trigger="auto_00utc")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("00:00 UTC daily digest generation failed: %s", exc)

    async def run_forever(self) -> None:
        if self.mirror.configured and not self.mirror.paused:
            try:
                await asyncio.to_thread(self.mirror.sync_wallet_balance)
                live_fx = float(self.mirror.usd_inr_rate or 0.0)
                if 50.0 <= live_fx <= 150.0:
                    self.broker.usd_inr_rate = live_fx
                    self.position_book.usd_inr_rate = live_fx
                    self.shadow_book.usd_inr_rate = live_fx
                    self.risk_gate.usd_inr_rate = live_fx
            except Exception as exc:
                logger.warning("Startup wallet sync failed: %s", exc)
        await asyncio.to_thread(self.bootstrap_universe, fetch_live_products=True)
        try:
            await self.poll_rest_tickers_once()
        except Exception as exc:
            logger.warning("Initial REST ticker seed failed: %s", exc)
        self.bus.subscribe("tick", self.on_tick)
        self.bus.subscribe("book", self.on_book)

        async def _bg_warmup() -> None:
            try:
                bars = await self.warmup_history_candles()
                logger.info("Background history candle warmup complete (%d bars)", bars)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Background history candle warmup failed: %s", exc)

        warmup_task = asyncio.create_task(_bg_warmup())
        watch_task = asyncio.create_task(self.plugin_manager.watch_loop(interval_sec=3.0))
        feed_task = asyncio.create_task(self.feed.run())
        rest_task = asyncio.create_task(self.rest_poll_loop(interval_sec=3.0))
        wallet_task = asyncio.create_task(self.wallet_sync_loop(interval_sec=60.0))
        time_stop_task = asyncio.create_task(self.time_stop_loop(interval_sec=15.0))
        refresh_task = asyncio.create_task(self.universe_refresh_loop(interval_sec=1800.0))
        digest_task = asyncio.create_task(self.daily_digest_loop())
        status_task = asyncio.create_task(self.exchange_status_loop())
        try:
            await asyncio.gather(
                warmup_task, watch_task, feed_task, rest_task, wallet_task, time_stop_task, refresh_task, digest_task,
                status_task,
            )
        finally:
            await self.feed.stop()
            tasks = (
                warmup_task,
                watch_task,
                feed_task,
                rest_task,
                wallet_task,
                time_stop_task,
                refresh_task,
                digest_task,
                status_task,
            )
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self.recorder.flush()
