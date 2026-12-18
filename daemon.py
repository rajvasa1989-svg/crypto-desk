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
import sqlite3
import threading
import time
import uuid
from collections import deque
from pathlib import Path
from typing import IO, Any

import msgspec

from config import (
    OPTIONS_ENABLED_UNDERLYINGS,
    ROOT_DIR,
    RWA_UNDERLYINGS,
    SUPPORTED_UNDERLYINGS,
    Settings,
    load_settings,
)
from core.clock import FUNDING_HOURS_UTC, now_ms, now_utc, utc_day_iso
from core.desk_backup import DeskBackup
from core.desk_research import research_report
from core.event_bus import EventBus
from core.models import BookSnapshot, Candle, ContractSpec, ExitPlan, Order, Position, Signal, Tick, Trade
from core.quant_decisions import position_outcomes
from core.quant_digest import generate_24h_digest, latest_digest_meta, seconds_until_next_utc_rollover
from core.store import DeskStore
from core.utils import acquire_exclusive_lock, compute_isolated_margin_pct
from execution.delta_live_mirror import DeltaLiveMirror
from execution.iron_condor import (
    CondorBookState,
    CondorLegQuote,
    CondorPlan,
    deserialize_condor_state,
    parse_delta_option_ticker,
    serialize_condor_state,
    step_iron_condors,
)
from execution.paper_brain import PaperBrain
from execution.paper_broker import PaperBroker, calculate_delta_charges, futures_stop_cost_fraction
from execution.position_book import PositionBook
from execution.rejected import RejectedBook
from execution.risk_gate import RiskGate
from feature_bridge import FeatureBridge
from feed.bar_builder import BarBuilder
from feed.delta_resolver import UNDERLYING_PROFILES, DeltaProductResolver
from feed.delta_ws import DeltaFeed, parse_delta_message
from feed.market_flow import MarketFlow, resolve_decision_price
from feed.market_recorder import MarketDataRecorder
from ml_meta_filter import MetaScore, MLMetaFilter
from strategy.base import OptionStrategy, StrategyRegistry
from strategy.checkmate_ml_shadow import CheckmateMLShadow
from strategy.loader import DynamicPluginManager
from strategy.plugins._helpers import atr_value, ema_series
from strategy.staged_trade_manager import (
    analyze_market_regime,
    evaluate_staged_position_management,
    score_and_filter_entry_signal,
    strategy_archetype,
)
from strategy.thesis_arbitrator import (
    ArbitrationCandidate,
    RecentExitContext,
    arbitrate_bar_candidates,
    classify_archetype_family,
)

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
        self._pending_marks: dict[str, list[int]] = {}
        for row in self.store.query(
            "SELECT instrument_key, blocked_ms FROM blocked_marks WHERE observed_ms IS NULL AND blocked_ms >= ?",
            (now_ms() - 960_000,),
        ):
            self._pending_marks.setdefault(row["instrument_key"], []).append(row["blocked_ms"])
        for row in self.store.query(
            "SELECT instrument_key, closed_ms FROM exit_marks WHERE observed_ms IS NULL AND closed_ms >= ?",
            (now_ms() - 960_000,),
        ):
            self._pending_marks.setdefault(row["instrument_key"], []).append(row["closed_ms"])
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
            max_strategy_loss_streak=(
                0 if self.settings.paper_lenient_mode else self.settings.max_strategy_loss_streak
            ),
            default_leverage_margin_pct=self.settings.futures_min_margin_pct,
            max_open_risk_pct_of_daily_sl=self.settings.open_risk_pct_of_daily_sl,
            enforce_cluster_caps=not self.settings.paper_lenient_mode,
        )
        self.rejected = RejectedBook(DeskStore(self.data_dir / "rejected_desk.db"), self.risk_gate)
        self._research: dict[str, Any] = {}
        self._last_processed_ms = now_ms()
        self._engine_heartbeat_ms = 0
        self._research_errors = 0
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
        self._engine_lock_handle: IO[str] | None = None
        self._shadow_cumulative_pnl: float = 0.0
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
        self._last_entry_candle_ts: dict[tuple[str, str], int] = {}
        self._last_entry_key_ts: dict[tuple[str, str, str, str], int] = {}
        self._gate_counts: dict[tuple[str, str], tuple[int, int]] = {}
        self._trial_results: dict[str, dict[str, Any]] = {}
        self._last_gate_by_strategy: dict[str, dict[str, Any]] = {}
        self._candles_1h: dict[str, deque[Candle]] = {}
        self._regime_1h: dict[str, dict[str, Any]] = {}
        self._pending_signals: dict[str, list[Signal]] = {}
        self._last_meta_by_strategy: dict[str, dict[str, Any]] = {}
        self._market_flows: dict[str, MarketFlow] = {}
        self._recent_exits_by_underlying: dict[str, RecentExitContext] = {}
        self._staged_runner_state: dict[str, dict[str, Any]] = {}
        self._brain_refresh_task: asyncio.Task[None] | None = None
        self.feature_bridge = FeatureBridge()
        self.ml_meta_filter = MLMetaFilter(
            state_path=self.data_dir / "ml_meta_state.bin",
            veto_enabled=bool(self.settings.ml_veto_enabled and not self.settings.paper_lenient_mode),
        )
        if self.ml_meta_filter.has_hmac_key:
            try:
                self.ml_meta_filter.load_state()
            except Exception as exc:
                logger.warning("ML meta-filter state load skipped (%s)", exc)
        self.checkmate_ml_shadow = CheckmateMLShadow(
            shadow_store=self.shadow_store, background=True,
            jsonl_path=self.data_dir / "checkmate_ml_v6_shadow.jsonl",
        )
        self._hydrate_funding_slots()
        self.paper_brain = PaperBrain(
            self.store,
            usd_inr_rate=self.settings.usd_inr_rate,
            spec_resolver=self.resolver.get_spec,
        )
        self.paper_brain.refresh()
        self.desk_backup = DeskBackup(
            self.data_dir / "crypto_desk.db",
            self.data_dir / "shadow_desk.db",
        )
        self._shadow_condor_state: CondorBookState = CondorBookState()
        self._shadow_condor_last_step_ms: int = 0
        self._shadow_condor_last_error: str = ""
        self._hydrate_shadow_condors()
        self._hydrate_risk_pnl()

    def _get_market_flow(self, underlying: str) -> MarketFlow:
        u = underlying.upper()
        flow = self._market_flows.get(u)
        if flow is None:
            flow = MarketFlow()
            self._market_flows[u] = flow
        return flow

    def _market_flow_summary(self, now_ts_ms: int) -> dict[str, Any]:
        return {
            u: flow.snapshot(now_ts_ms).to_dict()
            for u, flow in sorted(self._market_flows.items())
        }

    def _hydrate_risk_pnl(self) -> None:
        today = utc_day_iso()
        self.risk_gate.sync_utc_day(today)
        rows = self.store.query(
            "SELECT trade_id, position_id, exit_reason, net_pnl, closed_ts_ms, strategy_id "
            "FROM trades ORDER BY closed_ts_ms ASC, rowid ASC"
        )
        outcomes = position_outcomes(rows)
        self.risk_gate._strategy_loss_streak.clear()
        cum = 0.0
        day = 0.0
        for r in rows:
            pnl = float(r["net_pnl"])
            cum += pnl
            d_iso = now_utc().fromtimestamp(int(r["closed_ts_ms"]) / 1000.0, tz=now_utc().tzinfo).date().isoformat()
            if d_iso == today:
                day += pnl
                sid = str(r.get("strategy_id") or "")
                if sid and r["trade_id"] in outcomes:
                    pnl = outcomes[r["trade_id"]]
                    if pnl < 0.0:
                        self.risk_gate._strategy_loss_streak[sid] = (
                            self.risk_gate._strategy_loss_streak.get(sid, 0) + 1
                        )
                    elif pnl > 0.0:
                        self.risk_gate._strategy_loss_streak[sid] = 0
        self.risk_gate.hydrate_pnl(daily_realized_inr=day, cumulative_realized_inr=cum)
        try:
            rs_rows = self.store.query(
                "SELECT value_json FROM risk_state WHERE key = ? LIMIT 1",
                ("manual_risk_state",),
            )
            if rs_rows:
                self.risk_gate.hydrate_manual_state(json.loads(str(rs_rows[0]["value_json"] or "{}")))
        except Exception:
            logger.warning("Manual risk_state hydration skipped", exc_info=True)
        shadow_rows = self.shadow_store.query("SELECT net_pnl FROM trades")
        self._shadow_cumulative_pnl = sum(float(r["net_pnl"] or 0.0) for r in shadow_rows)

    def _persist_manual_risk_state(self) -> None:
        try:
            self.store.execute(
                "INSERT OR REPLACE INTO risk_state (key, value_json, updated_ts_ms) VALUES (?, ?, ?)",
                ("manual_risk_state", json.dumps(self.risk_gate.export_manual_state()), now_ms()),
            )
        except Exception:
            logger.warning("Failed to persist manual risk_state", exc_info=True)

    def _hydrate_shadow_condors(self) -> None:
        try:
            rows = self.shadow_store.query(
                "SELECT value_json, updated_ts_ms FROM risk_state WHERE key = ? LIMIT 1",
                ("shadow_condors",),
            )
            if rows:
                self._shadow_condor_state = deserialize_condor_state(
                    json.loads(str(rows[0]["value_json"] or "{}"))
                )
                self._shadow_condor_last_step_ms = int(rows[0].get("updated_ts_ms") or 0)
        except Exception:
            logger.warning("Shadow condors hydration skipped", exc_info=True)

    def _persist_shadow_condors(self, ts_ms: int) -> None:
        try:
            self.shadow_store.execute(
                "INSERT OR REPLACE INTO risk_state (key, value_json, updated_ts_ms) VALUES (?, ?, ?)",
                ("shadow_condors", json.dumps(serialize_condor_state(self._shadow_condor_state)), ts_ms),
            )
        except Exception:
            logger.warning("Failed to persist shadow_condors state", exc_info=True)

    def shadow_condors_snapshot(self) -> dict[str, Any]:
        raw = serialize_condor_state(self._shadow_condor_state)
        plan_status = raw.pop("status", {})
        return {
            **raw,
            "plan_status": plan_status,
            "last_step_ts_ms": self._shadow_condor_last_step_ms,
            "last_error": self._shadow_condor_last_error,
            "underlyings": list(OPTIONS_ENABLED_UNDERLYINGS),
        }

    def step_shadow_condors_once(
        self,
        *,
        quotes: list[CondorLegQuote] | None = None,
        now_ts_ms: int | None = None,
    ) -> dict[str, Any]:
        ts_ms = int(now_ts_ms if now_ts_ms is not None else now_ms())
        contract_values = {
            u: float(
                UNDERLYING_PROFILES[u].contract_value if u in UNDERLYING_PROFILES else 0.001
            )
            for u in OPTIONS_ENABLED_UNDERLYINGS
        }
        parsed_quotes: list[CondorLegQuote]
        if quotes is not None:
            parsed_quotes = list(quotes)
        else:
            live_tickers = self.resolver.fetch_live_tickers()
            parsed_quotes = []
            for sym, row in live_tickers.items():
                if not isinstance(row, dict):
                    continue
                q = parse_delta_option_ticker(sym, row, now_ms=ts_ms)
                if q is not None and q.underlying in OPTIONS_ENABLED_UNDERLYINGS:
                    parsed_quotes.append(q)
        budget_inr = max(5_000.0, float(self.settings.shadow_capital_pool) * 0.25)
        with self._trade_lock:
            plans = [
                CondorPlan(
                    plan_id=f"{u.lower()}_shadow_iron_condor_24h",
                    underlying=u,
                    bars_1h=[
                        {"ts_ms": c.ts_ms, "close": c.close}
                        for c in list(self._candles_1h.get(u, ()))
                    ],
                )
                for u in OPTIONS_ENABLED_UNDERLYINGS
            ]
            self._shadow_condor_state = step_iron_condors(
                self._shadow_condor_state,
                parsed_quotes,
                plans,
                now_ms=ts_ms,
                fx=self.risk_gate.usd_inr_rate,
                budget_inr=budget_inr,
                contract_values=contract_values,
            )
            self._shadow_condor_last_step_ms = ts_ms
            self._shadow_condor_last_error = ""
            self._persist_shadow_condors(ts_ms)
            return self.shadow_condors_snapshot()

    async def shadow_condor_loop(self, interval_sec: float = 180.0) -> None:
        """Run the 4-leg synchronous Iron Condor shadow engine every minute."""
        await asyncio.sleep(15.0)
        while True:
            try:
                await asyncio.to_thread(self.step_shadow_condors_once)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._shadow_condor_last_error = str(exc)
                logger.warning("Shadow iron condor loop error: %s", exc)
            await asyncio.sleep(interval_sec)

    def acquire_engine_lock(self) -> None:
        """Acquire exclusive engine lock on `data_dir/.engine.lock` so only one writer runs."""
        if self._engine_lock_handle is not None:
            return
        self._engine_lock_handle = acquire_exclusive_lock(
            self.data_dir / ".engine.lock", record_pid=True
        )

    def release_engine_lock(self) -> None:
        """Release the exclusive engine lock if currently held by this daemon."""
        if self._engine_lock_handle is not None:
            try:
                self._engine_lock_handle.close()
            finally:
                self._engine_lock_handle = None

    def _compute_used_margin_inr(self, active_book: PositionBook) -> float:
        used_margin = 0.0
        for p in active_book.all_positions():
            p_spec = (
                self.resolver.get_spec(p.instrument_key)
                if (p.initial_margin_pct <= 0.0 or p.maintenance_margin_pct <= 0.0)
                else None
            )
            used_margin += self.risk_gate.estimate_margin_inr(
                price=p.entry_price,
                qty=p.qty,
                contract_value=p.contract_value,
                instrument_type=p.instrument_type,
                initial_margin_pct=(
                    p.initial_margin_pct
                    if p.initial_margin_pct > 0.0
                    else (p_spec.initial_margin_pct if p_spec is not None else 0.0)
                ),
                maintenance_margin_pct=(
                    p.maintenance_margin_pct
                    if p.maintenance_margin_pct > 0.0
                    else (p_spec.maintenance_margin_pct if p_spec is not None else 0.0)
                ),
                sl_pct=float(p.exit_plan.sl_pct) if p.exit_plan is not None else 0.0,
                side=p.side,
            )
        return used_margin

    def _compute_default_target_notional(
        self,
        *,
        itype: str,
        cap: float,
        free_margin: float,
        lot_inr: float,
        sl_pct: float | None,
        spec: ContractSpec | None,
        active_book: PositionBook,
        side: str,
        trial: bool,
        cap_lots: int,
    ) -> tuple[float, int] | None:
        if itype == "OPTIONS":
            opt_risk_pct = (
                self.settings.options_risk_pct
                if self.settings.options_risk_pct > 0.0
                else self.settings.futures_risk_pct
            )
            risk_inr = cap * opt_risk_pct
            sl = max(float(sl_pct or 0.25), 0.08)
            desired_notional = risk_inr / sl
            affordable = free_margin / (2.5 if side.upper() == "SELL" else 1.0)
            if min(desired_notional, affordable) < lot_inr:
                return None
            return min(desired_notional, affordable), min(cap_lots, int(affordable / lot_inr))

        risk_inr = cap * self.settings.futures_risk_pct
        sl = max(float(sl_pct or 0.015), 0.005)
        # Executable futures signals have a verified contract. Keep price risk separate for R-based exits.
        loss_fraction = sl
        if spec is not None:
            loss_fraction = futures_stop_cost_fraction(spec, side, sl, self.broker.fallback_slippage_bps)
            # All downstream multipliers must respect the same per-trade budget.
            cap_lots = min(cap_lots, int(risk_inr / (lot_inr * loss_fraction)))
        desired_notional = risk_inr / loss_fraction
        eff_margin_pct = compute_isolated_margin_pct(
            instrument_type=itype,
            sl_pct=sl,
            initial_margin_pct=spec.initial_margin_pct if spec is not None else 0.0,
            maintenance_margin_pct=spec.maintenance_margin_pct if spec is not None else 0.0,
            min_margin_pct=self.risk_gate.default_leverage_margin_pct,
        )
        pool_notional_cap = free_margin / eff_margin_pct
        max_single_notional = cap * max(0.25, float(self.settings.max_futures_notional_mult))
        if trial and active_book is self.position_book and self.risk_gate.open_risk_cap_inr > 0.0:
            used_risk = sum(self.risk_gate.position_risk_at_stop_inr(p) for p in active_book.all_positions())
            remaining = max(0.0, self.risk_gate.open_risk_cap_inr - used_risk)
            headroom = min(1.0, max(0.0, remaining / max(risk_inr, 1.0) - 1.0))
            ceiling = max_single_notional * (1.0 + headroom / 3.0)
            max_single_notional = min(ceiling, remaining / loss_fraction, desired_notional)
            if min(max_single_notional, pool_notional_cap) < lot_inr:
                return None
        capped_notional = min(desired_notional, max_single_notional)
        target_notional = min(capped_notional, pool_notional_cap) if free_margin > 0.0 else capped_notional
        if target_notional < lot_inr:
            return None
        return target_notional, min(cap_lots, int(min(max_single_notional, pool_notional_cap) / lot_inr))

    @staticmethod
    def _apply_spec_and_book_lot_caps(
        itype: str, cap_lots: int, spec: ContractSpec | None, book: BookSnapshot | None, side: str
    ) -> int:
        if spec is not None:
            if spec.position_size_limit > 0:
                cap_lots = min(cap_lots, spec.position_size_limit)
            if itype == "OPTIONS" and spec.impact_size > 0:
                cap_lots = min(cap_lots, spec.impact_size)
        if itype == "OPTIONS" and book is not None:
            levels = book.bid_qtys if side.upper() == "SELL" else book.ask_qtys
            visible = int(sum(q for q in levels[:15] if q > 0))
            if visible > 0:
                cap_lots = min(cap_lots, visible)
        return cap_lots

    def _compute_sizing_limits(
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
        position_book: PositionBook | None = None,
        capital_pool: float | None = None,
        side: str = "BUY",
        trial: bool = False,
    ) -> tuple[int, int]:
        """Compute (base_qty, cap_lots) using risk-parity sizing isolated to the target ledger."""
        if price is None or price <= 0.0 or contract_value <= 0.0:
            return 1, 1
        lot_inr = price * contract_value * self.risk_gate.usd_inr_rate
        if lot_inr <= 0.0:
            return 1, 1

        active_book = position_book or self.position_book
        cap = (
            max(1_000.0, float(capital_pool))
            if capital_pool is not None
            else self.risk_gate.rolling_capital
        )
        free_margin = max(0.0, cap * self.settings.max_capital_util_pct - self._compute_used_margin_inr(active_book))
        itype = instrument_type.upper()
        cap_lots = max_qty if max_qty is not None else (2_000 if itype == "OPTIONS" else 10_000)

        if target_notional_inr is None:
            computed = self._compute_default_target_notional(
                itype=itype,
                cap=cap,
                free_margin=free_margin,
                lot_inr=lot_inr,
                sl_pct=sl_pct,
                spec=spec,
                active_book=active_book,
                side=side,
                trial=trial,
                cap_lots=cap_lots,
            )
            if computed is None:
                return 0, 0
            target_notional_inr, cap_lots = computed

        if target_notional_inr < lot_inr or cap_lots < 1:
            return 0, 0
        cap_lots = self._apply_spec_and_book_lot_caps(itype, cap_lots, spec, book, side)
        qty = min(cap_lots, int(target_notional_inr // lot_inr))
        if cap_lots < 1 or qty < 1:
            return 0, 0
        return qty, cap_lots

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
        position_book: PositionBook | None = None,
        capital_pool: float | None = None,
    ) -> int:
        """Shared-pool risk-parity integer lot sizing bounded by Delta API liquidity & contract limits."""
        qty, _ = self._compute_sizing_limits(
            contract_value,
            price,
            sl_pct=sl_pct,
            instrument_type=instrument_type,
            target_notional_inr=target_notional_inr,
            max_qty=max_qty,
            spec=spec,
            book=book,
            position_book=position_book,
            capital_pool=capital_pool,
        )
        return qty

    def _size_signal_for_capital(
        self,
        sig: Signal,
        spec: ContractSpec | None,
        book: BookSnapshot | None = None,
        *,
        is_shadow: bool = False,
        trial: bool = False,
    ) -> Signal:
        """Resize a strategy signal to exact integer Delta lots with clamp-before-and-after size_mult."""
        if spec is None or sig.ref_price <= 0.0:
            return sig
        sl_pct = sig.exit_plan.sl_pct if sig.exit_plan else None
        target_book = self.shadow_book if is_shadow else self.position_book
        target_cap = (
            max(1_000.0, self.settings.shadow_capital_pool + self._shadow_cumulative_pnl)
            if is_shadow
            else None
        )
        base_qty, cap_lots = self._compute_sizing_limits(
            spec.contract_value,
            sig.ref_price,
            sl_pct=sl_pct,
            instrument_type=sig.instrument_type,
            spec=spec,
            book=book,
            position_book=target_book,
            capital_pool=target_cap,
            side=sig.side,
            trial=trial and not is_shadow,
        )
        qty = base_qty
        if cap_lots <= 0 or base_qty <= 0:
            return msgspec.structs.replace(sig, qty=0)
        raw_mult = sig.meta.get("size_mult")
        if raw_mult:
            try:
                mult = max(0.1, min(2.0, float(raw_mult)))
                if mult != 1.0:
                    qty = max(1, min(cap_lots, round(base_qty * mult)))
            except (TypeError, ValueError):
                pass
        return msgspec.structs.replace(sig, qty=qty, meta={**sig.meta, "lot_cap": str(cap_lots)})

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
            if not isinstance(strat, OptionStrategy):
                continue
            if ce_key:
                strat.ce_key = ce_key
            if pe_key:
                strat.pe_key = pe_key
            strat.qty = opt_qty

    @staticmethod
    def _extract_positive_ticker_price(row: Any, keys: tuple[str, ...]) -> float | None:
        if not isinstance(row, dict):
            return None
        raw = next((row.get(k) for k in keys if row.get(k) is not None), None)
        if raw is None:
            return None
        try:
            val = float(raw)
            return val if val > 0.0 else None
        except (TypeError, ValueError):
            return None

    def _fetch_live_products_and_tickers(self, fetch_live_products: bool) -> dict[str, dict[str, Any]]:
        if not fetch_live_products:
            self.resolver.load_from_cache()
            return {}
        try:
            self.resolver.refresh_from_api()
        except Exception as exc:
            logger.warning("Delta /v2/products live fetch failed (%s); using cache/fallback", exc)
            self.resolver.load_from_cache()
        try:
            return self.resolver.fetch_live_tickers()
        except Exception as exc:
            logger.warning("Delta /v2/tickers live fetch failed (%s); using fallback spot prices", exc)
            return {}

    def _bootstrap_underlying(
        self, u: str, live_tickers: dict[str, dict[str, Any]], symbol_to_key: dict[str, str]
    ) -> None:
        perp = self.resolver.resolve_perpetual(u)
        symbol_to_key[perp.trading_symbol] = perp.instrument_key
        self.feature_bridge.register_symbol(perp.instrument_key, u)
        spot_px = self._extract_positive_ticker_price(
            live_tickers.get(perp.trading_symbol.upper()), ("spot_price", "mark_price", "close")
        )
        perp_qty = self._compute_paper_qty(
            perp.contract_value, spot_px, sl_pct=0.015, instrument_type="FUTURES", spec=perp
        )
        ce_key, pe_key, opt_qty = "", "", 1
        if u in OPTIONS_ENABLED_UNDERLYINGS:
            ce = self.resolver.resolve_atm_option(u, "CE", spot_price=spot_px)
            pe = self.resolver.resolve_atm_option(u, "PE", spot_price=spot_px)
            ce_key, pe_key = ce.instrument_key, pe.instrument_key
            symbol_to_key[ce.trading_symbol] = ce_key
            symbol_to_key[pe.trading_symbol] = pe_key
            self.feature_bridge.register_symbol(ce_key, u)
            self.feature_bridge.register_symbol(pe_key, u)
            opt_px = self._extract_positive_ticker_price(
                live_tickers.get(ce.trading_symbol.upper()), ("mark_price", "close")
            )
            opt_qty = self._compute_paper_qty(
                ce.contract_value, opt_px, sl_pct=0.25, instrument_type="OPTIONS", spec=ce
            )
        self.plugin_manager.bind_underlying(
            u, perp_key=perp.instrument_key, ce_key=ce_key, pe_key=pe_key, qty=opt_qty, perp_qty=perp_qty
        )
        self._sync_live_option_bindings(u, ce_key, pe_key, opt_qty)

    def _prune_stale_pending_option_signals(self, active_keys: set[str]) -> None:
        for pkey in list(self._pending_signals.keys()):
            if pkey in active_keys:
                continue
            remaining = [s for s in self._pending_signals[pkey] if s.instrument_type.upper() != "OPTIONS"]
            if remaining:
                self._pending_signals[pkey] = remaining
            else:
                self._pending_signals.pop(pkey, None)

    def bootstrap_universe(self, *, fetch_live_products: bool = True) -> dict[str, str]:
        """Resolve all 11 perpetuals + ATM options on BTC/ETH/XAUT and bind all 46 cartridges."""
        live_tickers = self._fetch_live_products_and_tickers(fetch_live_products)
        symbol_to_key: dict[str, str] = {}
        with self._trade_lock:
            for u in SUPPORTED_UNDERLYINGS:
                self._bootstrap_underlying(u, live_tickers, symbol_to_key)
            for pos in (*self.position_book.all_positions(), *self.shadow_book.all_positions()):
                sym = pos.instrument_key.split(":", 1)[-1].upper().strip()
                if sym and sym not in symbol_to_key:
                    symbol_to_key[sym] = pos.instrument_key
            for key in self.rejected.keys:
                symbol_to_key.setdefault(key.split(":", 1)[-1].upper(), key)
            self._symbol_to_key = dict(symbol_to_key)
            self._prune_stale_pending_option_signals(set(symbol_to_key.values()))
            self.feed.set_subscriptions(symbol_to_key)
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

    def _hydrate_funding_slots(self) -> None:
        """Load persisted funding settlement slots so restarts never double-charge."""
        try:
            self.store.execute(
                "CREATE TABLE IF NOT EXISTS funding_settlements "
                "(instrument_key TEXT PRIMARY KEY, slot TEXT NOT NULL, ts_ms INTEGER NOT NULL)"
            )
            rows = self.store.query("SELECT instrument_key, slot FROM funding_settlements")
            for row in rows:
                ikey = str(row.get("instrument_key") or "")
                slot = str(row.get("slot") or "")
                if ikey and slot:
                    self._last_funding_slot_by_key[ikey] = slot
                    if slot > self._last_funding_slot:
                        self._last_funding_slot = slot
        except Exception as exc:
            logger.warning("Failed to hydrate funding settlement slots: %s", exc)

    def _persist_funding_slot(self, ikey: str, slot: str) -> None:
        try:
            self.store.execute(
                "INSERT OR REPLACE INTO funding_settlements (instrument_key, slot, ts_ms) VALUES (?, ?, ?)",
                (ikey, slot, now_ms()),
            )
        except Exception as exc:
            logger.warning("Failed to persist funding slot %s for %s: %s", slot, ikey, exc)

    def _check_funding_settlement(self, *, now_dt: Any = None) -> None:
        dt = now_dt or now_utc()
        catchup_window_sec = 1800  # 30-minute catch-up window across feed stalls
        for ikey, tick in list(self._last_ticks.items()):
            if not tick.funding_rate:
                continue
            spec = self.resolver.get_spec(ikey)
            interval_hr = max(1, (spec.funding_interval_sec // 3600) if (spec and spec.funding_interval_sec > 0) else 8)
            if interval_hr != 8:
                slot_hour = (dt.hour // interval_hr) * interval_hr
            else:
                eligible = [h for h in FUNDING_HOURS_UTC if h <= dt.hour]
                if not eligible:
                    continue
                slot_hour = max(eligible)
            slot_dt = dt.replace(hour=slot_hour, minute=0, second=0, microsecond=0)
            elapsed_sec = (dt - slot_dt).total_seconds()
            if not (0.0 <= elapsed_sec <= catchup_window_sec):
                continue
            slot = f"{slot_dt.date().isoformat()}T{slot_hour:02d}"
            if self._last_funding_slot_by_key.get(ikey) != slot:
                self._last_funding_slot_by_key[ikey] = slot
                self._last_funding_slot = slot
                self._persist_funding_slot(ikey, slot)
                self.position_book.apply_funding_settlement(ikey, tick.funding_rate)
                self.shadow_book.apply_funding_settlement(ikey, tick.funding_rate)
                if ikey in self.rejected.keys:
                    try:
                        self.rejected.book.apply_funding_settlement(ikey, tick.funding_rate)
                    except Exception:
                        self._research_errors += 1
                        logger.exception("Rejected simulation funding failed for %s", ikey)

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
        shadow: bool = False,
    ) -> None:
        trial_reason = sig.meta.get("shadow_trial") if shadow else None
        key = ("TRIAL" if trial_reason else "SHADOW" if shadow else "PAPER", sig.strategy_id)
        passed, blocked = self._gate_counts.get(key, (0, 0))
        self._gate_counts[key] = (passed + int(allowed), blocked + int(not allowed))
        target = self._trial_results if trial_reason else self._last_gate_by_strategy
        target[sig.strategy_id] = {
            "trial": trial_reason,
            "topic": "gate_pass" if allowed else "gate_block",
            "reason": reason,
            "side": sig.side,
            "ts_ms": eval_ts,
        }
        store = self.shadow_store if shadow else self.store
        try:
            store.execute(
                "INSERT INTO events (topic, payload_json, ts_ms) VALUES (?, ?, ?)",
                (
                    "gate_pass" if allowed else "gate_block",
                    json.dumps(
                        {
                            "strategy_id": sig.strategy_id,
                            "book": "SHADOW" if shadow else "PAPER",
                            "shadow_trial": trial_reason,
                            "soft_gate": sig.meta.get("soft_gate", ""),
                            "lot_cap": sig.meta.get("lot_cap"),
                            "signal_id": sig.signal_id,
                            "qty": sig.qty,
                            "instrument_key": sig.instrument_key,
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
            if not shadow and not allowed and sig.ref_price > 0:
                store.execute(
                    "INSERT OR IGNORE INTO blocked_marks "
                    "(signal_id,blocked_ms,instrument_key,strategy_id,reason,side,ref_price) VALUES (?,?,?,?,?,?,?)",
                    (sig.signal_id, eval_ts, sig.instrument_key, sig.strategy_id, reason, sig.side, sig.ref_price),
                )
                self._pending_marks.setdefault(sig.instrument_key, []).append(eval_ts)
        except Exception:
            logger.exception("Could not persist gate decision for %s", sig.strategy_id)

        if not shadow and not allowed:
            try:
                spec = self.resolver.get_spec(sig.instrument_key)
                # Arbitration and ML rejections precede capital sizing. Use their submitted lots.
                started = self.rejected.enter(
                    sig, spec, reason, eval_ts, self._books.get(sig.instrument_key), self._research_spot(spec),
                    str(self._regime_1h.get(sig.underlying, {}).get("trend") or "UNKNOWN"),
                )
                if not started:
                    self.rejected.store.execute(
                        "INSERT INTO events (topic,payload_json,ts_ms) VALUES ('simulation_skipped',?,?)",
                        (json.dumps(dict(signal_id=sig.signal_id, strategy_id=sig.strategy_id, reason=reason,
                                         qty=sig.qty, has_spec=spec is not None, has_plan=sig.exit_plan is not None)),
                         eval_ts),
                    )
            except Exception:
                self._research_errors += 1
                logger.exception("Rejected simulation entry failed for %s", sig.signal_id)

    def _research_spot(self, spec: ContractSpec | None) -> float | None:
        if spec and spec.instrument_type == "OPTIONS":
            tick = self._last_ticks.get(self.resolver.resolve_perpetual(spec.underlying).instrument_key)
            if tick:
                return tick.spot_price or tick.mark_price or tick.ltp
        return None

    def _mark_blocked_signals(self, tick: Tick) -> None:
        """First traded price 15–16 minutes after a paper rejection. No synthetic fills."""
        key = tick.instrument_key
        pending = self._pending_marks.get(key)
        cutoff = tick.ts_ms - 900_000
        if not pending or tick.ltp <= 0 or min(pending) > cutoff:
            return
        try:
            self.store.execute(
                "UPDATE blocked_marks SET observed_ms=?, move_bps="
                "(?/ref_price - 1) * CASE WHEN side='BUY' THEN 10000 ELSE -10000 END "
                "WHERE instrument_key=? AND observed_ms IS NULL AND blocked_ms BETWEEN ? AND ?",
                (tick.ts_ms, tick.ltp, key, cutoff - 60_000, cutoff),
            )
            self.store.execute(
                "UPDATE exit_marks SET observed_ms=?, move_bps="
                "(?/exit_price - 1) * CASE WHEN side='BUY' THEN 10000 ELSE -10000 END "
                "WHERE instrument_key=? AND observed_ms IS NULL AND closed_ms BETWEEN ? AND ?",
                (tick.ts_ms, tick.ltp, key, cutoff - 60_000, cutoff),
            )
        except sqlite3.Error:
            logger.exception("Unable to mark rejected signals for %s", key)
            return
        pending[:] = [ts for ts in pending if ts > cutoff]

    def _check_flip_hard_guards(
        self, u: str, opp_positions: list[Position], eval_ts: int
    ) -> tuple[str | None, dict[str, Any], list[float], float]:
        last_flip_ts = self._last_flip_ts_by_underlying.get(u, 0)
        if last_flip_ts > 0 and (eval_ts - last_flip_ts) < 30 * 60_000:
            return "FLIP_COOLDOWN_30M", {"guard": "FLIP_COOLDOWN_30M"}, [], 0.0
        opp_r_values: list[float] = []
        min_held_min = 1e9
        for pos in opp_positions:
            held_min = max(0.0, (eval_ts - pos.opened_ts_ms) / 60_000.0)
            min_held_min = min(min_held_min, held_min)
            if held_min < 15.0:
                return "MIN_HOLD_15M", {"guard": "MIN_HOLD_15M", "held_min": round(held_min, 1)}, [], min_held_min
            r_now = (pos.unrealized_pnl / pos.initial_risk_inr) if pos.initial_risk_inr > 0.0 else 0.0
            opp_r_values.append(r_now)
            if pos.trail_active or r_now >= 0.75:
                return (
                    "PROTECT_WINNER",
                    {"guard": "PROTECT_WINNER", "trail_active": pos.trail_active, "opp_r": round(r_now, 2)},
                    opp_r_values,
                    min_held_min,
                )
        return None, {}, opp_r_values, min_held_min

    def _score_flip_leader_factor(self, u: str, u_reg: dict[str, Any], u_gap: float, sign: float) -> int:
        if u in {"ETH", "SOL", "XRP", "DOGE", "ZEC", "LTC", "AAVE"}:
            btc_gap = float((self._regime_1h.get("BTC") or {}).get("ema_gap_pct") or 0.0) * sign
            return 20 if btc_gap >= 0.0020 else (10 if btc_gap > 0.0003 else 0)
        u_atr = float(u_reg.get("atr_pct") or 0.0)
        if u_gap >= 0.0015 and u_atr >= 0.0010:
            return 20
        return 10 if (u_gap > 0.0003 and u_atr >= 0.0004) else 0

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

        guard, guard_meta, opp_r_values, min_held_min = self._check_flip_hard_guards(u, opp_positions, eval_ts)
        if guard is not None:
            return False, 0, guard, guard_meta

        u_reg = self._regime_1h.get(u) or {}
        u_gap = float(u_reg.get("ema_gap_pct") or 0.0) * sign
        s_regime = 30 if u_gap >= 0.0025 else (20 if u_gap >= 0.0010 else (10 if u_gap > 0.0002 else 0))
        s_leader = self._score_flip_leader_factor(u, u_reg, u_gap, sign)
        sid_l = sig.strategy_id.lower()
        s_arch = 20 if any(k in sid_l for k in ("trend_breakout", "vol_squeeze", "trend_pullback")) else 8
        avg_opp_r = sum(opp_r_values) / max(len(opp_r_values), 1)
        if avg_opp_r <= -0.50:
            s_health = 20
        elif avg_opp_r < 0.0:
            s_health = 12
        else:
            s_health = 5 if (avg_opp_r <= 0.30 and min_held_min >= 45.0) else 0

        fr = float((self._market_telemetry.get(u) or {}).get("funding_rate") or 0.0)
        funding_ok = (fr <= 0.0005) if new_dir == "BULL" else (fr >= -0.0005)
        if spread_bps is not None and spread_bps <= 15.0 and funding_ok:
            s_micro = 10
        else:
            s_micro = 5 if (spread_bps is not None and spread_bps <= 30.0) else 0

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

    @staticmethod
    def _signal_idempotency_key(sig: Signal) -> str:
        return PositionBook.entry_key(sig)

    def _db_has_open_duplicate(
        self,
        store: Any,
        sig: Signal,
        direction: str,
    ) -> bool | None:
        """Cross-process guard: any open row or executed candle idempotency key blocks a duplicate entry."""
        try:
            rows = store.query(
                "SELECT position_id FROM positions "
                "WHERE strategy_id = ? AND instrument_key = ? AND direction = ? LIMIT 1",
                (sig.strategy_id, sig.instrument_key, direction),
            )
            if rows:
                return True
            idem_key = self._signal_idempotency_key(sig)
            if idem_key:
                ord_rows = store.query(
                    "SELECT order_id FROM orders WHERE idempotency_key = ? LIMIT 1",
                    (idem_key,),
                )
                if ord_rows:
                    return True
            return False
        except Exception:
            logger.exception("Duplicate pre-check failed; blocking entry")
            return None

    def _duplicate_entry_block(
        self,
        store: Any,
        sig: Signal,
        direction: str,
    ) -> str | None:
        duplicate = self._db_has_open_duplicate(store, sig, direction)
        if duplicate is None:
            return "DUPLICATE_CHECK_UNAVAILABLE"
        if duplicate:
            return "DUPLICATE_POSITION_DB"
        ledger = "SHADOW" if store is self.shadow_store else "PAPER"
        key = (ledger, sig.strategy_id, sig.instrument_key, direction)
        last = self._last_entry_key_ts.get(key, 0)
        if last and (now_ms() - last) < 10_000:
            return "DUPLICATE_ENTRY_COOLDOWN"
        return None

    def _evaluate_btc_regime_gate(
        self, *, u: str, direction: str, btc_gate: str, exempt_btc: bool, trial: bool, lenient: bool
    ) -> tuple[str | None, float, list[str]]:
        btc_reg = self._regime_1h.get("BTC")
        if not btc_reg:
            return None, 1.0, []
        gap = float(btc_reg.get("ema_gap_pct") or 0.0)
        opposing = -gap if direction == "BULL" else gap
        opp_label = "BEAR" if direction == "BULL" else "BULL"
        if btc_gate == "BTC_TREND_ALIGN":
            if opposing <= 0.0010:
                return None, 1.0, []
            if not lenient and opposing > 0.0025:
                return f"BTC_TREND_ALIGN_{opp_label}_BLOCK", 1.0, []
            return None, 0.5, [f"SOFT:BTC_TREND_ALIGN_{opp_label}"]
        if btc_gate == "NONE" or exempt_btc or u not in {"ETH", "SOL", "XRP", "DOGE", "ZEC", "LTC", "AAVE"}:
            return None, 1.0, []
        if opposing <= 0.0020:
            return None, 1.0, []
        own_gap = float((self._regime_1h.get(u) or {}).get("ema_gap_pct") or 0.0)
        aligned = own_gap > 0.0015 if direction == "BULL" else own_gap < -0.0015
        probe = trial and 0.004 <= opposing < 0.008
        if not lenient and not probe and opposing >= 0.0040:
            return f"BTC_1H_{opp_label}_BLOCK", 1.0, []
        tags = [f"SOFT:BTC_1H_{opp_label}"]
        scale = 0.5
        if probe:
            scale *= 0.5
            tags.append("PAPER_BTC_DIVERGENCE")
            if not aligned:
                tags.append("BTC_OPPOSITION_TRIAL")
        return None, scale, tags

    def _evaluate_own_1h_regime_gate(
        self, *, u: str, itype: str, direction: str, btc_gate: str, strategy_id: str, lenient: bool
    ) -> tuple[str | None, float, list[str]]:
        u_reg = self._regime_1h.get(u)
        if not u_reg:
            return None, 1.0, []
        soft_scale = 1.0
        soft_tags: list[str] = []
        if itype == "FUTURES" and btc_gate != "NONE" and any(
            k in strategy_id for k in ("trend_breakout", "vol_squeeze")
        ):
            u_gap = float(u_reg.get("ema_gap_pct") or 0.0)
            opposing = -u_gap if direction == "BULL" else u_gap
            if opposing >= 0.0015:
                if not lenient:
                    return "OWN_1H_TREND_MISMATCH", 1.0, []
                soft_scale *= 0.5
                soft_tags.append("SOFT:OWN_1H_TREND_MISMATCH")
            elif opposing > 0.0002:
                soft_scale *= 0.5
                soft_tags.append("SOFT:OWN_1H_TREND_MISMATCH")
        if any(k in strategy_id for k in ("trend_breakout", "opt_momentum")):
            min_1h_atr = 0.0002 if u in {"XAUT", "SLVON"} else 0.0004
            if float(u_reg.get("atr_pct") or 0.0) < min_1h_atr:
                return "1H_LOW_ATR_CHOP", 1.0, []
        return None, soft_scale, soft_tags

    def _evaluate_regime_gate(
        self, sig: Signal, *, trial: bool = False, test_alignment: bool = False
    ) -> tuple[str | None, float, str]:
        """Evaluate 1h regime & ATR chop guards, returning (hard_block, soft_scale, soft_tag)."""
        u = sig.underlying.upper()
        itype = sig.instrument_type.upper()
        direction = (sig.direction or ("BULL" if sig.side.upper() == "BUY" else "BEAR")).upper()
        btc_gate = str(sig.meta.get("btc_gate") or "AUTO").upper()
        exempt_btc = any(
            k in sig.strategy_id for k in ("vwap_reversion", "basis_spot", "iron_condor", "inside_bar", "fakeout_trap")
        )
        lenient = bool(self.settings.paper_lenient_mode)

        block, btc_scale, soft_tags = self._evaluate_btc_regime_gate(
            u=u, direction=direction, btc_gate=btc_gate, exempt_btc=exempt_btc, trial=trial, lenient=lenient
        )
        if test_alignment and block and block.startswith("BTC_TREND_ALIGN_"):
            block = None
        if block is not None:
            return block, 1.0, ""
        own_block, own_scale, own_tags = self._evaluate_own_1h_regime_gate(
            u=u, itype=itype, direction=direction, btc_gate=btc_gate, strategy_id=sig.strategy_id, lenient=lenient
        )
        if own_block is not None:
            return own_block, 1.0, ""
        soft_scale = btc_scale * own_scale
        soft_tags.extend(own_tags)

        clk_mult, clk_tag = self._evaluate_session_clock_gate(sig)
        if clk_tag:
            soft_scale *= clk_mult
            soft_tags.append(clk_tag)
        if "PAPER_BTC_DIVERGENCE" in soft_tags:
            soft_scale = 0.25
        return None, max(0.25, min(1.5, soft_scale)), ",".join(soft_tags)

    @staticmethod
    def _evaluate_session_clock_gate(sig: Signal, *, ts_ms: int | None = None) -> tuple[float, str]:
        """Empirical UTC session-clock regime router (Saturday chop, 08/13/14-15/19/21 UTC effects)."""
        if str(sig.meta.get("session_clock_bypass") or "") == "1":
            return 1.0, ""
        from datetime import UTC, datetime

        ref_ts = ts_ms if ts_ms is not None else (sig.ts_ms if sig.ts_ms > 0 else now_ms())
        dt = datetime.fromtimestamp(ref_ts / 1000.0, tz=UTC)
        sid = sig.strategy_id.lower()
        direction = (sig.direction or ("BULL" if sig.side.upper() == "BUY" else "BEAR")).upper()
        is_breakout = any(k in sid for k in ("trend_breakout", "vol_squeeze", "opt_momentum"))
        is_momentum = is_breakout or "oi_leverage_momentum" in sid
        is_reversion = any(k in sid for k in ("vwap_reversion", "basis_snapback", "climax_spike_fade", "liq_flush"))

        mult = 1.0
        tags: list[str] = []
        # Saturday compressed chop (range=84.7bps, ac=-0.06): throttle directional breakouts
        if dt.weekday() == 5 and is_breakout:
            mult *= 0.5
            tags.append("CLK:SAT_CHOP_0.5X")
        # 08:00 UTC mean-reversion hour (ac=-0.10): throttle breakouts
        if dt.hour == 8 and is_breakout:
            mult *= 0.6
            tags.append("CLK:UTC08_REVERT_0.6X")
        # 13:00 UTC pre-NY flush (t=-3.11): throttle LONG breakouts
        elif dt.hour == 13 and is_breakout and direction == "BULL":
            mult *= 0.75
            tags.append("CLK:UTC13_FLUSH_0.75X")
        # 14-15 UTC NY Open & 19 UTC peak momentum (ac=+0.11): boost momentum/breakouts
        elif dt.hour in {14, 15, 19} and is_momentum and dt.weekday() != 5:
            mult *= 1.15
            tags.append("CLK:NY_MOMENTUM_1.15X")
        # 21:00 UTC rebound (t=+3.86): boost LONG dip/reversion strategies
        elif dt.hour == 21 and is_reversion and direction == "BULL":
            mult *= 1.15
            tags.append("CLK:UTC21_REBOUND_1.15X")
        return round(mult, 3), ",".join(tags)

    def _check_option_tick_quality(self, sig: Signal, spec: ContractSpec, u: str) -> str | None:
        opt_tick = self._last_ticks.get(sig.instrument_key)
        if opt_tick is None:
            return None
        if opt_tick.ltp < max(spec.tick_size * 5.0, 0.5):
            return "OPT_TOO_CHEAP_TICK_NOISE"
        if opt_tick.delta is None:
            return None
        abs_delta = abs(float(opt_tick.delta))
        if not self.settings.paper_lenient_mode and not (0.20 <= abs_delta <= 0.80):
            return f"OPT_DELTA_OUT_OF_BAND:{opt_tick.delta:.2f}"
        if sig.side.upper() == "BUY" and str(sig.meta.get("defined_spread") or "") != "1":
            min_buy_delta = 0.40 if u == "XAUT" else 0.35
            if abs_delta < min_buy_delta:
                return f"OPT_OTM_FRICTION_BAN:{u}:{abs_delta:.2f}<{min_buy_delta:.2f}"
        return None

    def _check_option_quality_and_fee(self, sig: Signal, spec: ContractSpec | None) -> str | None:
        """Check option tick noise, delta bounds, OTM friction guard, and calibrated round-trip fee drag."""
        if sig.instrument_type.upper() != "OPTIONS" or spec is None:
            return None
        u = sig.underlying.upper()
        tick_block = self._check_option_tick_quality(sig, spec, u)
        if tick_block is not None:
            return tick_block
        if sig.ref_price <= 0.0 or sig.qty <= 0:
            return None
        perp_spec = self.resolver.resolve_perpetual(u)
        perp_tick = self._last_ticks.get(perp_spec.instrument_key)
        spot_px = (perp_tick.spot_price or perp_tick.mark_price or perp_tick.ltp) if perp_tick else None
        one_way = calculate_delta_charges(
            spec=spec,
            fill_price=sig.ref_price,
            qty=sig.qty,
            usd_inr_rate=self.broker.usd_inr_rate,
            is_maker=str(sig.meta.get("order_type") or "").upper() == "MAKER",
            spot_price=spot_px,
        )
        prem_val_inr = sig.ref_price * sig.qty * spec.contract_value * self.broker.usd_inr_rate
        if prem_val_inr <= 0.0:
            return None
        fee_pct = (one_way.total_charges_inr * 2.0) / prem_val_inr
        tgt_pct = float(sig.exit_plan.target_pct) if (sig.exit_plan and sig.exit_plan.target_pct > 0) else 0.45
        if fee_pct > 0.035 or fee_pct > (tgt_pct * 0.10):
            return f"OPT_FEE_DRAG_TOO_HIGH:{fee_pct * 100.0:.1f}%"
        return None

    @staticmethod
    def _apply_soft_scale(sig: Signal, soft_scale: float, soft_tag: str) -> Signal:
        if not soft_tag and abs(soft_scale - 1.0) < 1e-6:
            return sig
        new_meta = dict(sig.meta)
        if soft_tag:
            new_meta["soft_gate"] = soft_tag
        new_qty = max(1, round(sig.qty * soft_scale)) if abs(soft_scale - 1.0) >= 1e-6 else sig.qty
        if "PAPER_BTC_DIVERGENCE" in soft_tag:
            new_qty = sig.qty // 4
        new_qty = min(new_qty, int(sig.meta.get("lot_cap", new_qty)))
        return msgspec.structs.replace(sig, qty=new_qty, meta=new_meta)

    def _check_contract_and_concurrency_filters(
        self, sig: Signal, spec: ContractSpec | None, u: str, itype: str, direction: str
    ) -> str | None:
        if spec is not None:
            if spec.trading_status and spec.trading_status.lower() != "operational":
                return f"CONTRACT_NOT_OPERATIONAL:{spec.trading_status}"
            if spec.only_reduce_only:
                return "CONTRACT_REDUCE_ONLY"
        block = self._duplicate_entry_block(self.store, sig, direction)
        if block is not None:
            return block
        same_dir_open = [
            p
            for p in self.position_book.all_positions()
            if p.instrument_type.upper() == itype
            and p.underlying.upper() == u
            and (p.direction or ("BULL" if p.side.upper() == "BUY" else "BEAR")).upper() == direction
        ]
        if itype == "OPTIONS" and same_dir_open:
            return "OPT_UNDERLYING_ALREADY_OPEN"
        if itype == "FUTURES" and len(same_dir_open) >= 2:
            return "FUT_MAX_SAME_DIR_OPEN"
        return None

    def _check_strategy_filters(
        self, sig: Signal, spec: ContractSpec | None, *, trial: bool = False
    ) -> tuple[str | None, float, str]:
        """Enforce SHADOW state, API contract status, concurrency/fee guards, and 1h regime."""
        rec = self.plugin_manager.records().get(sig.strategy_id)
        if rec is not None and rec.manifest.lifecycle_state == "SHADOW":
            return "SHADOW_BENCHED", 1.0, ""
        if self.position_book.has_open_for_strategy(sig.strategy_id):
            return "STRATEGY_POSITION_OPEN", 1.0, ""
        if self._last_entry_candle_ts.get(("PAPER", sig.strategy_id)) == sig.ts_ms:
            return "DUPLICATE_CANDLE_GUARD", 1.0, ""

        u = sig.underlying.upper()
        itype = sig.instrument_type.upper()
        direction = (sig.direction or ("BULL" if sig.side.upper() == "BUY" else "BEAR")).upper()
        conc_block = self._check_contract_and_concurrency_filters(sig, spec, u, itype, direction)
        if conc_block is not None:
            return conc_block, 1.0, ""

        reg_1h = self._regime_1h.get(u)
        if reg_1h is None:
            return "1H_REGIME_UNWARMED", 1.0, ""
        reg_ts_ms = int(reg_1h.get("ts_ms") or 0)
        ref_ts_ms = sig.ts_ms if sig.ts_ms > 0 else now_ms()
        if reg_ts_ms > 0 and (ref_ts_ms - reg_ts_ms) > 3 * 3600 * 1000:
            return "1H_REGIME_STALE", 1.0, ""

        regime_block, soft_scale, soft_tag = self._evaluate_regime_gate(sig, trial=trial)
        if regime_block is not None:
            return regime_block, 1.0, ""
        opt_block = self._check_option_quality_and_fee(sig, spec)
        if opt_block is not None:
            return opt_block, 1.0, ""
        return None, soft_scale, soft_tag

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
        captured = now_ms()
        ctx: dict[str, Any] = {
            "captured_ts_ms": captured,
            "tick_age_ms": captured - tick.ts_ms if tick else None,
            "book_age_ms": captured - book.ts_ms if book else None,
            "best_bid": book.bid_prices[0] if book and book.bid_prices else None,
            "best_ask": book.ask_prices[0] if book and book.ask_prices else None,
            "depth_imbalance": (top5_bid - top5_ask) / (top5_bid + top5_ask)
            if top5_bid is not None and top5_ask is not None and top5_bid + top5_ask else None,
            "usd_inr_rate": self.risk_gate.usd_inr_rate,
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

    def _resolve_option_spot_price(self, underlying: str, instrument_type: str) -> float | None:
        if instrument_type.upper() != "OPTIONS":
            return None
        perp_spec = self.resolver.resolve_perpetual(underlying)
        perp_tick = self._last_ticks.get(perp_spec.instrument_key)
        return (perp_tick.spot_price or perp_tick.mark_price or perp_tick.ltp) if perp_tick else None

    def _check_shadow_preconditions(
        self, sig: Signal, spec: ContractSpec | None, spread_bps: float | None
    ) -> str | None:
        if self.shadow_book.has_open_for_strategy(sig.strategy_id):
            return "SHADOW_ALREADY_OPEN"
        if self._last_entry_candle_ts.get(("SHADOW", sig.strategy_id)) == sig.ts_ms:
            return "DUPLICATE_CANDLE_GUARD"
        if spec is not None:
            if spec.trading_status and spec.trading_status.lower() != "operational":
                return f"CONTRACT_NOT_OPERATIONAL:{spec.trading_status}"
            if spec.only_reduce_only:
                return "CONTRACT_REDUCE_ONLY"
        if spread_bps is not None and sig.exit_plan and sig.exit_plan.max_spread_bps:
            if spread_bps > sig.exit_plan.max_spread_bps:
                return "SHADOW_SPREAD_TOO_WIDE"
        direction = (sig.direction or ("BULL" if sig.side.upper() == "BUY" else "BEAR")).upper()
        return self._duplicate_entry_block(self.shadow_store, sig, direction)

    def _route_shadow_trial(self, sig: Signal, reason: str, ts: int) -> None:
        """Keep the paper rejection intact. Only the selected veto is under test."""
        if sig.instrument_type != "FUTURES" or not self.settings.paper_allocation_trial:
            return
        trial = msgspec.structs.replace(sig, meta={**sig.meta, "shadow_trial": reason})
        try:
            book = self._books.get(sig.instrument_key)
            spread = self._live_spread_bps(book, None, eval_ts=ts)
            trial, result = self._try_shadow_trial(trial, reason, ts, book, spread)
            self._record_gate_event(
                trial, allowed=result == "SHADOW_OK", reason=result, spread_bps=spread, eval_ts=ts, shadow=True
            )
        except Exception:
            logger.exception("Shadow trial failed for %s", sig.strategy_id)

    def _try_shadow_trial(
        self, sig: Signal, reason: str, ts: int, book: BookSnapshot | None, spread: float | None
    ) -> tuple[Signal, str]:
        spec = self.resolver.get_spec(sig.instrument_key)
        if not spec or spec.contract_value <= 0 or not sig.exit_plan:
            return sig, "INVALID_TRIAL_CONTRACT_OR_PLAN"
        if self.risk_gate.halted or sig.underlying.upper() in self.risk_gate.paused_underlyings:
            return sig, "DESK_OR_UNDERLYING_PAUSED"
        if self._check_cancel_only_block(sig, spec, ts):
            return sig, "EXCHANGE_CANCEL_ONLY"
        if (not book or not 0 < book.ts_ms <= ts or ts - book.ts_ms > self.risk_gate.max_feed_age_ms
                or spread is None or not book.bid_qtys or not book.ask_qtys):
            return sig, "MISSING_FRESH_TRIAL_BOOK"
        regime = self._regime_1h.get(sig.underlying.upper())
        if not regime or not 0 <= ts - int(regime.get("ts_ms") or 0) <= 10_800_000:
            return sig, "MISSING_FRESH_TRIAL_REGIME"
        if min(book.bid_qtys[0], book.ask_qtys[0]) <= 0:
            return sig, "EMPTY_TRIAL_BOOK"
        if not reason.startswith("REGIME_VETO_FREIGHT_TRAIN:"):
            veto = self._check_staged_entry_veto(sig, ts)
            if veto:
                return sig, veto
        sig = self._size_signal_for_capital(sig, spec, book=book, is_shadow=True)
        if sig.qty < 1:
            return sig, "SHADOW_NO_AFFORDABLE_RISK_LOT"
        # Session adjustments must not increase the order after this risk check.
        sig = msgspec.structs.replace(sig, meta={**sig.meta, "lot_cap": str(sig.qty)})
        # A fresh gate keeps drawdown and halt mutations out of the paper ledger.
        gate = RiskGate(
            initial_capital=self.settings.shadow_capital_pool,
            max_capital_util_pct=self.settings.max_capital_util_pct,
            daily_loss_limit_pct=self.settings.daily_loss_limit_pct,
            usd_inr_rate=self.risk_gate.usd_inr_rate,
            default_leverage_margin_pct=self.settings.futures_min_margin_pct,
            max_open_risk_pct_of_daily_sl=self.settings.open_risk_pct_of_daily_sl,
        )
        daily = self.shadow_store.query(
            "SELECT SUM(net_pnl) AS pnl FROM trades WHERE closed_ts_ms >= ?", (ts - ts % 86_400_000,)
        )[0]["pnl"]
        gate.hydrate_pnl(daily_realized_inr=float(daily or 0), cumulative_realized_inr=self._shadow_cumulative_pnl)
        decision = gate.evaluate(
            sig, open_positions=self.shadow_book.all_positions(), contract_value=spec.contract_value,
            initial_margin_pct=spec.initial_margin_pct, maintenance_margin_pct=spec.maintenance_margin_pct,
            last_feed_ts_ms=book.ts_ms, now_ts_ms=ts, spread_bps=spread, require_spread=True,
            top_book_qty=min(book.bid_qtys[0], book.ask_qtys[0]), require_depth=True,
        )
        if not decision.allowed:
            return sig, decision.reason
        _, result = self._process_shadow_signal(
            sig, spec, book, spread, ts, shadow_reason=reason, test_alignment=reason.startswith("BTC_TREND_ALIGN_")
        )
        return sig, result

    def _process_shadow_signal(
        self,
        sig: Signal,
        spec: ContractSpec | None,
        book: BookSnapshot | None,
        spread_bps: float | None,
        eval_ts: int,
        *,
        shadow_reason: str = "",
        test_alignment: bool = False,
    ) -> tuple[Position | None, str]:
        """Execute a SHADOW A/B variant or budget-overflow signal in isolated shadow_desk.db."""
        pre_block = self._check_shadow_preconditions(sig, spec, spread_bps)
        if pre_block is not None:
            return None, pre_block
        regime_block, soft_scale, soft_tag = self._evaluate_regime_gate(sig, test_alignment=test_alignment)
        if regime_block is not None:
            return None, regime_block
        opt_block = self._check_option_quality_and_fee(sig, spec)
        if opt_block is not None:
            return None, opt_block
        sig = self._apply_soft_scale(sig, soft_scale, soft_tag)

        spot_px = self._resolve_option_spot_price(sig.underlying, sig.instrument_type)
        order = self.broker.execute_signal(sig, spec=spec, book=book, spot_price=spot_px, ts_ms=eval_ts)
        entry_ctx = self._collect_trade_context(
            underlying=sig.underlying,
            instrument_key=sig.instrument_key,
            instrument_type=sig.instrument_type,
            spread_bps=spread_bps,
            signal_reason=str(sig.meta.get("reason") or ""),
        )
        entry_ctx.update(
            ledger="SHADOW", archetype=strategy_archetype(sig.strategy_id), signal_id=sig.signal_id,
            signal_ts_ms=sig.ts_ms, signal_age_ms=eval_ts - sig.ts_ms, ref_price=sig.ref_price,
            fill_price=order.price, fill_qty=order.qty, fill_charges=order.charges,
            fill_slippage_bps=order.slippage_bps,
        )
        if soft_tag:
            entry_ctx["soft_gate"] = soft_tag
        if shadow_reason:
            entry_ctx["shadow_reason"] = shadow_reason
        try:
            pos = self.shadow_book.open_position(
                sig,
                order,
                spec=spec,
                entry_context=entry_ctx,
                idempotency_key=self._signal_idempotency_key(sig),
            )
        except sqlite3.IntegrityError:
            return None, "DUPLICATE_IDEMPOTENCY_GUARD"
        self._last_entry_candle_ts[("SHADOW", sig.strategy_id)] = sig.ts_ms
        sig_dir = (sig.direction or ("BULL" if sig.side.upper() == "BUY" else "BEAR")).upper()
        self._last_entry_key_ts[("SHADOW", sig.strategy_id, sig.instrument_key, sig_dir)] = eval_ts
        return pos, "SHADOW_OK"

    @staticmethod
    def _maker_exit(pos: Position, exit_reason: str) -> bool:
        is_maker_strat = "MAKER" in (pos.entry_context_json or "").upper() or (
            "iron_condor" in pos.strategy_id.lower()
        )
        return (exit_reason in {"TARGET", "PARTIAL_TP"}) or (
            is_maker_strat and exit_reason not in {"STOP_LOSS", "TRAIL_SL", "LIQUIDATION"}
        )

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
                is_maker=self._maker_exit(pos, exit_reason),
            )
            exit_ctx = self._collect_trade_context(
                underlying=pos.underlying,
                instrument_key=pos.instrument_key,
                instrument_type=pos.instrument_type,
            )
            trade = self.shadow_book.close_position(
                position_id,
                exit_ord,
                exit_reason,
                exit_context=exit_ctx,
            )
            if trade is not None:
                self._staged_runner_state.pop(f"shadow:{position_id}", None)
                self._shadow_cumulative_pnl += float(trade.net_pnl)
            return trade

    def _check_cancel_only_block(self, sig: Signal, spec: ContractSpec, eval_ts: int) -> str | None:
        if not (self._cancel_only and self._status_checked_ms > 0):
            return None
        if (eval_ts - self._status_checked_ms) > 300_000:
            self._cancel_only = []
            return None
        restricted_set = {s.upper() for s in self._cancel_only}
        if spec.trading_symbol.upper() in restricted_set or f"{sig.underlying.upper()}USD" in restricted_set:
            return "EXCHANGE_CANCEL_ONLY"
        return None

    def _apply_signal_sizing_and_multipliers(
        self,
        sig: Signal,
        spec: ContractSpec,
        book: BookSnapshot | None,
        *,
        auto_size: bool,
        is_shadow: bool,
        trial: bool,
        meta_score: MetaScore | None,
    ) -> tuple[Signal, str | None]:
        if auto_size:
            sig = self._size_signal_for_capital(sig, spec, book=book, is_shadow=is_shadow, trial=trial)
            if sig.qty < 1:
                return sig, "PAPER_NO_AFFORDABLE_RISK_LOT"
        if meta_score is not None and abs(meta_score.size_multiplier - 1.0) >= 1e-3:
            scaled_qty = max(1, round(sig.qty * max(0.25, min(2.0, float(meta_score.size_multiplier)))))
            scaled_qty = min(scaled_qty, int(sig.meta.get("lot_cap", scaled_qty)))
            if scaled_qty != sig.qty:
                sig = msgspec.structs.replace(sig, qty=scaled_qty)
        return sig, None

    def _apply_brain_and_regime_discounts(self, sig: Signal, *, trial: bool, eval_ts: int) -> tuple[Signal, Any, float]:
        brain_plan = self.paper_brain.plan(sig.strategy_id)
        if sig.instrument_type.upper() == "FUTURES" and brain_plan.factor < 1.0:
            reduced_qty = max(1, round(sig.qty * brain_plan.factor))
            if reduced_qty != sig.qty:
                sig = msgspec.structs.replace(sig, qty=reduced_qty)
        regime_factor = 1.0
        if trial and eval_ts - self._research.get("as_of_ms", 0) < 180_000:
            trend = self._regime_1h.get(sig.underlying, {}).get("trend")
            regime_factor = next(
                (r["factor"] for r in self._research.get("regimes", [])
                 if r["strategy"] == sig.strategy_id and r["trend"] == trend),
                1.0,
            )
            if regime_factor < brain_plan.factor:
                sig = msgspec.structs.replace(sig, qty=max(1, round(sig.qty * regime_factor / brain_plan.factor)))
        return sig, brain_plan, regime_factor

    def _check_staged_entry_veto(self, sig: Signal, eval_ts: int) -> str | None:
        if not self.settings.use_staged_trade_manager:
            return None
        u_bars = self.feature_bridge.closed_bars(sig.underlying, 900, as_of_ts_ms=eval_ts, limit=60)
        htf_bars = list(self._candles_1h.get(sig.underlying.upper(), ()))
        if len(u_bars) < 20:
            u_bars = htf_bars
        reg_snap = analyze_market_regime(u_bars, htf_bars=htf_bars if htf_bars else None)
        if reg_snap is None:
            return None
        btc_bias = str((self._regime_1h.get("BTC") or {}).get("trend") or "NEUTRAL")
        if btc_bias not in {"BULL", "BEAR"}:
            btc_bias = "NEUTRAL"
        fr_val = float((self._market_telemetry.get(sig.underlying.upper()) or {}).get("funding_rate") or 0.0)
        setup = score_and_filter_entry_signal(
            strategy_archetype(sig.strategy_id), sig.side, sig.underlying, reg_snap,
            btc_bias=btc_bias, funding_rate=fr_val,
        )
        return setup.veto_reason if (not setup.approved and setup.veto_reason) else None

    def _apply_smart_entry_filters(
        self, sig: Signal, spec: ContractSpec, *, trial: bool, spread_bps: float | None, eval_ts: int
    ) -> tuple[Signal, str, str | None]:
        block_reason, soft_scale, soft_tag = self._check_strategy_filters(sig, spec, trial=trial)
        if block_reason is not None:
            self._record_gate_event(sig, allowed=False, reason=block_reason, spread_bps=spread_bps, eval_ts=eval_ts)
            return sig, "", block_reason
        veto_reason = self._check_staged_entry_veto(sig, eval_ts)
        if veto_reason is not None:
            self._record_gate_event(sig, allowed=False, reason=veto_reason, spread_bps=spread_bps, eval_ts=eval_ts)
            return sig, "", veto_reason
        if "PAPER_BTC_DIVERGENCE" in soft_tag and sig.qty < 4:
            reason = "PAPER_PROBE_BELOW_ONE_LOT"
            self._record_gate_event(sig, allowed=False, reason=reason, spread_bps=spread_bps, eval_ts=eval_ts)
            return sig, "", reason
        return self._apply_soft_scale(sig, soft_scale, soft_tag), soft_tag, None

    def _evaluate_opposite_futures_flip(
        self, sig: Signal, *, spread_bps: float | None, eval_ts: int
    ) -> tuple[list[Position], dict[str, Any], str | None]:
        u = sig.underlying.upper()
        new_dir = (sig.direction or ("BULL" if sig.side.upper() == "BUY" else "BEAR")).upper()
        opp_open = [
            p
            for p in self.position_book.all_positions()
            if p.instrument_type.upper() == "FUTURES"
            and p.underlying.upper() == u
            and (p.direction or ("BULL" if p.side.upper() == "BUY" else "BEAR")).upper() != new_dir
        ]
        if not opp_open:
            return [], {}, None
        if "BTC_OPPOSITION_TRIAL" in sig.meta.get("soft_gate", ""):
            reason = "PAPER_PROBE_NO_FLIP"
            self._record_gate_event(sig, allowed=False, reason=reason, spread_bps=spread_bps, eval_ts=eval_ts)
            return [], {}, reason
        can_flip, flip_score, flip_reason, flip_meta = self._score_opposite_futures_flip(
            sig, opp_open, spread_bps=spread_bps, eval_ts=eval_ts
        )
        if can_flip:
            return opp_open, flip_meta, None
        block_tag = (
            f"FUT_OPPOSITE_DIR_BLOCKED:{flip_reason}({flip_score}/100)"
            if flip_reason == "SCORE_BELOW_75"
            else f"FUT_OPPOSITE_FLIP_GUARD:{flip_reason}"
        )
        self._record_gate_event(sig, allowed=False, reason=block_tag, spread_bps=spread_bps, eval_ts=eval_ts)
        return [], {}, block_tag

    def _route_budget_overflow_to_shadow(
        self,
        sig: Signal,
        spec: ContractSpec,
        book: BookSnapshot | None,
        spread_bps: float | None,
        eval_ts: int,
        decision_reason: str,
        meta_score: MetaScore | None,
    ) -> None:
        overflow_reasons = {
            "MAX_CAPITAL_UTILIZATION",
            "MAX_OPEN_RISK_CAP",
            "MAX_OPEN_POSITIONS",
            "DAILY_LOSS_LIMIT_BREACHED",
        }
        if decision_reason not in overflow_reasons and not decision_reason.startswith("DESK_HALTED:DAILY_LOSS_LIMIT"):
            return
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
                            "risk_reason": decision_reason,
                            "rolling_capital": round(self.risk_gate.rolling_capital, 2),
                            "usable_capital": round(self.risk_gate.usable_capital, 2),
                            "ml_priority": meta_score.priority_score if meta_score else None,
                        }
                    ),
                    eval_ts,
                ),
            )
        except Exception as exc:
            logger.debug("Failed recording SHADOW_INSUFFICIENT_FUNDS event: %s", exc)
        self._process_shadow_signal(
            sig, spec, book, spread_bps, eval_ts, shadow_reason="SHADOW_INSUFFICIENT_FUNDS"
        )

    def _execute_opposite_flip_cuts(
        self,
        sig: Signal,
        opp_to_cut: list[Position],
        flip_meta: dict[str, Any],
        spread_bps: float | None,
        eval_ts: int,
    ) -> str | None:
        for opp_pos in opp_to_cut:
            if self._close_position(opp_pos.position_id, "OPPOSITE_SIGNAL_FLIP") is None:
                reason = "FUT_FLIP_CLOSE_FAILED"
                self._record_gate_event(sig, allowed=False, reason=reason, spread_bps=spread_bps, eval_ts=eval_ts)
                return reason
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
        except Exception as exc:
            logger.debug("Failed recording opposite_flip event: %s", exc)
        if self.risk_gate.halted or self.risk_gate.check_daily_drawdown(self.position_book.all_positions()):
            halt_tag = f"DESK_HALTED:{self.risk_gate.halt_reason or 'DAILY_LOSS_LIMIT'}"
            self._record_gate_event(sig, allowed=False, reason=halt_tag, spread_bps=spread_bps, eval_ts=eval_ts)
            return halt_tag
        return None

    def _record_post_open_hooks(
        self,
        pos: Position,
        sig: Signal,
        order: Any,
        spec: ContractSpec,
        *,
        spread_bps: float | None,
        eval_ts: int,
        brain_plan: Any,
        meta_score: MetaScore | None,
        meta_features: dict[str, float] | None,
        allow_mirror: bool,
    ) -> None:
        if pos.instrument_type.upper() == "FUTURES":
            flow_snap = self._get_market_flow(pos.underlying).snapshot(eval_ts)
            u_reg = self._regime_1h.get(pos.underlying.upper()) or {}
            est_atr = float(u_reg.get("atr_pct") or 0.0) * pos.entry_price
            brain_fc = self.paper_brain.forecast(
                side=pos.side,
                entry_price=pos.entry_price,
                stop_price=float(pos.stop_price or pos.entry_price),
                target_price=float(pos.target_price or pos.entry_price),
                spread_bps=float(spread_bps or 0.0),
                atr=est_atr,
                flow=flow_snap,
            )
            self.paper_brain.record_entry(pos, plan=brain_plan, forecast=brain_fc, base_risk_inr=pos.initial_risk_inr)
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

    def _open_verified_paper_position(
        self,
        sig: Signal,
        spec: ContractSpec,
        book: BookSnapshot | None,
        *,
        spread_bps: float | None,
        eval_ts: int,
        regime_factor: float,
        trial: bool,
        soft_tag: str,
        brain_plan: Any,
        meta_score: MetaScore | None,
        meta_features: dict[str, float] | None,
        allow_mirror: bool,
    ) -> tuple[Position | None, str]:
        spot_px = self._resolve_option_spot_price(sig.underlying, sig.instrument_type)
        order = self.broker.execute_signal(sig, spec=spec, book=book, spot_price=spot_px, ts_ms=eval_ts)
        entry_ctx = self._collect_trade_context(
            underlying=sig.underlying,
            instrument_key=sig.instrument_key,
            instrument_type=sig.instrument_type,
            spread_bps=spread_bps,
            signal_reason=str(sig.meta.get("reason") or ""),
        )
        entry_ctx.update(
            regime_factor=regime_factor, paper_allocation_trial=trial, sizing_cap_lots=sig.meta.get("lot_cap"),
            ledger="PAPER", archetype=strategy_archetype(sig.strategy_id), signal_id=sig.signal_id,
            signal_ts_ms=sig.ts_ms, signal_age_ms=eval_ts - sig.ts_ms, ref_price=sig.ref_price,
            fill_price=order.price, fill_qty=order.qty, fill_charges=order.charges,
            fill_slippage_bps=order.slippage_bps,
        )
        if meta_score is not None:
            entry_ctx.update(
                ml_priority_score=meta_score.priority_score,
                ml_conformal_lb=meta_score.conformal_lower_bound,
                ml_chronos_rr=meta_score.chronos_rr,
                ml_size_mult=meta_score.size_multiplier,
            )
        if soft_tag:
            entry_ctx["soft_gate"] = soft_tag
        try:
            pos = self.position_book.open_position(
                sig, order, spec=spec, entry_context=entry_ctx, idempotency_key=self._signal_idempotency_key(sig)
            )
        except sqlite3.IntegrityError:
            return None, "DUPLICATE_IDEMPOTENCY_GUARD"
        self._last_entry_candle_ts[("PAPER", sig.strategy_id)] = sig.ts_ms
        sig_dir = (sig.direction or ("BULL" if sig.side.upper() == "BUY" else "BEAR")).upper()
        self._last_entry_key_ts[("PAPER", sig.strategy_id, sig.instrument_key, sig_dir)] = eval_ts
        self._record_post_open_hooks(
            pos, sig, order, spec, spread_bps=spread_bps, eval_ts=eval_ts, brain_plan=brain_plan,
            meta_score=meta_score, meta_features=meta_features, allow_mirror=allow_mirror,
        )
        return pos, "OK"

    def _process_signal(
        self,
        sig: Signal,
        *,
        allow_mirror: bool = False,
        auto_size: bool = True,
        apply_smart_filters: bool = True,
        meta_score: MetaScore | None = None,
        meta_features: dict[str, float] | None = None,
    ) -> tuple[Position | None, str]:
        with self._trade_lock:
            rec = self.plugin_manager.records().get(sig.strategy_id)
            is_shadow = bool(apply_smart_filters and rec is not None and rec.manifest.lifecycle_state == "SHADOW")
            spec = self.resolver.get_spec(sig.instrument_key)
            eval_ts = now_ms()
            if spec is None or float(spec.contract_value) <= 0.0:
                self._record_gate_event(
                    sig, allowed=False, reason="MISSING_CONTRACT_SPEC", spread_bps=None,
                    eval_ts=eval_ts, shadow=is_shadow,
                )
                return None, "MISSING_CONTRACT_SPEC"
            cancel_block = self._check_cancel_only_block(sig, spec, eval_ts)
            if cancel_block is not None:
                self._record_gate_event(
                    sig, allowed=False, reason=cancel_block, spread_bps=None, eval_ts=eval_ts, shadow=is_shadow
                )
                return None, cancel_block

            book = self._books.get(sig.instrument_key)
            fresh_book = book if (book is not None and (book.ts_ms <= 0 or (eval_ts - book.ts_ms) <= 15_000)) else None
            trial = bool(
                self.settings.paper_allocation_trial and not allow_mirror and not is_shadow
                and auto_size and apply_smart_filters and sig.instrument_type.upper() == "FUTURES"
            )
            sig, size_err = self._apply_signal_sizing_and_multipliers(
                sig, spec, fresh_book, auto_size=auto_size, is_shadow=is_shadow, trial=trial, meta_score=meta_score
            )
            if size_err is not None:
                self._record_gate_event(
                    sig, allowed=False, reason=size_err, spread_bps=None, eval_ts=eval_ts, shadow=is_shadow
                )
                return None, size_err
            spread_bps = self._live_spread_bps(book, self._last_ticks.get(sig.instrument_key), eval_ts=eval_ts)
            if is_shadow:
                pos, reason = self._process_shadow_signal(sig, spec, fresh_book, spread_bps, eval_ts)
                self._record_gate_event(
                    sig, allowed=pos is not None, reason=reason, spread_bps=spread_bps, eval_ts=eval_ts, shadow=True
                )
                return pos, reason

            sig, brain_plan, regime_factor = self._apply_brain_and_regime_discounts(sig, trial=trial, eval_ts=eval_ts)
            soft_tag = ""
            if apply_smart_filters:
                sig, soft_tag, filter_err = self._apply_smart_entry_filters(
                    sig, spec, trial=trial, spread_bps=spread_bps, eval_ts=eval_ts
                )
                if filter_err is not None:
                    if trial and filter_err.startswith(("BTC_TREND_ALIGN_", "REGIME_VETO_FREIGHT_TRAIN:")):
                        self._route_shadow_trial(sig, filter_err, eval_ts)
                    return None, filter_err

            opp_to_cut, flip_meta = [], {}
            if apply_smart_filters and sig.instrument_type.upper() == "FUTURES":
                opp_to_cut, flip_meta, flip_err = self._evaluate_opposite_futures_flip(
                    sig, spread_bps=spread_bps, eval_ts=eval_ts
                )
                if flip_err is not None:
                    return None, flip_err
            gate_err = self._run_risk_gate_and_flips(
                sig, spec, book=book, fresh_book=fresh_book, opp_to_cut=opp_to_cut, flip_meta=flip_meta,
                apply_smart_filters=apply_smart_filters, spread_bps=spread_bps, soft_tag=soft_tag,
                eval_ts=eval_ts, meta_score=meta_score,
            )
            if gate_err is not None:
                return None, gate_err
            return self._open_verified_paper_position(
                sig, spec, book, spread_bps=spread_bps, eval_ts=eval_ts, regime_factor=regime_factor,
                trial=trial, soft_tag=soft_tag, brain_plan=brain_plan, meta_score=meta_score,
                meta_features=meta_features, allow_mirror=allow_mirror,
            )

    def _run_risk_gate_and_flips(
        self,
        sig: Signal,
        spec: ContractSpec,
        *,
        book: BookSnapshot | None,
        fresh_book: BookSnapshot | None,
        opp_to_cut: list[Position],
        flip_meta: dict[str, Any],
        apply_smart_filters: bool,
        spread_bps: float | None,
        soft_tag: str,
        eval_ts: int,
        meta_score: MetaScore | None,
    ) -> str | None:
        opp_ids = {p.position_id for p in opp_to_cut}
        remaining_positions = [p for p in self.position_book.all_positions() if p.position_id not in opp_ids]
        live_mode = self._compute_feed_mode(eval_ts)
        require_live_spread = bool(apply_smart_filters and live_mode in {"ws", "rest_fallback"})
        top_book_qty = (
            int(min(fresh_book.bid_qtys[0], fresh_book.ask_qtys[0]))
            if (fresh_book is not None and fresh_book.bid_qtys and fresh_book.ask_qtys)
            else None
        )
        decision = self.risk_gate.evaluate(
            sig,
            open_positions=remaining_positions,
            contract_value=float(spec.contract_value),
            initial_margin_pct=spec.initial_margin_pct,
            maintenance_margin_pct=spec.maintenance_margin_pct,
            last_feed_ts_ms=max(self.feed.last_data_ts_ms, self._last_data_ts_ms) or None,
            now_ts_ms=eval_ts,
            spread_bps=spread_bps,
            require_spread=require_live_spread,
            top_book_qty=top_book_qty,
            require_depth=require_live_spread,
        )
        self._record_gate_event(
            sig,
            allowed=decision.allowed,
            reason=(soft_tag or "OK") if decision.allowed else decision.reason,
            spread_bps=spread_bps,
            eval_ts=eval_ts,
        )
        if not decision.allowed:
            self._route_budget_overflow_to_shadow(sig, spec, book, spread_bps, eval_ts, decision.reason, meta_score)
            return decision.reason
        if opp_to_cut:
            return self._execute_opposite_flip_cuts(sig, opp_to_cut, flip_meta, spread_bps, eval_ts)
        return None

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
                is_maker=self._maker_exit(pos, exit_reason),
            )
            exit_ctx = self._collect_trade_context(
                underlying=pos.underlying,
                instrument_key=pos.instrument_key,
                instrument_type=pos.instrument_type,
            )
            entry_cost = self.position_book.remaining_entry_charges(position_id)
            trade = self.position_book.close_position(
                position_id,
                exit_ord,
                exit_reason,
                exit_context=exit_ctx,
            )
            if trade is not None:
                try:
                    self.store.execute(
                        "INSERT OR IGNORE INTO exit_marks (trade_id,instrument_key,closed_ms,side,exit_price) "
                        "VALUES (?,?,?,?,?)",
                        (trade.trade_id, trade.instrument_key, trade.closed_ts_ms, trade.side, trade.exit_price),
                    )
                    self._pending_marks.setdefault(trade.instrument_key, []).append(trade.closed_ts_ms)
                except sqlite3.Error:
                    self._research_errors += 1
                    logger.exception("Could not track paper exit %s", trade.trade_id)
                outcome = trade.net_pnl
                if pos.partial_taken:
                    legs = self.store.query(
                        "SELECT net_pnl FROM trades WHERE position_id = ?", (f"{position_id}:partial",)
                    )
                    outcome = round(outcome + sum(float(row["net_pnl"]) for row in legs), 4)
                self.risk_gate.record_realized_pnl(trade.net_pnl, strategy_id=pos.strategy_id, position_net=outcome)
                self._staged_runner_state.pop(pos.position_id, None)
                arch_c = strategy_archetype(pos.strategy_id)
                self._recent_exits_by_underlying[pos.underlying.upper()] = RecentExitContext(
                    underlying=pos.underlying.upper(),
                    strategy_id=pos.strategy_id,
                    side=pos.side.upper(),
                    family=classify_archetype_family(arch_c),
                    exit_reason=exit_reason,
                    closed_ts_ms=trade.closed_ts_ms,
                )
                if pos.instrument_type.upper() == "FUTURES":
                    self.paper_brain.record_tick(
                        pos,
                        book=book,
                        used_price=ref_px,
                        raw_conflict_ltp=None,
                        ts_ms=trade.closed_ts_ms,
                        entry_charges=entry_cost,
                        fx=self.risk_gate.usd_inr_rate,
                        action="EXIT",
                    )
                    self._schedule_paper_brain_refresh(recount=False)
                try:
                    self.ml_meta_filter.resolve_trade_outcome(
                        trade_key=pos.position_id,
                        net_pnl_inr=outcome,
                        resolved_ts_ms=trade.closed_ts_ms,
                    )
                except Exception as exc:
                    logger.warning("ML meta outcome update failed for %s: %s", pos.position_id, exc)
            return trade

    def _schedule_paper_brain_refresh(self, *, recount: bool = False) -> None:
        """Run PaperBrain.refresh off the trading event loop when a loop is active."""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            self.paper_brain.refresh(recount=recount)
            return
        if self._brain_refresh_task is not None and not self._brain_refresh_task.done():
            return

        async def _run_refresh() -> None:
            try:
                await asyncio.to_thread(self.paper_brain.refresh, recount=recount)
            except Exception as exc:
                logger.warning("Background PaperBrain.refresh failed: %s", exc)

        self._brain_refresh_task = loop.create_task(_run_refresh())

    def _partial_close_position(
        self, position_id: str, exit_reason: str = "PARTIAL_TP", *, requested_qty: int = 0, shadow: bool = False
    ) -> Trade | None:
        with self._trade_lock:
            active = self.shadow_book if shadow else self.position_book
            if not shadow:
                self.risk_gate.sync_utc_day(utc_day_iso())
            pos = next((p for p in active.all_positions() if p.position_id == position_id), None)
            if pos is None or pos.partial_taken or pos.qty < 2:
                return None
            frac = (
                float(pos.exit_plan.partial_tp_frac)
                if (pos.exit_plan is not None and pos.exit_plan.partial_tp_frac)
                else 0.5
            )
            planned = requested_qty or round(pos.qty * max(0.1, min(0.9, frac)))
            close_qty = max(1, min(pos.qty - 1, planned))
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
                qty=close_qty,
                ref_price=ref_px,
                ts_ms=now_ms(),
                spec=spec,
                book=book,
                spot_price=spot_px,
                is_maker=True,
            )
            exit_ctx = self._collect_trade_context(
                underlying=pos.underlying,
                instrument_key=pos.instrument_key,
                instrument_type=pos.instrument_type,
            )
            trade = active.partial_close_position(
                position_id,
                exit_ord,
                exit_reason,
                exit_context=exit_ctx,
            )
            if trade is not None and shadow:
                self._shadow_cumulative_pnl += float(trade.net_pnl)
                return trade
            if trade is not None:
                self.risk_gate.record_realized_pnl(trade.net_pnl)
                if pos.instrument_type.upper() == "FUTURES":
                    self.paper_brain.record_tick(
                        pos,
                        book=book,
                        used_price=ref_px,
                        raw_conflict_ltp=None,
                        ts_ms=trade.closed_ts_ms,
                        entry_charges=self.position_book.remaining_entry_charges(pos.position_id),
                        fx=self.risk_gate.usd_inr_rate,
                        action="PARTIAL_EXIT",
                    )
            return trade

    def flatten_all_detailed(self, reason: str = "MANUAL_FLATTEN") -> dict[str, int]:
        with self._trade_lock:
            main_ids = [p.position_id for p in self.position_book.all_positions()]
            for pid in main_ids:
                self._close_position(pid, reason)
            shadow_ids = [p.position_id for p in self.shadow_book.all_positions()]
            for pid in shadow_ids:
                self._close_shadow_position(pid, reason)
            if not self.mirror.paused:
                self.mirror.close_all_positions()
            return {
                "main_closed": len(main_ids),
                "shadow_closed": len(shadow_ids),
                "closed": len(main_ids) + len(shadow_ids),
            }

    def flatten_all(self, reason: str = "MANUAL_FLATTEN") -> int:
        return self.flatten_all_detailed(reason)["closed"]

    def _partition_pending_signals(
        self,
        queued: list[Signal],
        *,
        live_book: BookSnapshot,
        exec_ts_ms: int,
        recs: dict[str, Any],
    ) -> tuple[list[Signal], list[Signal], list[tuple[Position | None, str]]]:
        active_keys = set(self._symbol_to_key.values()) if self._symbol_to_key else None
        ready: list[Signal] = []
        still_waiting: list[Signal] = []
        results: list[tuple[Position | None, str]] = []
        for sig in queued:
            if (
                active_keys is not None
                and sig.instrument_type.upper() == "OPTIONS"
                and sig.instrument_key not in active_keys
            ):
                self._record_gate_event(
                    sig, allowed=False, reason="PENDING_OPTION_ROLLED", spread_bps=None, eval_ts=exec_ts_ms
                )
                results.append((None, "PENDING_OPTION_ROLLED"))
                continue
            rec = recs.get(sig.strategy_id)
            tf_sec = int(rec.manifest.timeframes_sec[0]) if (rec and rec.manifest.timeframes_sec) else 900
            ttl_ms = max(60_000, min(tf_sec * 1000, 900_000))
            if sig.ts_ms > 0 and (exec_ts_ms - sig.ts_ms) > ttl_ms:
                self._record_gate_event(
                    sig, allowed=False, reason="PENDING_SIGNAL_EXPIRED", spread_bps=None, eval_ts=exec_ts_ms,
                    shadow=bool(rec and rec.manifest.lifecycle_state == "SHADOW"),
                )
                results.append((None, "PENDING_SIGNAL_EXPIRED"))
                continue
            if exec_ts_ms > sig.ts_ms and (live_book.ts_ms <= 0 or live_book.ts_ms > sig.ts_ms):
                ready.append(sig)
            else:
                still_waiting.append(sig)
        return ready, still_waiting, results

    def _score_ready_pending_signals(
        self,
        ready: list[Signal],
        *,
        exec_ts_ms: int,
        spread_bps: float | None,
        top_book_qty: int | None,
        results: list[tuple[Position | None, str]],
    ) -> list[tuple[tuple[Signal, dict[str, float]], MetaScore]]:
        scored: list[tuple[tuple[Signal, dict[str, float]], MetaScore]] = []
        for sig in ready:
            try:
                flow_snap = self._get_market_flow(sig.underlying).snapshot(exec_ts_ms)
                base_feats = self.feature_bridge.extract_features(
                    sig.underlying,
                    side=sig.side,
                    as_of_ts_ms=exec_ts_ms,
                    spread_bps=spread_bps,
                    top_book_qty=top_book_qty,
                    flow_snapshot=flow_snap,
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
                try:
                    cm_feats = dict(enriched_feats)
                    cm_feats.setdefault(
                        "btc_1h_gap",
                        float((self._regime_1h.get("BTC") or {}).get("ema_gap_pct") or 0.0),
                    )
                    record = self.plugin_manager.records().get(sig.strategy_id)
                    self.checkmate_ml_shadow.observe(
                        book=record.manifest.lifecycle_state if record else "UNKNOWN",
                        strategy_id=sig.strategy_id,
                        underlying=sig.underlying,
                        side=sig.side,
                        direction=sig.direction,
                        features=cm_feats,
                        ts_ms=exec_ts_ms,
                    )
                except Exception as exc:
                    logger.debug("CHECKMATE_ML_V6 shadow observe skipped: %s", exc)
                scored.append(((sig, enriched_feats), m_score))
            except Exception as exc:
                logger.exception("Pending signal ML scoring failed for %s", sig.strategy_id)
                results.append((None, f"ML_SCORE_ERROR:{type(exc).__name__}"))
        return scored

    def _arbitrate_viable_entries(
        self,
        viable_entries: list[tuple[Signal, dict[str, float], MetaScore]],
        *,
        recs: dict[str, Any],
        shadow_ids: set[str],
        exec_ts_ms: int,
        spread_bps: float | None,
        results: list[tuple[Position | None, str]],
    ) -> list[tuple[Signal, dict[str, float], MetaScore]]:
        shadow_entries = [e for e in viable_entries if e[0].strategy_id in shadow_ids]
        paper_entries = [e for e in viable_entries if e[0].strategy_id not in shadow_ids]
        arch_map = {sid: strategy_archetype(sid) for sid in recs}
        arb_cands = []
        for idx, (sig, enriched_feats, m_score) in enumerate(paper_entries):
            r = recs.get(sig.strategy_id)
            tf_sec = int(r.manifest.timeframes_sec[0]) if (r and r.manifest.timeframes_sec) else 900
            arb_cands.append(
                ArbitrationCandidate(
                    strategy_id=sig.strategy_id,
                    underlying=sig.underlying,
                    instrument_type=sig.instrument_type,
                    archetype=strategy_archetype(sig.strategy_id),
                    side=sig.side,
                    confidence=max(0.05, min(0.99, float(m_score.priority_score) / 100.0)),
                    timeframe_sec=tf_sec,
                    payload=(idx, sig, enriched_feats, m_score),
                )
            )
        arb_res = arbitrate_bar_candidates(
            arb_cands,
            open_positions=self.position_book.all_positions(),
            archetype_by_strategy=arch_map,
            recent_exits_by_underlying=self._recent_exits_by_underlying,
            now_ms=exec_ts_ms,
            defer_futures_flip=self.settings.paper_allocation_trial,
        )
        for rej in arb_res.rejected:
            _, rej_sig, _, _ = rej.candidate.payload
            self._record_gate_event(
                rej_sig, allowed=False, reason=rej.reason, spread_bps=spread_bps, eval_ts=exec_ts_ms
            )
            if self.settings.paper_allocation_trial and rej.reason.startswith("ARBITRATED_OUT_BY:"):
                self._route_shadow_trial(rej_sig, rej.reason, exec_ts_ms)
            results.append((None, rej.reason))
        return [c.payload[1:] for c in arb_res.approved] + shadow_entries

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
            live_book = book or self._books.get(instrument_key)
            if (
                not queued
                or live_book is None
                or not live_book.bid_prices
                or not live_book.ask_prices
                or live_book.ask_prices[0] <= live_book.bid_prices[0]
                or live_book.bid_prices[0] <= 0.0
            ):
                return []

            recs = self.plugin_manager.records()
            ready, still_waiting, results = self._partition_pending_signals(
                queued, live_book=live_book, exec_ts_ms=exec_ts_ms, recs=recs
            )
            if still_waiting:
                self._pending_signals[instrument_key] = still_waiting
            else:
                self._pending_signals.pop(instrument_key, None)
            if not ready:
                return results

            spread_bps = self._live_spread_bps(live_book, self._last_ticks.get(instrument_key), eval_ts=exec_ts_ms)
            top_book_qty = (
                int(min(live_book.bid_qtys[0], live_book.ask_qtys[0]))
                if (live_book.bid_qtys and live_book.ask_qtys)
                else None
            )
            scored = self._score_ready_pending_signals(
                ready, exec_ts_ms=exec_ts_ms, spread_bps=spread_bps, top_book_qty=top_book_qty, results=results
            )
            ranked = self.ml_meta_filter.rank_simultaneous_signals(scored)
            recs = self.plugin_manager.records()
            shadow_ids = {sid for sid, rec in recs.items() if rec.manifest.lifecycle_state == "SHADOW"}
            viable_entries: list[tuple[Signal, dict[str, float], MetaScore]] = []
            for (sig, enriched_feats), m_score in ranked:
                if m_score.vetoed:
                    self._record_gate_event(
                        sig, allowed=False, reason=m_score.veto_reason,
                        shadow=sig.strategy_id in shadow_ids, spread_bps=spread_bps, eval_ts=exec_ts_ms,
                    )
                    results.append((None, m_score.veto_reason))
                else:
                    viable_entries.append((sig, enriched_feats, m_score))

            if self.settings.use_thesis_arbitrator and viable_entries:
                viable_entries = self._arbitrate_viable_entries(
                    viable_entries, recs=recs, shadow_ids=shadow_ids,
                    exec_ts_ms=exec_ts_ms, spread_bps=spread_bps, results=results,
                )
            for sig, enriched_feats, m_score in viable_entries:
                try:
                    results.append(self._process_signal(sig, meta_score=m_score, meta_features=enriched_feats))
                except Exception as exc:
                    logger.exception("Pending signal execution failed for %s", sig.strategy_id)
                    results.append((None, f"EXEC_ERROR:{type(exc).__name__}"))
            return results

    def _evaluate_staged_exits_for_tick(
        self,
        instrument_key: str,
        decision_px: float,
        live_book: BookSnapshot | None,
        spec: ContractSpec | None,
        now_ts_ms: int,
        *,
        shadow: bool = False,
    ) -> None:
        """Run regime-adaptive staged trade management (BE, Partial TP1, Runners, Structure Invalidation)."""
        if not 0.0 < decision_px < float("inf"):
            return
        if live_book and live_book.ts_ms > 0 and now_ts_ms - live_book.ts_ms > 15_000:
            live_book = None
        recs = self.plugin_manager.records()
        bid = live_book.bid_prices[0] if (live_book and live_book.bid_prices) else 0.0
        ask = live_book.ask_prices[0] if (live_book and live_book.ask_prices) else 0.0
        tick_sz = spec.tick_size if spec is not None else 0.1
        taker_r = spec.taker_fee_rate if spec is not None else 0.0005

        active = self.shadow_book if shadow else self.position_book
        close = self._close_shadow_position if shadow else self._close_position
        for pos in list(active.all_positions()):
            if pos.instrument_key != instrument_key:
                continue
            active.mark_for_decision(pos, decision_px)
            r = recs.get(pos.strategy_id)
            arch = strategy_archetype(pos.strategy_id)
            tf_sec = int(r.manifest.timeframes_sec[0]) if (r and r.manifest.timeframes_sec) else 900
            st = self._staged_runner_state.setdefault(
                f"shadow:{pos.position_id}" if shadow else pos.position_id,
                {
                    "initial_stop": (
                        pos.entry_price * (1 + (-1 if pos.side == "BUY" else 1) * pos.exit_plan.sl_pct)
                        if pos.exit_plan and pos.exit_plan.sl_pct else float(pos.stop_price or 0.0)
                    ),
                    "runner_mode": bool(pos.partial_taken),
                    "trail_stage": (
                        "RUNNER_TRAIL"
                        if pos.partial_taken
                        else ("BREAKEVEN" if pos.trail_active else "INITIAL")
                    ),
                },
            )
            u_bars = self.feature_bridge.closed_bars(pos.underlying, 900, as_of_ts_ms=now_ts_ms, limit=60)
            htf_bars = list(self._candles_1h.get(pos.underlying.upper(), ()))
            if len(u_bars) < 20:
                u_bars = htf_bars
            reg_snap = analyze_market_regime(u_bars, htf_bars=htf_bars if htf_bars else None)
            decision = evaluate_staged_position_management(
                side=pos.side,
                instrument_type=pos.instrument_type,
                archetype=arch,
                entry_price=pos.entry_price,
                current_price=decision_px,
                stop_price=float(pos.stop_price or 0.0),
                initial_stop_price=float(st["initial_stop"] or pos.stop_price or 0.0),
                target_price=float(pos.target_price or 0.0),
                peak_price=float(pos.high_water_price or pos.entry_price),
                qty=pos.qty,
                partial_taken=pos.partial_taken,
                runner_mode=bool(st["runner_mode"]),
                trail_stage=str(st["trail_stage"]),
                tick_size=tick_sz,
                bid=bid,
                ask=ask,
                taker_fee_rate=taker_r,
                timeframe_sec=tf_sec,
                regime=reg_snap,
            )
            if decision.action == "EXIT" and decision.exit_reason:
                close(pos.position_id, decision.exit_reason)
            elif decision.action == "PARTIAL_EXIT":
                filled = self._partial_close_position(
                    pos.position_id, decision.exit_reason or "PARTIAL_TP1",
                    requested_qty=decision.partial_qty, shadow=shadow,
                )
                if filled is None:
                    continue
                st["runner_mode"] = True
                st["trail_stage"] = decision.trail_stage or "RUNNER_TRAIL"
                active.update_position_stops(
                    pos.position_id,
                    stop_price=decision.new_stop_price,
                    target_price=decision.new_target_price,
                    trail_active=True,
                )
            elif decision.action == "UPDATE_STOP":
                st["runner_mode"] = bool(decision.runner_mode or st["runner_mode"])
                if decision.trail_stage:
                    st["trail_stage"] = decision.trail_stage
                active.update_position_stops(
                    pos.position_id,
                    stop_price=decision.new_stop_price,
                    target_price=decision.new_target_price,
                    trail_active=st["trail_stage"] != "INITIAL",
                )

    def _run_tick_pre_mtm_hooks(self, tick: Tick, spec: ContractSpec | None) -> None:
        for label, fn in (
            ("Funding settlement check", self._check_funding_settlement),
            ("Blocked signal marking", lambda: self._mark_blocked_signals(tick)),
            ("Tick recorder", lambda: self.recorder.record_tick(tick)),
            ("Feature bridge tick ingest",
             lambda: self.feature_bridge.ingest_tick(tick, symbol=spec.underlying if spec is not None else "")),
        ):
            try:
                fn()
            except Exception:
                logger.exception("%s failed for %s", label, tick.instrument_key)

    def _update_futures_telemetry_from_tick(self, tick: Tick, spec: ContractSpec) -> None:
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
        if tick.oi is not None and tick.oi > 0:
            self._get_market_flow(spec.underlying).record_oi(tick.ts_ms, float(tick.oi))

    def _run_tick_mtm_and_exits(
        self,
        tick: Tick,
        decision_px: float,
        raw_conflict: float | None,
        live_book: BookSnapshot | None,
        spec: ContractSpec | None,
    ) -> bool:
        with self._trade_lock:
            for shadow in (False, True):
                active = self.shadow_book if shadow else self.position_book
                close = self._close_shadow_position if shadow else self._close_position
                if self.settings.use_staged_trade_manager:
                    try:
                        self._evaluate_staged_exits_for_tick(
                            tick.instrument_key, decision_px, live_book, spec, tick.ts_ms, shadow=shadow
                        )
                    except Exception:
                        logger.exception(
                            "Staged exit failed for %s shadow=%s; running base stops", tick.instrument_key, shadow
                        )
                try:
                    exits = active.mark_to_market(tick.instrument_key, decision_px, tick.ts_ms)
                except Exception:
                    logger.exception("MTM failed for %s shadow=%s", tick.instrument_key, shadow)
                    continue
                for pos, reason in exits:
                    try:
                        if reason == "PARTIAL_TP":
                            self._partial_close_position(pos.position_id, reason, shadow=shadow)
                        else:
                            close(pos.position_id, reason)
                    except Exception:
                        logger.exception("Exit failed for %s shadow=%s", pos.position_id, shadow)
                if not shadow:
                    try:
                        exiting_ids = {p.position_id for p, _ in exits}
                        for pos in self.position_book.all_positions():
                            if pos.instrument_key == tick.instrument_key and pos.position_id not in exiting_ids:
                                self.paper_brain.record_tick(
                                    pos,
                                    book=live_book,
                                    used_price=decision_px,
                                    raw_conflict_ltp=raw_conflict,
                                    ts_ms=tick.ts_ms,
                                    entry_charges=self.position_book.remaining_entry_charges(pos.position_id),
                                    fx=self.risk_gate.usd_inr_rate,
                                    action="HOLD",
                                )
                    except Exception:
                        logger.exception("Paper tick recording failed for %s", tick.instrument_key)
            if self.risk_gate.check_daily_drawdown(self.position_book.all_positions()):
                self.flatten_all("DAILY_LOSS_LIMIT")
                return True
        return False

    async def on_tick(self, tick: Tick) -> None:
        self.risk_gate.sync_utc_day(utc_day_iso())
        previous = self._last_ticks.get(tick.instrument_key)
        if previous and tick.ts_ms < previous.ts_ms:
            return
        if previous and tick.funding_rate is None and previous.funding_rate is not None:
            tick = msgspec.structs.replace(tick, funding_rate=previous.funding_rate)
        self._last_ticks[tick.instrument_key] = tick

        spec = self.resolver.get_spec(tick.instrument_key)
        self._run_tick_pre_mtm_hooks(tick, spec)
        if spec is not None and spec.instrument_type == "FUTURES":
            self._update_futures_telemetry_from_tick(tick, spec)

        live_book = self._books.get(tick.instrument_key)
        decision_px, raw_conflict = resolve_decision_price(
            tick.ltp, live_book, tick_size=spec.tick_size if spec is not None else 0.01, now_ts_ms=tick.ts_ms
        )
        drawdown_halted = self._run_tick_mtm_and_exits(tick, decision_px, raw_conflict, live_book, spec)
        if tick.instrument_key in self.rejected.keys:
            try:
                self.rejected.mark(tick.instrument_key, decision_px, tick.ts_ms, live_book, self._research_spot(spec))
            except Exception:
                self._research_errors += 1
                logger.exception("Rejected simulation exit failed for %s", tick.instrument_key)
        self._last_processed_ms = now_ms()

        if not drawdown_halted:
            await self._dispatch_tick_signals(tick)
        for bar in self.bar_builder.on_tick(tick):
            await self.on_candle(bar)

    async def _dispatch_tick_signals(self, tick: Tick) -> None:
        try:
            if self._pending_signals.get(tick.instrument_key):
                await asyncio.to_thread(self._flush_pending_signals, tick.instrument_key, exec_ts_ms=tick.ts_ms)
        except Exception:
            logger.exception("Pending signal flush failed for %s", tick.instrument_key)
        try:
            for sig in self.registry.dispatch_tick(tick):
                self._pending_signals.setdefault(sig.instrument_key, []).append(sig)
        except Exception:
            logger.exception("Tick strategy dispatch failed for %s", tick.instrument_key)

    async def on_candle(self, candle: Candle) -> None:
        key = (candle.instrument_key, candle.timeframe_sec)
        last_ts = self._last_candle_ts.get(key, 0)
        if candle.ts_ms <= last_ts:
            return
        self.recorder.record_candle(candle)
        spec = self.resolver.get_spec(candle.instrument_key)
        self.feature_bridge.ingest_candle(candle, symbol=spec.underlying if spec is not None else "")
        if candle.timeframe_sec == 3600:
            if spec is not None and spec.instrument_type == "FUTURES":
                self._update_1h_regime(spec.underlying, candle)
        # Queue emitted signals for next-tick ob_l2 bid/ask execution (zero trigger-price fills)
        for sig in self.registry.dispatch_candle(candle):
            # BarBuilder timestamps candles at OPEN. A completed bar cannot trade before its close.
            close_ms = candle.ts_ms + candle.timeframe_sec * 1000
            queued = msgspec.structs.replace(sig, ts_ms=max(sig.ts_ms, close_ms))
            self._pending_signals.setdefault(sig.instrument_key, []).append(queued)
        self._last_candle_ts[key] = candle.ts_ms

    async def on_trade_print(self, event: dict[str, Any]) -> None:
        ikey = str(event.get("instrument_key") or "")
        spec = self.resolver.get_spec(ikey)
        if spec is None or spec.instrument_type != "FUTURES":
            return
        side = str(event.get("side") or "").upper()
        buyer_role = event.get("buyer_role") or ("taker" if side == "BUY" else ("maker" if side == "SELL" else ""))
        ts = int(event.get("ts_ms") or now_ms())
        self._get_market_flow(spec.underlying).record_trade(
            ts_ms=ts,
            price=float(event.get("price") or 0.0),
            size=float(event.get("size") or 0.0),
            buyer_role=buyer_role,
            exchange_ms=int(event.get("exchange_ts_ms") or ts),
        )

    async def on_book(self, book: BookSnapshot) -> None:
        prev_book = self._books.get(book.instrument_key)
        if prev_book is not None and book.ts_ms > 0 and prev_book.ts_ms > 0 and book.ts_ms < prev_book.ts_ms:
            return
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
        if self._pending_signals.get(book.instrument_key):
            await asyncio.to_thread(
                self._flush_pending_signals,
                book.instrument_key,
                exec_ts_ms=book.ts_ms or now_ms(),
                book=book,
            )

    def _cmd_set_halted(self, payload: dict[str, Any]) -> dict[str, Any]:
        halted = bool(payload.get("halted", True))
        self.risk_gate.set_halted(halted, "MANUAL" if halted else "")
        self._persist_manual_risk_state()
        return {"status": "ok", "halted": self.risk_gate.halted}

    def _cmd_pause_instrument(self, payload: dict[str, Any]) -> dict[str, Any]:
        u = str(payload.get("underlying") or "").upper().strip()
        if u not in SUPPORTED_UNDERLYINGS:
            return {"status": "error", "reason": f"Unsupported underlying: {u}"}
        want = payload.get("paused")
        paused = (u not in self.risk_gate.paused_underlyings) if want is None else bool(want)
        is_paused = self.risk_gate.set_underlying_paused(u, paused)
        self._persist_manual_risk_state()
        return {
            "status": "ok",
            "underlying": u,
            "paused": is_paused,
            "paused_underlyings": sorted(self.risk_gate.paused_underlyings),
        }

    def _cmd_close_position(self, payload: dict[str, Any]) -> dict[str, Any]:
        pid = str(payload.get("position_id") or "")
        ledger = str(payload.get("ledger") or "auto").lower()
        trade, used = None, ""
        if ledger in ("auto", "main"):
            trade = self._close_position(pid, "MANUAL_EXIT")
            if trade is not None:
                used = "main"
        if trade is None and ledger in ("auto", "shadow"):
            trade = self._close_shadow_position(pid, "MANUAL_EXIT")
            if trade is not None:
                used = "shadow"
        return {
            "status": "ok" if trade is not None else "not_found",
            "position_id": pid,
            "ledger": used,
            "trade_id": trade.trade_id if trade is not None else "",
            "net_pnl": trade.net_pnl if trade is not None else 0.0,
        }

    def _cmd_force_paper_trade(self, payload: dict[str, Any]) -> dict[str, Any]:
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
                sl_pct=0.015, target_pct=0.036, trail_activate_pct=0.014,
                trail_step_pct=0.006, max_hold_min=240, max_spread_bps=50.0,
            ),
            underlying=underlying,
            direction="BULL" if side == "BUY" else "BEAR",
            instrument_type="FUTURES",
        )
        pos, reason = self._process_signal(
            sig, allow_mirror=False, auto_size=not bool(explicit_qty), apply_smart_filters=False
        )
        if pos is None:
            return {"status": "blocked", "reason": reason}
        return {
            "status": "ok", "position_id": pos.position_id, "instrument_key": pos.instrument_key,
            "side": pos.side, "qty": pos.qty, "entry_price": pos.entry_price,
            "stop_price": pos.stop_price, "target_price": pos.target_price, "strategy_id": pos.strategy_id,
        }

    def _cmd_mirror_toggle(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not bool(payload.get("paused", True)):
            self.mirror.paused = True
            self.mirror.last_error = "Paper-only desk: live order mirroring is locked off"
            return {**self.mirror.status(), "paper_only": True}
        return {**self.mirror.set_paused(True), "paper_only": True}

    def _cmd_reconcile_plugins(self, _payload: dict[str, Any]) -> dict[str, Any]:
        res = self.plugin_manager.reconcile()
        return {
            "status": "ok", "loaded": list(res.loaded), "reloaded": list(res.reloaded),
            "draining": list(res.draining), "unregistered": list(res.unregistered), "errors": dict(res.errors),
        }

    def _cmd_paper_brain_toggle(self, payload: dict[str, Any]) -> dict[str, Any]:
        if "paused" in payload:
            enabled = not bool(payload["paused"])
        elif "enabled" in payload:
            enabled = bool(payload["enabled"])
        else:
            enabled = not self.paper_brain.enabled
        new_enabled = self.paper_brain.set_enabled(enabled, ts_ms=now_ms())
        return {"status": "ok", "enabled": new_enabled, "adjustments_paused": not new_enabled}

    def handle_command(self, cmd: str, payload: dict[str, Any]) -> dict[str, Any]:
        handlers = {
            "set_halted": self._cmd_set_halted,
            "pause_instrument": self._cmd_pause_instrument,
            "flatten_all": lambda _p: {"status": "ok", **self.flatten_all_detailed("MANUAL_FLATTEN")},
            "close_position": self._cmd_close_position,
            "force_paper_trade": self._cmd_force_paper_trade,
            "mirror_toggle": self._cmd_mirror_toggle,
            "mirror_sync": lambda _p: {
                "status": "ok",
                "wallet_balance_inr": self.mirror.sync_wallet_balance(),
                "error": self.mirror.last_error,
            },
            "reconcile_plugins": self._cmd_reconcile_plugins,
            "generate_digest": lambda p: {
                "status": "ok",
                "digest": self.generate_daily_digest(trigger=str(p.get("trigger") or "manual")),
            },
            "paper_brain_status": lambda _p: {"status": "ok", **self.paper_brain.snapshot()},
            "paper_brain_toggle": self._cmd_paper_brain_toggle,
            "shadow_condors_status": lambda _p: {"status": "ok", **self.shadow_condors_snapshot()},
        }
        handler = handlers.get(cmd)
        return handler(payload) if handler is not None else {"status": "unknown_command"}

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
                except Exception as exc:
                    logger.debug("Option expiry parse failed for %s: %s", u, exc)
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

    @staticmethod
    def _scanner_status_tag(
        sid: str,
        manifest: Any,
        strat: Any,
        sc: dict[str, Any],
        *,
        open_sids: set[str],
        shadow_open_sids: set[str],
        locked: set[str],
    ) -> str:
        if sid in open_sids:
            return "IN_POSITION"
        if sid in shadow_open_sids:
            return "SHADOW_OPEN"
        if not manifest.enabled:
            return "DISABLED"
        if strat is None:
            return "UNAVAILABLE"
        if sid in locked:
            return "STREAK_LOCK"
        if manifest.lifecycle_state == "SHADOW":
            return "SHADOW"
        return "SCANNING" if sc.get("session_open", True) else "OFF_SESSION"

    def _build_scanner_rows(self) -> list[dict[str, Any]]:
        now = now_ms()
        rows: list[dict[str, Any]] = []
        open_sids = {p.strategy_id for p in self.position_book.all_positions()}
        shadow_open_sids = {p.strategy_id for p in self.shadow_book.all_positions()}
        locked = set(self.risk_gate.locked_strategies(self.risk_gate.max_strategy_loss_streak))
        recs = self.plugin_manager.records()
        for sid in sorted(recs.keys()):
            m = recs[sid].manifest
            strat = self.registry.get(sid)
            scanner_fn = getattr(strat, "scanner_status", None)
            sc = scanner_fn(now) if callable(scanner_fn) else {}
            u = m.underlying.upper()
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
            rows.append(
                {
                    "strategy_id": sid,
                    "underlying": u,
                    "instrument_type": m.instrument_type,
                    "lifecycle_state": m.lifecycle_state,
                    "status": self._scanner_status_tag(
                        sid, m, strat, sc, open_sids=open_sids, shadow_open_sids=shadow_open_sids, locked=locked
                    ),
                    "timeframe_min": sc.get("timeframe_min", max(1, m.timeframes_sec[0] // 60)),
                    "bars": sc.get("bars", 0),
                    "regime_1h": self._regime_1h.get(u, {}).get("trend", "—"),
                    "evaluations": self.registry.candle_counts.get(sid, (0, 0, 0)),
                    "gate_counts": self._gate_counts.get((m.lifecycle_state, sid), (0, 0)),
                    "trial_counts": self._gate_counts.get(("TRIAL", sid), (0, 0)),
                    "last_trial": self._trial_results.get(sid),
                    "state_note": sc.get("state", "Warming up"),
                    "contract": contract,
                    "last_gate": self._last_gate_by_strategy.get(sid, {}).get("reason", "—"),
                }
            )
        return rows

    def _compute_feed_mode(self, now: int | None = None) -> str:
        cur = now if now is not None else now_ms()
        ws_age = cur - self.feed.last_data_ts_ms if self.feed.last_data_ts_ms else 10**12
        rest_age = cur - self._last_data_ts_ms if self._last_data_ts_ms else 10**12
        if self.feed.connected and ws_age < 25_000:
            mode = "ws"
        elif rest_age < 25_000:
            mode = "rest_fallback"
        else:
            mode = "standby"
        self._feed_mode = mode
        return mode

    def state_snapshot(self) -> dict[str, Any]:
        now = now_ms()
        mode = self._compute_feed_mode(now)
        last_ts = max(self.feed.last_data_ts_ms, self._last_data_ts_ms)
        return {
            "research": self._research,
            "feed": {
                "engine_heartbeat_ms": self._engine_heartbeat_ms,
                "last_processed_ms": self._last_processed_ms,
                "research_errors": self._research_errors,
                "connected": mode in {"ws", "rest_fallback"},
                "ws_connected": self.feed.connected,
                "cancel_only": self._cancel_only,
                "status_checked_ms": self._status_checked_ms,
                "mode": mode,
                "last_msg_ts_ms": last_ts or self.feed.last_msg_ts_ms,
                "last_data_ts_ms": last_ts,
                "market_count": len(self._market_telemetry),
                "reconnect_count": self.feed.reconnect_count,
                "stall_reconnects": self.feed.stall_reconnects,
                "trade_prints_rejected": self.feed.trade_prints_rejected,
            },
            "market": dict(self._market_telemetry),
            "regime_1h": dict(self._regime_1h),
            "scanner": self._build_scanner_rows(),
            "options_telemetry": self._build_options_telemetry(),
            "risk": {**self.risk_gate.snapshot(self.position_book.all_positions()),
                     "paper_allocation_trial": self.settings.paper_allocation_trial},
            "positions": self.position_book.to_dicts(),
            "strategies": self.plugin_manager.status_snapshot(),
            "shadow_positions": self.shadow_book.to_dicts(),
            "shadow_open_count": len(self.shadow_book.all_positions()),
            "mirror": {**self.mirror.status(), "paper_only": True},
            "latest_digest": latest_digest_meta(self.digests_dir),
            "ml_calibration": self.ml_meta_filter.calibration_summary(),
            "paper_brain": self.paper_brain.snapshot(),
            "market_flow": self._market_flow_summary(now),
            "desk_backup": self.desk_backup.status(),
            "thesis_arbitrator_enabled": bool(self.settings.use_thesis_arbitrator),
            "staged_trade_manager_enabled": bool(self.settings.use_staged_trade_manager),
            "checkmate_worker": self.checkmate_ml_shadow.model_status,
            "checkmate_batch": self.checkmate_ml_shadow.dashboard_snapshot(),
            "shadow_condors": self.shadow_condors_snapshot(),
            "rwa_underlyings": list(RWA_UNDERLYINGS),
        }

    def _apply_rest_metadata_tick(self, tick: Tick, previous: Tick | None) -> None:
        if previous is not None:
            self._last_ticks[tick.instrument_key] = msgspec.structs.replace(
                previous,
                funding_rate=tick.funding_rate if tick.funding_rate is not None else previous.funding_rate,
                mark_price=tick.mark_price if tick.mark_price else previous.mark_price,
                spot_price=tick.spot_price if tick.spot_price else previous.spot_price,
                oi=tick.oi if tick.oi is not None else previous.oi,
            )
        spec = self.resolver.get_spec(tick.instrument_key)
        if spec is None or spec.instrument_type != "FUTURES":
            return
        prev_tel = self._market_telemetry.get(spec.underlying)
        if prev_tel is not None:
            for key, val in (
                ("funding_rate", tick.funding_rate),
                ("mark_price", tick.mark_price or None),
                ("spot_price", tick.spot_price or None),
                ("oi", tick.oi),
            ):
                if val is not None:
                    prev_tel[key] = val
        if tick.oi is not None and tick.oi > 0:
            self._get_market_flow(spec.underlying).record_oi(tick.ts_ms, float(tick.oi))

    async def poll_rest_tickers_once(self, *, metadata_only: bool = False) -> int:
        """Fetch a REST /v2/tickers snapshot for subscribed symbols; decouple funding/OI when WS is healthy."""
        if not self._symbol_to_key:
            return 0
        tickers = await asyncio.to_thread(self.resolver.fetch_live_tickers, set(self._symbol_to_key.keys()))
        count = 0
        for sym, row in tickers.items():
            payload = {**row, "type": "v2/ticker", "symbol": sym}
            tick, _ = parse_delta_message(payload, self._symbol_to_key, funding_is_percent=True)
            if tick is None or not row.get("timestamp"):
                continue
            fresh = (
                self.feed._is_fresh_exchange_ts(tick.ts_ms)
                if metadata_only
                else (abs(now_ms() - tick.ts_ms) <= 60_000)
            )
            if not fresh:
                continue
            previous = self._last_ticks.get(tick.instrument_key)
            if metadata_only:
                self._apply_rest_metadata_tick(tick, previous)
                count += 1
                continue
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
        restricted = sorted(
            sym for sym, status in statuses.items() if isinstance(status, str) and "cancel_only" in status
        )
        if restricted != self._cancel_only:
            logger.info("Delta cancel-only instruments: %s", restricted)
        self._cancel_only = restricted
        self._status_checked_ms = now_ms()

    async def exchange_status_loop(self, interval_sec: float = 300.0) -> None:
        while True:
            try:
                await self.check_exchange_status()
            except Exception as exc:
                logger.warning("Delta status check failed: %s", exc)
            await asyncio.sleep(interval_sec)

    async def rest_poll_loop(self, interval_sec: float = 10.0) -> None:
        """Seed market immediately and keep quiet symbols/options fresh alongside WS."""
        last_quiet_refresh_ms = 0
        while True:
            now = now_ms()
            ws_age = now - self.feed.last_data_ts_ms if self.feed.last_data_ts_ms else 10**12
            quiet_due = (now - last_quiet_refresh_ms) >= 30_000
            has_stale_opt = any(
                (now - (self._last_ticks[k].ts_ms if k in self._last_ticks else 0)) > 20_000
                for k in self._symbol_to_key.values()
            )
            # Compact WS tickers omit funding. Refresh metadata only when WS is healthy.
            funding_due = now - last_quiet_refresh_ms >= 120_000
            full_fallback_needed = ws_age > 15_000 or not self._market_telemetry or (quiet_due and has_stale_opt)
            if full_fallback_needed or funding_due:
                try:
                    await self.poll_rest_tickers_once(metadata_only=not full_fallback_needed)
                    last_quiet_refresh_ms = now_ms()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning("REST /v2/tickers fallback poll failed: %s", exc)
            await asyncio.sleep(interval_sec)

    async def recorder_flush_loop(self, interval_sec: float = 300.0) -> None:
        """Flush buffered Parquet snapshots on a low-I/O schedule to avoid SSD/iCloud churn."""
        while True:
            await asyncio.sleep(interval_sec)
            try:
                await asyncio.to_thread(self.recorder.flush)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.debug("Recorder flush skipped: %s", exc)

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

    def _spot_by_underlying(self) -> dict[str, float]:
        spots: dict[str, float] = {}
        for u, tel in self._market_telemetry.items():
            px = float(tel.get("spot_price") or tel.get("mark_price") or tel.get("ltp") or 0.0)
            if px > 0.0:
                spots[u.upper()] = px
        for u in SUPPORTED_UNDERLYINGS:
            if u in spots:
                continue
            try:
                perp = self.resolver.resolve_perpetual(u)
            except Exception as exc:
                logger.debug("Perpetual resolve skipped for %s: %s", u, exc)
                continue
            t = self._last_ticks.get(perp.instrument_key)
            if t is not None:
                px = float(t.spot_price or t.mark_price or t.ltp or 0.0)
                if px > 0.0:
                    spots[u] = px
        return spots

    def _settle_expired_options(self, now_ts_ms: int) -> int:
        """Settle expired option contracts at intrinsic value (including 0.0 for OTM)."""
        spots = self._spot_by_underlying()
        settled = 0
        with self._trade_lock:
            paper_exp = self.position_book.check_option_expiries(now_ts_ms, spots)
            for pos, intrinsic_px, reason in paper_exp:
                close_side = "SELL" if pos.side == "BUY" else "BUY"
                order = Order(
                    order_id=f"exp_{uuid.uuid4().hex[:10]}",
                    signal_id=f"exp_{pos.position_id}",
                    instrument_key=pos.instrument_key,
                    side=close_side,
                    qty=pos.qty,
                    price=float(max(0.0, intrinsic_px)),
                    status="FILLED",
                    ts_ms=now_ts_ms,
                    charges=0.0,
                    slippage_bps=0.0,
                )
                trade = self.position_book.close_position(
                    pos.position_id,
                    order,
                    reason,
                    exit_context={"settlement": "OPTION_EXPIRY", "intrinsic_px": float(intrinsic_px)},
                )
                if trade is not None:
                    self._staged_runner_state.pop(pos.position_id, None)
                    settled += 1
                    self.risk_gate.record_realized_pnl(
                        trade.net_pnl, strategy_id=pos.strategy_id, position_net=trade.net_pnl
                    )
                    try:
                        self.ml_meta_filter.resolve_trade_outcome(
                            trade_key=pos.position_id,
                            net_pnl_inr=trade.net_pnl,
                            resolved_ts_ms=trade.closed_ts_ms,
                        )
                    except Exception as exc:
                        logger.warning("ML meta expiry outcome failed for %s: %s", pos.position_id, exc)
            shadow_exp = self.shadow_book.check_option_expiries(now_ts_ms, spots)
            for spos, intrinsic_px, reason in shadow_exp:
                close_side = "SELL" if spos.side == "BUY" else "BUY"
                order = Order(
                    order_id=f"sexp_{uuid.uuid4().hex[:10]}",
                    signal_id=f"sexp_{spos.position_id}",
                    instrument_key=spos.instrument_key,
                    side=close_side,
                    qty=spos.qty,
                    price=float(max(0.0, intrinsic_px)),
                    status="FILLED",
                    ts_ms=now_ts_ms,
                    charges=0.0,
                    slippage_bps=0.0,
                )
                strade = self.shadow_book.close_position(
                    spos.position_id,
                    order,
                    reason,
                    exit_context={"settlement": "OPTION_EXPIRY", "intrinsic_px": float(intrinsic_px)},
                )
                if strade is not None:
                    self._staged_runner_state.pop(f"shadow:{spos.position_id}", None)
                    settled += 1
                    self._shadow_cumulative_pnl = round(self._shadow_cumulative_pnl + strade.net_pnl, 2)
        return settled

    async def time_stop_loop(self, interval_sec: float = 30.0) -> None:
        """Periodically enforce OPTION_EXPIRY and TIME_STOP even if ticks pause on quiet contracts."""
        while True:
            await asyncio.sleep(interval_sec)
            try:
                now = now_ms()
                self._settle_expired_options(now)
                exits = self.position_book.check_time_stops(now)
                for pos, reason in exits:
                    self._close_position(pos.position_id, reason)
                for spos, sreason in self.shadow_book.check_time_stops(now):
                    self._close_shadow_position(spos.position_id, sreason)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Periodic time-stop sweep failed: %s", exc)

    def _apply_warmup_candle_batch(
        self, tf_sec: int, batch: list[tuple[str, Candle]], context: dict[Any, Any]
    ) -> int:
        added = 0
        for u, candle in sorted(batch, key=lambda pair: (pair[1].ts_ms, pair[0] not in {"BTC", "ETH"})):
            key = (candle.instrument_key, tf_sec)
            if candle.ts_ms <= self._last_candle_ts.get(key, 0):
                continue
            end_ms = candle.ts_ms + tf_sec * 1000
            snapshot = context.get((candle.instrument_key, end_ms)) if tf_sec >= 3600 else None
            if snapshot and snapshot.oi > 0:
                candle = msgspec.structs.replace(candle, oi=snapshot.oi)
            self._last_candle_ts[key] = candle.ts_ms
            self.feature_bridge.ingest_candle(candle, symbol=u, historical=True)
            if tf_sec == 3600:
                self._update_1h_regime(u, candle)
            self.registry.warm_candle(candle, snapshot)
            added += 1
        return added

    async def warmup_history_candles(self, *, lookback_sec: int = 86_400) -> int:
        """Seed closed 5m/15m/30m/1h/2h/4h historical candles on startup so all strategies & regimes are warm."""
        tf_res = {
            300: ("5m", 28_800),
            900: ("15m", 86_400),
            1800: ("30m", max(lookback_sec, 172_800)),
            3600: ("1h", 104 * 3600),  # 21-bar EMA seed + 72-bar basis window
            7200: ("2h", 432_000),
            14400: ("4h", 72 * 14400),
        }
        now_sec = int(time.time())
        total_bars = 0
        instruments = {spec.instrument_key for spec in self.resolver.all_perpetuals().values()}
        context = await asyncio.to_thread(self.recorder.hourly_context, instruments, now_sec * 1000)
        for tf_sec in self.bar_builder.timeframes_sec:
            if tf_sec == 60:
                continue
            res_str, lb_sec = tf_res.get(tf_sec, (f"{tf_sec // 60}m", lookback_sec))
            current_bucket_sec = (now_sec // tf_sec) * tf_sec
            batch: list[tuple[str, Candle]] = []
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
                batch.extend(
                    (
                        u,
                        Candle(
                            instrument_key=perp.instrument_key,
                            timeframe_sec=tf_sec,
                            ts_ms=int(r["time"]) * 1000,
                            open=float(r["open"]),
                            high=float(r["high"]),
                            low=float(r["low"]),
                            close=float(r["close"]),
                            volume=int(float(r.get("volume") or 0)),
                            oi=0,
                        ),
                    )
                    for r in rows
                    if int(r["time"]) < current_bucket_sec
                )
            total_bars += self._apply_warmup_candle_batch(tf_sec, batch, context)
        return total_bars

    async def universe_refresh_loop(self, interval_sec: float = 1800.0) -> None:
        """Periodically refresh Delta products & roll ATM option strikes for 24/7 operation."""
        while True:
            await asyncio.sleep(interval_sec)
            try:
                await asyncio.to_thread(self.recorder.flush)
            except Exception as exc:
                logger.debug("Recorder flush before universe refresh failed: %s", exc)
            try:
                await asyncio.to_thread(self.bootstrap_universe, fetch_live_products=True)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Periodic universe refresh failed: %s", exc)

    def _research_snapshot(self) -> dict[str, Any]:
        manifests = [msgspec.to_builtins(rec.manifest) for rec in self.plugin_manager.records().values()]
        return research_report(self.store, self.shadow_store, self.rejected.store, now_ms(),
                               manifests, self.risk_gate.rolling_capital)

    async def _research_loop(self) -> None:
        while True:
            try:
                self._research = await asyncio.to_thread(self._research_snapshot)
            except Exception:
                self._research_errors += 1
                logger.exception("Research snapshot failed")
            await asyncio.sleep(300)

    async def _watch_engine(self) -> None:
        stalled = False
        while True:
            ts = now_ms()
            if self._engine_heartbeat_ms and ts - self._engine_heartbeat_ms > 25_000:
                logger.warning("Desk event loop delayed by %d ms", ts - self._engine_heartbeat_ms)
            self._engine_heartbeat_ms = ts
            latest = max(self.feed.last_data_ts_ms, self._last_data_ts_ms)
            if latest and ts - latest > 45_000:
                if not stalled:
                    logger.warning("Market feed stale for %d ms", ts - latest)
                stalled = True
            else:
                stalled = False
            await asyncio.sleep(10)

    def generate_daily_digest(self, *, trigger: str = "manual") -> dict[str, Any]:
        """Generate and persist a past-24h institutional EOD Quant Digest."""
        frozen_path = self.data_dir / "frozen_strategies.json"
        frozen_list: list[str] = []
        if frozen_path.is_file():
            try:
                loaded = json.loads(frozen_path.read_text(encoding="utf-8"))
                if isinstance(loaded, list):
                    frozen_list = [str(x) for x in loaded if str(x).strip()]
            except Exception as exc:
                logger.debug("Failed loading frozen_strategies.json: %s", exc)
        try:
            research = self._research_snapshot()
        except Exception:
            logger.exception("Daily research unavailable")
            research = {}
        digest = generate_24h_digest(
            store=self.store,
            research=research,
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
        self.acquire_engine_lock()
        try:
            await self._run_forever_inner()
        finally:
            self.release_engine_lock()

    async def _sync_startup_wallet_fx(self) -> None:
        if not (self.mirror.configured and not self.mirror.paused):
            return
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

    async def _bg_warmup_loop(self) -> None:
        try:
            bars = await self.warmup_history_candles()
            logger.info("Background history candle warmup complete (%d bars)", bars)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Background history candle warmup failed: %s", exc)

    async def _desk_backup_loop(self) -> None:
        await asyncio.sleep(30.0)
        while True:
            try:
                await asyncio.to_thread(self.desk_backup.run)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Automated SQLite backup loop error: %s", exc)
            await asyncio.sleep(900.0)

    async def _run_forever_inner(self) -> None:
        await self._sync_startup_wallet_fx()
        await asyncio.to_thread(self.bootstrap_universe, fetch_live_products=True)
        try:
            await self.poll_rest_tickers_once()
        except Exception as exc:
            logger.warning("Initial REST ticker seed failed: %s", exc)
        self.bus.subscribe("tick", self.on_tick)
        self.bus.subscribe("book", self.on_book)
        self.bus.subscribe("trade_print", self.on_trade_print)
        tasks = (
            asyncio.create_task(self._bg_warmup_loop()),
            asyncio.create_task(self.checkmate_ml_shadow.refresh_loop(self.data_dir / "market_history")),
            asyncio.create_task(self.plugin_manager.watch_loop(interval_sec=15.0)),
            asyncio.create_task(self.feed.run()),
            asyncio.create_task(self.rest_poll_loop(interval_sec=10.0)),
            asyncio.create_task(self.recorder_flush_loop(interval_sec=300.0)),
            asyncio.create_task(self.wallet_sync_loop(interval_sec=60.0)),
            asyncio.create_task(self.time_stop_loop(interval_sec=30.0)),
            asyncio.create_task(self.universe_refresh_loop(interval_sec=1800.0)),
            asyncio.create_task(self.daily_digest_loop()),
            asyncio.create_task(self.exchange_status_loop()),
            asyncio.create_task(self._desk_backup_loop()),
            asyncio.create_task(self.shadow_condor_loop(interval_sec=180.0)),
            asyncio.create_task(self._research_loop()),
            asyncio.create_task(self._watch_engine()),
        )
        try:
            await asyncio.gather(*tasks)
        finally:
            await self.feed.stop()
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self.recorder.flush()
