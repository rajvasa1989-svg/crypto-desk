"""Layer 4: Portfolio RiskGate for 24/7 Delta Exchange India desk.

Enforces:
  - Shared rolling capital pool starting at ₹50,000 (95% usable margin cap = ₹47,500 rolling)
  - Hard ₹5,000 (10%) max daily loss across ALL 11 instruments & Futures+Options combined
    (resets at 00:00 UTC)
  - Portfolio Open Risk-at-Stop cap: 80% of daily SL (₹4,000 rolling) across all open positions
  - Dynamic SL-safe isolated leverage up to 20x on perpetual futures (respecting Delta API IM/MM)
  - Per-strategy 1 open position cap, spread guard, feed staleness guard, underlying pause, manual halt.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

from config import (
    DEFAULT_CAPITAL_POOL,
    DEFAULT_DAILY_LOSS_LIMIT_PCT,
    DEFAULT_FUTURES_MIN_MARGIN_PCT,
    DEFAULT_MAX_CAPITAL_UTIL_PCT,
    DEFAULT_OPEN_RISK_PCT_OF_DAILY_SL,
    DEFAULT_USD_INR_RATE,
)
from core.models import Position, Signal
from core.utils import compute_isolated_margin_pct

UNDERLYING_CLUSTER: dict[str, str] = {
    "BTC": "CRYPTO_BETA",
    "ETH": "CRYPTO_BETA",
    "SOL": "CRYPTO_BETA",
    "XRP": "CRYPTO_BETA",
    "DOGE": "CRYPTO_BETA",
    "ZEC": "CRYPTO_BETA",
    "LTC": "CRYPTO_BETA",
    "AAVE": "CRYPTO_BETA",
    "XAUT": "METALS",
    "SLVON": "METALS",
    "CRUDE": "MACRO_ENERGY",
}

CLUSTER_SAME_DIR_CAPS: dict[str, int] = {
    "CRYPTO_BETA": 3,
    "METALS": 1,
    "MACRO_ENERGY": 1,
}


@dataclass(frozen=True, slots=True)
class RiskDecision:
    allowed: bool
    reason: str


class RiskGate:
    """Deterministic pre-trade risk gate across Futures + Options (shared rolling pool)."""

    def __init__(
        self,
        *,
        initial_capital: float = DEFAULT_CAPITAL_POOL,
        max_capital_util_pct: float = DEFAULT_MAX_CAPITAL_UTIL_PCT,
        daily_loss_limit_pct: float = DEFAULT_DAILY_LOSS_LIMIT_PCT,
        usd_inr_rate: float = DEFAULT_USD_INR_RATE,
        max_desk_same_direction: int = 4,
        max_open_positions: int = 6,
        max_strategy_loss_streak: int = 2,
        max_feed_age_ms: int = 15_000,
        default_leverage_margin_pct: float = DEFAULT_FUTURES_MIN_MARGIN_PCT,
        max_open_risk_pct_of_daily_sl: float = DEFAULT_OPEN_RISK_PCT_OF_DAILY_SL,
        enforce_cluster_caps: bool = True,
    ) -> None:
        self.initial_capital = float(initial_capital)
        self.max_capital_util_pct = float(max_capital_util_pct)
        self.daily_loss_limit_pct = float(daily_loss_limit_pct)
        self.usd_inr_rate = float(usd_inr_rate)
        self.max_desk_same_direction = int(max_desk_same_direction)
        self.max_open_positions = int(max_open_positions)
        self.max_strategy_loss_streak = int(max_strategy_loss_streak)
        self.max_feed_age_ms = int(max_feed_age_ms)
        self.default_leverage_margin_pct = float(default_leverage_margin_pct)
        self.max_open_risk_pct_of_daily_sl = float(max_open_risk_pct_of_daily_sl)
        self.enforce_cluster_caps = bool(enforce_cluster_caps)

        self.halted: bool = False
        self.halt_reason: str = ""
        self.paused_underlyings: set[str] = set()
        self._strategy_loss_streak: dict[str, int] = {}
        self._daily_realized_pnl: float = 0.0
        self._cumulative_realized_pnl: float = 0.0
        self._active_utc_day: str = ""

    @property
    def raw_equity(self) -> float:
        return self.initial_capital + self._cumulative_realized_pnl

    @property
    def rolling_capital(self) -> float:
        return max(0.0, self.raw_equity)

    @property
    def usable_capital(self) -> float:
        return self.rolling_capital * self.max_capital_util_pct

    @property
    def daily_loss_limit_inr(self) -> float:
        return round(self.rolling_capital * self.daily_loss_limit_pct, 2)

    @property
    def open_risk_cap_inr(self) -> float:
        if self.max_open_risk_pct_of_daily_sl <= 0.0:
            return 0.0
        return round(self.daily_loss_limit_inr * self.max_open_risk_pct_of_daily_sl, 2)

    @property
    def daily_realized_pnl(self) -> float:
        return self._daily_realized_pnl

    def set_halted(self, halted: bool, reason: str = "") -> None:
        self.halted = bool(halted)
        self.halt_reason = reason if halted else ""

    def set_underlying_paused(self, underlying: str, paused: bool) -> bool:
        u = str(underlying or "").upper().strip()
        if not u:
            return False
        if paused:
            self.paused_underlyings.add(u)
        else:
            self.paused_underlyings.discard(u)
        return u in self.paused_underlyings

    def export_manual_state(self) -> dict[str, object]:
        return {
            "halted": bool(self.halted and self.halt_reason == "MANUAL"),
            "halt_reason": self.halt_reason if self.halt_reason == "MANUAL" else "",
            "paused_underlyings": sorted(self.paused_underlyings),
        }

    def hydrate_manual_state(self, state: dict[str, object]) -> None:
        if not isinstance(state, dict):
            return
        if bool(state.get("halted")):
            self.halted = True
            self.halt_reason = str(state.get("halt_reason") or "MANUAL")
        raw_paused = state.get("paused_underlyings")
        if isinstance(raw_paused, list):
            self.paused_underlyings = {
                str(u).upper().strip() for u in raw_paused if str(u).strip()
            }

    def sync_utc_day(self, utc_day_iso: str) -> bool:
        """Reset daily P&L and auto-unhalt daily-SL lockout on 00:00 UTC rollover (never unhalt INSOLVENT)."""
        if not self._active_utc_day:
            self._active_utc_day = utc_day_iso
            return False
        if utc_day_iso != self._active_utc_day:
            self._active_utc_day = utc_day_iso
            self._daily_realized_pnl = 0.0
            self._strategy_loss_streak.clear()
            if self.raw_equity <= 0.0:
                self.halted = True
                self.halt_reason = "INSOLVENT"
            elif self.halted and self.halt_reason == "DAILY_LOSS_LIMIT":
                self.halted = False
                self.halt_reason = ""
            return True
        return False

    def record_realized_pnl(
        self, net_pnl_inr: float, *, strategy_id: str = "", position_net: float | None = None
    ) -> None:
        self._daily_realized_pnl += float(net_pnl_inr)
        self._cumulative_realized_pnl += float(net_pnl_inr)
        if strategy_id:
            outcome = net_pnl_inr if position_net is None else position_net
            if outcome < 0.0:
                self._strategy_loss_streak[strategy_id] = self._strategy_loss_streak.get(strategy_id, 0) + 1
            elif outcome > 0.0:
                self._strategy_loss_streak[strategy_id] = 0
        if self.raw_equity <= 0.0:
            self.halted = True
            self.halt_reason = "INSOLVENT"
        elif self._daily_realized_pnl <= -self.daily_loss_limit_inr:
            self.halted = True
            self.halt_reason = "DAILY_LOSS_LIMIT"

    def locked_strategies(self, max_streak: int = 2) -> list[str]:
        if max_streak <= 0:
            return []
        return sorted(sid for sid, cnt in self._strategy_loss_streak.items() if cnt >= max_streak)

    def hydrate_pnl(self, *, daily_realized_inr: float, cumulative_realized_inr: float) -> None:
        self._daily_realized_pnl = float(daily_realized_inr)
        self._cumulative_realized_pnl = float(cumulative_realized_inr)
        if self.raw_equity <= 0.0:
            self.halted = True
            self.halt_reason = "INSOLVENT"
        elif self._daily_realized_pnl <= -self.daily_loss_limit_inr:
            self.halted = True
            self.halt_reason = "DAILY_LOSS_LIMIT"

    def position_notional_inr(
        self,
        *,
        price: float,
        qty: int,
        contract_value: float,
    ) -> float:
        return max(0.0, price * qty * contract_value * self.usd_inr_rate)

    def estimate_margin_inr(
        self,
        *,
        price: float,
        qty: int,
        contract_value: float,
        instrument_type: str,
        initial_margin_pct: float = 0.0,
        maintenance_margin_pct: float = 0.0,
        sl_pct: float = 0.0,
        side: str = "BUY",
        spread_width_inr: float | None = None,
    ) -> float:
        notional_inr = self.position_notional_inr(
            price=price,
            qty=qty,
            contract_value=contract_value,
        )
        if instrument_type.upper() == "OPTIONS":
            if side.upper() == "SELL":
                if spread_width_inr is not None and spread_width_inr > 0.0:
                    return max(notional_inr, float(spread_width_inr))
                # Short options require realistic collateral beyond 100% credit collected
                return max(notional_inr, notional_inr * 2.5)
            # Option buying requires 100% of premium value
            return notional_inr
        # Perpetual futures isolated margin: SL-safe leverage up to desk cap & Delta API initial_margin
        eff_margin_pct = compute_isolated_margin_pct(
            instrument_type=instrument_type,
            sl_pct=sl_pct,
            initial_margin_pct=initial_margin_pct,
            maintenance_margin_pct=maintenance_margin_pct,
            min_margin_pct=self.default_leverage_margin_pct,
        )
        return notional_inr * eff_margin_pct

    def position_risk_at_stop_inr(self, pos: Position) -> float:
        if pos.entry_price <= 0.0 or pos.qty <= 0:
            return 0.0
        if pos.stop_price is not None:
            # Signed adverse distance only: trailing/BE stop locked in profit has 0.0 open risk
            sign = 1.0 if pos.side.upper() == "BUY" else -1.0
            dist = max(0.0, (pos.entry_price - float(pos.stop_price)) * sign)
            return max(0.0, dist * pos.qty * pos.contract_value * self.usd_inr_rate)
        notional = self.position_notional_inr(
            price=pos.entry_price,
            qty=pos.qty,
            contract_value=pos.contract_value,
        )
        sl_pct = (
            float(pos.exit_plan.sl_pct)
            if pos.exit_plan is not None and pos.exit_plan.sl_pct > 0.0
            else (0.25 if pos.instrument_type.upper() == "OPTIONS" else 0.015)
        )
        return notional * sl_pct

    def position_reward_at_target_inr(self, pos: Position) -> float:
        if pos.entry_price <= 0.0 or pos.qty <= 0:
            return 0.0
        if pos.target_price is not None:
            dist = abs(float(pos.target_price) - pos.entry_price)
            return max(0.0, dist * pos.qty * pos.contract_value * self.usd_inr_rate)
        notional = self.position_notional_inr(
            price=pos.entry_price,
            qty=pos.qty,
            contract_value=pos.contract_value,
        )
        tgt_pct = (
            float(pos.exit_plan.target_pct)
            if pos.exit_plan is not None and pos.exit_plan.target_pct > 0.0
            else (0.58 if pos.instrument_type.upper() == "OPTIONS" else 0.036)
        )
        return notional * tgt_pct

    def signal_risk_at_stop_inr(self, signal: Signal, contract_value: float) -> float:
        notional = self.position_notional_inr(
            price=signal.ref_price,
            qty=signal.qty,
            contract_value=contract_value,
        )
        sl_pct = (
            float(signal.exit_plan.sl_pct)
            if signal.exit_plan is not None and signal.exit_plan.sl_pct > 0.0
            else (0.25 if signal.instrument_type.upper() == "OPTIONS" else 0.015)
        )
        return notional * sl_pct

    def check_daily_drawdown(self, open_positions: list[Position]) -> bool:
        """Return True if combined realized + unrealized daily P&L breaches 10% rolling limit or insolvency."""
        unrealized = sum(p.unrealized_pnl + p.funding_accrued for p in open_positions)
        total_day_pnl = self._daily_realized_pnl + unrealized
        if not (math.isfinite(unrealized) and math.isfinite(total_day_pnl)):
            self.halted = True
            self.halt_reason = "NON_FINITE_PNL"
            return True
        if self.raw_equity <= 0.0 or (self.raw_equity + unrealized) <= 0.0:
            self.halted = True
            self.halt_reason = "INSOLVENT"
            return True
        if total_day_pnl <= -self.daily_loss_limit_inr:
            self.halted = True
            self.halt_reason = "DAILY_LOSS_LIMIT"
            return True
        return False

    @staticmethod
    def _pos_direction(pos: Position) -> str:
        return (pos.direction or ("BULL" if pos.side.upper() == "BUY" else "BEAR")).upper()

    def _check_basic_signal_and_desk_state(
        self,
        signal: Signal,
        *,
        open_positions: list[Position],
        contract_value: float,
        last_feed_ts_ms: int | None,
        now_ts_ms: int | None,
        spread_bps: float | None,
    ) -> RiskDecision | None:
        if self.raw_equity <= 0.0:
            self.halted = True
            self.halt_reason = "INSOLVENT"
        if self.halted:
            return RiskDecision(False, f"DESK_HALTED:{self.halt_reason or 'MANUAL'}")
        if not (math.isfinite(signal.ref_price) and signal.ref_price > 0.0 and signal.qty > 0):
            return RiskDecision(False, "NON_FINITE_OR_INVALID_SIGNAL")
        if not (math.isfinite(contract_value) and contract_value > 0.0):
            return RiskDecision(False, "NON_FINITE_CONTRACT_VALUE")
        if spread_bps is not None and not math.isfinite(spread_bps):
            return RiskDecision(False, "NON_FINITE_SPREAD")
        if signal.underlying.upper() in self.paused_underlyings:
            return RiskDecision(False, f"UNDERLYING_PAUSED:{signal.underlying.upper()}")
        if self.check_daily_drawdown(open_positions):
            return RiskDecision(False, "DAILY_LOSS_LIMIT_BREACHED")
        if (
            last_feed_ts_ms is not None
            and now_ts_ms is not None
            and (now_ts_ms - last_feed_ts_ms) > self.max_feed_age_ms
        ):
            return RiskDecision(False, "FEED_STALE")
        return None

    def _check_concentration_and_locks(
        self,
        signal: Signal,
        open_positions: list[Position],
    ) -> RiskDecision | None:
        if any(p.strategy_id == signal.strategy_id for p in open_positions):
            return RiskDecision(False, "STRATEGY_POSITION_OPEN")

        sig_dir = (signal.direction or ("BULL" if signal.side.upper() == "BUY" else "BEAR")).upper()
        if signal.instrument_type.upper() == "OPTIONS":
            sig_u = signal.underlying.upper()
            if any(
                p.instrument_type.upper() == "OPTIONS"
                and p.underlying.upper() == sig_u
                and self._pos_direction(p) == sig_dir
                for p in open_positions
            ):
                return RiskDecision(False, f"OPTION_DUPLICATE_LOCK:{sig_u}:{sig_dir}")

        streak = self._strategy_loss_streak.get(signal.strategy_id, 0)
        if self.max_strategy_loss_streak > 0 and streak >= self.max_strategy_loss_streak:
            return RiskDecision(False, f"STRATEGY_LOSS_STREAK_LOCK:{streak}")

        if self.max_open_positions > 0 and len(open_positions) >= self.max_open_positions:
            return RiskDecision(False, f"MAX_OPEN_POSITIONS:{self.max_open_positions}")

        if self.max_desk_same_direction > 0:
            same_dir_count = sum(1 for p in open_positions if self._pos_direction(p) == sig_dir)
            if same_dir_count >= self.max_desk_same_direction:
                return RiskDecision(False, f"MAX_DESK_SAME_DIR:{sig_dir}:{self.max_desk_same_direction}")

        cluster = UNDERLYING_CLUSTER.get(signal.underlying.upper(), "")
        cluster_cap = CLUSTER_SAME_DIR_CAPS.get(cluster, 0) if (cluster and self.enforce_cluster_caps) else 0
        if cluster and cluster_cap > 0:
            cluster_same_dir = sum(
                1
                for p in open_positions
                if UNDERLYING_CLUSTER.get(p.underlying.upper(), "") == cluster
                and self._pos_direction(p) == sig_dir
            )
            if cluster_same_dir >= cluster_cap:
                return RiskDecision(False, f"CLUSTER_SAME_DIR_CAP:{cluster}:{sig_dir}:{cluster_cap}")
        return None

    @staticmethod
    def _check_microstructure_gates(
        signal: Signal,
        *,
        spread_bps: float | None,
        require_spread: bool,
        top_book_qty: int | None,
        require_depth: bool,
    ) -> RiskDecision | None:
        if signal.exit_plan and signal.exit_plan.max_spread_bps:
            if spread_bps is None:
                if require_spread:
                    return RiskDecision(False, "MISSING_SPREAD_QUOTE")
            elif spread_bps > signal.exit_plan.max_spread_bps:
                return RiskDecision(False, f"SPREAD_TOO_WIDE:{spread_bps:.1f}bps")

        if signal.exit_plan and signal.exit_plan.min_top_book_qty and signal.exit_plan.min_top_book_qty > 0:
            if top_book_qty is None:
                if require_depth:
                    return RiskDecision(False, "MISSING_L2_DEPTH")
            elif top_book_qty < signal.exit_plan.min_top_book_qty:
                return RiskDecision(
                    False,
                    f"L2_DEPTH_TOO_THIN:{top_book_qty}<{signal.exit_plan.min_top_book_qty}",
                )
        return None

    def _check_margin_and_risk_caps(
        self,
        signal: Signal,
        *,
        open_positions: list[Position],
        contract_value: float,
        initial_margin_pct: float,
        maintenance_margin_pct: float,
    ) -> RiskDecision | None:
        used_margin = sum(
            self.estimate_margin_inr(
                price=p.entry_price,
                qty=p.qty,
                contract_value=p.contract_value,
                instrument_type=p.instrument_type,
                initial_margin_pct=p.initial_margin_pct,
                maintenance_margin_pct=p.maintenance_margin_pct,
                sl_pct=float(p.exit_plan.sl_pct) if p.exit_plan is not None else 0.0,
                side=p.side,
            )
            for p in open_positions
        )
        sig_sl_pct = float(signal.exit_plan.sl_pct) if signal.exit_plan is not None else 0.0
        raw_sw = signal.meta.get("spread_width_inr")
        try:
            spread_width_inr = float(raw_sw) if raw_sw else None
        except (TypeError, ValueError):
            spread_width_inr = None
        if signal.instrument_type.upper() == "OPTIONS" and signal.side.upper() == "SELL":
            if spread_width_inr is None or not math.isfinite(spread_width_inr) or spread_width_inr <= 0.0:
                return RiskDecision(False, "NAKED_SHORT_OPTION_BLOCKED")
        new_margin = self.estimate_margin_inr(
            price=signal.ref_price,
            qty=signal.qty,
            contract_value=contract_value,
            instrument_type=signal.instrument_type,
            initial_margin_pct=initial_margin_pct,
            maintenance_margin_pct=maintenance_margin_pct,
            sl_pct=sig_sl_pct,
            side=signal.side,
            spread_width_inr=spread_width_inr,
        )
        if not (math.isfinite(used_margin) and math.isfinite(new_margin)):
            return RiskDecision(False, "NON_FINITE_MARGIN")
        if (used_margin + new_margin) > self.usable_capital:
            return RiskDecision(False, "MAX_CAPITAL_UTILIZATION")

        open_risk = sum(self.position_risk_at_stop_inr(p) for p in open_positions)
        new_risk = self.signal_risk_at_stop_inr(signal, contract_value)
        if not (math.isfinite(open_risk) and math.isfinite(new_risk)):
            return RiskDecision(False, "NON_FINITE_RISK")
        if self.max_open_risk_pct_of_daily_sl > 0.0 and (open_risk + new_risk) > self.open_risk_cap_inr:
            return RiskDecision(False, "MAX_OPEN_RISK_CAP")
        return None

    def evaluate(
        self,
        signal: Signal,
        *,
        open_positions: list[Position],
        contract_value: float = 1.0,
        initial_margin_pct: float = 0.0,
        maintenance_margin_pct: float = 0.0,
        last_feed_ts_ms: int | None = None,
        now_ts_ms: int | None = None,
        spread_bps: float | None = None,
        require_spread: bool = False,
        top_book_qty: int | None = None,
        require_depth: bool = False,
    ) -> RiskDecision:
        for decision in (
            self._check_basic_signal_and_desk_state(
                signal,
                open_positions=open_positions,
                contract_value=contract_value,
                last_feed_ts_ms=last_feed_ts_ms,
                now_ts_ms=now_ts_ms,
                spread_bps=spread_bps,
            ),
            self._check_concentration_and_locks(signal, open_positions),
            self._check_microstructure_gates(
                signal,
                spread_bps=spread_bps,
                require_spread=require_spread,
                top_book_qty=top_book_qty,
                require_depth=require_depth,
            ),
            self._check_margin_and_risk_caps(
                signal,
                open_positions=open_positions,
                contract_value=contract_value,
                initial_margin_pct=initial_margin_pct,
                maintenance_margin_pct=maintenance_margin_pct,
            ),
        ):
            if decision is not None:
                return decision
        return RiskDecision(True, "OK")

    def snapshot(self, open_positions: list[Position]) -> dict[str, object]:
        unrealized = sum(p.unrealized_pnl + p.funding_accrued for p in open_positions)
        used_margin = 0.0
        fut_notional = 0.0
        fut_margin = 0.0
        short_opt_notional = 0.0
        short_opt_est_margin = 0.0
        total_notional = 0.0
        for p in open_positions:
            p_notional = self.position_notional_inr(
                price=p.entry_price,
                qty=p.qty,
                contract_value=p.contract_value,
            )
            p_margin = self.estimate_margin_inr(
                price=p.entry_price,
                qty=p.qty,
                contract_value=p.contract_value,
                instrument_type=p.instrument_type,
                initial_margin_pct=p.initial_margin_pct,
                maintenance_margin_pct=p.maintenance_margin_pct,
                sl_pct=float(p.exit_plan.sl_pct) if p.exit_plan is not None else 0.0,
                side=p.side,
            )
            used_margin += p_margin
            total_notional += p_notional
            if p.instrument_type.upper() != "OPTIONS":
                fut_notional += p_notional
                fut_margin += p_margin
            elif p.side.upper() == "SELL":
                short_opt_notional += p_notional
                short_opt_est_margin += p_margin
        open_risk = sum(self.position_risk_at_stop_inr(p) for p in open_positions)
        open_reward = sum(self.position_reward_at_target_inr(p) for p in open_positions)
        eff_lev = round(total_notional / max(self.rolling_capital, 1.0), 2)
        max_lev_mult = round(1.0 / max(self.default_leverage_margin_pct, 0.01), 1)
        active_lev_mult = round(fut_notional / fut_margin, 1) if fut_margin > 0.0 else max_lev_mult
        portfolio_rr = round(open_reward / open_risk, 2) if open_risk > 0.0 else 0.0
        return {
            "initial_capital": round(self.initial_capital, 2),
            "rolling_capital": round(self.rolling_capital, 2),
            "usable_capital": round(self.usable_capital, 2),
            "used_margin": round(used_margin, 2),
            "free_usable_margin": round(max(0.0, self.usable_capital - used_margin), 2),
            "util_pct": round((used_margin / max(self.usable_capital, 1.0)) * 100.0, 2),
            "total_notional_inr": round(total_notional, 2),
            "effective_leverage": eff_lev,
            "leverage_multiple": active_lev_mult,
            "max_leverage_multiple": max_lev_mult,
            "daily_loss_limit_inr": self.daily_loss_limit_inr,
            "open_risk_at_stop_inr": round(open_risk, 2),
            "open_risk_cap_inr": self.open_risk_cap_inr,
            "open_risk_util_pct": (
                round((open_risk / max(self.open_risk_cap_inr, 1.0)) * 100.0, 1)
                if self.open_risk_cap_inr > 0.0
                else 0.0
            ),
            "open_reward_at_target_inr": round(open_reward, 2),
            "portfolio_rr": portfolio_rr,
            "daily_realized_pnl": round(self._daily_realized_pnl, 2),
            "unrealized_pnl": round(unrealized, 2),
            "daily_total_pnl": round(self._daily_realized_pnl + unrealized, 2),
            "cumulative_realized_pnl": round(self._cumulative_realized_pnl, 2),
            "halted": self.halted,
            "halt_reason": self.halt_reason,
            "paused_underlyings": sorted(self.paused_underlyings),
            "locked_strategies": self.locked_strategies(self.max_strategy_loss_streak),
            "active_utc_day": self._active_utc_day,
            "short_option_notional_inr": round(short_opt_notional, 2),
            "short_option_est_margin_inr": round(short_opt_est_margin, 2),
        }
