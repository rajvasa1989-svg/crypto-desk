"""Layer 4: Crash-hydrated PositionBook supporting 24/7 Long/Short Futures & Options."""

from __future__ import annotations

import json
import math
import re
import uuid
from datetime import UTC, datetime
from typing import Any

import msgspec

from config import (
    DEFAULT_FUTURES_MIN_MARGIN_PCT,
    DEFAULT_MAINTENANCE_MARGIN_PCT,
    DEFAULT_USD_INR_RATE,
)
from core.models import ContractSpec, ExitPlan, Order, Position, Signal, Trade
from core.store import DeskStore
from core.utils import compute_isolated_margin_pct
from execution.paper_broker import (
    compute_funding_payment_inr,
    compute_liquidation_price,
    compute_vda_tds_inr,
)

_OPT_SYMBOL_RE = re.compile(r"(?:^|:)([CP])-([A-Z0-9]+)-([0-9]+(?:\.[0-9]+)?)-(\d{6})$")
DEFAULT_OPTION_MAX_HOLD_MIN = 1440.0


def parse_option_contract_parts(instrument_key: str) -> tuple[str, str, float, int] | None:
    """Parse Delta option key like 'DELTA_INDIA:C-BTC-95000-280326' -> (opt_type, underlying, strike, expiry_ts_ms)."""
    m = _OPT_SYMBOL_RE.search(str(instrument_key or "").upper().strip())
    if not m:
        return None
    opt_type, underlying, strike_s, ddmmyy = m.groups()
    try:
        strike = float(strike_s)
        day = int(ddmmyy[0:2])
        month = int(ddmmyy[2:4])
        year = 2000 + int(ddmmyy[4:6])
        # Delta India options settle at 12:00 UTC on expiry date
        exp_ts_ms = int(datetime(year, month, day, 12, 0, 0, tzinfo=UTC).timestamp() * 1000)
    except (ValueError, OverflowError):
        return None
    return opt_type, underlying, strike, exp_ts_ms


class PositionBook:
    """Manages open positions, per-strategy SL/Target/Trail/TimeStop, funding accrual, and SQLite persistence."""

    def __init__(
        self,
        store: DeskStore,
        *,
        usd_inr_rate: float = DEFAULT_USD_INR_RATE,
        default_leverage_margin_pct: float = DEFAULT_FUTURES_MIN_MARGIN_PCT,
        maintenance_margin_pct: float = DEFAULT_MAINTENANCE_MARGIN_PCT,
    ) -> None:
        self.store = store
        self.usd_inr_rate = float(usd_inr_rate)
        self.default_leverage_margin_pct = float(default_leverage_margin_pct)
        self.maintenance_margin_pct = float(maintenance_margin_pct)
        self._annual_vda_turnover_inr: float = 0.0
        self._positions: dict[str, Position] = {}
        self._entry_charges: dict[str, float] = {}
        self._entry_slippage_bps: dict[str, float] = {}
        self._last_db_flush_ms: dict[str, int] = {}
        self.hydrate()

    def hydrate(self) -> int:
        """Reload open positions from SQLite WAL on process restart."""
        rows = self.store.query("SELECT * FROM positions")
        self._positions.clear()
        self._entry_charges.clear()
        self._entry_slippage_bps.clear()
        for r in rows:
            ep: ExitPlan | None = None
            raw_ep = str(r.get("exit_plan_json") or "")
            if raw_ep:
                try:
                    ep = msgspec.json.decode(raw_ep.encode("utf-8"), type=ExitPlan)
                except Exception:
                    ep = None
            raw_im = float(r.get("initial_margin_pct") or 0.0)
            raw_mm = float(r.get("maintenance_margin_pct") or 0.0)
            eff_im = (
                raw_im
                if raw_im > 0.0
                else compute_isolated_margin_pct(
                    instrument_type=str(r.get("instrument_type") or "FUTURES"),
                    sl_pct=float(ep.sl_pct) if ep is not None else 0.0,
                    min_margin_pct=self.default_leverage_margin_pct,
                )
            )
            eff_mm = max(self.maintenance_margin_pct, raw_mm)
            pos = Position(
                position_id=str(r["position_id"]),
                instrument_key=str(r["instrument_key"]),
                side=str(r["side"]),
                qty=int(r["qty"]),
                entry_price=float(r["entry_price"]),
                opened_ts_ms=int(r["opened_ts_ms"]),
                last_price=float(r["last_price"]),
                stop_price=float(r["stop_price"]) if r["stop_price"] is not None else None,
                target_price=float(r["target_price"]) if r["target_price"] is not None else None,
                unrealized_pnl=float(r["unrealized_pnl"]),
                strategy_id=str(r.get("strategy_id") or ""),
                underlying=str(r.get("underlying") or ""),
                direction=str(r.get("direction") or ""),
                instrument_type=str(r.get("instrument_type") or "FUTURES"),
                contract_value=float(r.get("contract_value") or 1.0),
                high_water_price=float(r.get("high_water_price") or r["entry_price"]),
                low_water_price=float(r.get("low_water_price") or r["entry_price"]),
                trail_active=bool(r.get("trail_active")),
                funding_accrued=float(r.get("funding_accrued") or 0.0),
                initial_risk_inr=float(r.get("initial_risk_inr") or 0.0),
                initial_margin_pct=eff_im,
                maintenance_margin_pct=eff_mm,
                entry_order_id=str(r.get("entry_order_id") or ""),
                entry_context_json=str(r.get("entry_context_json") or ""),
                exit_plan=ep,
                partial_taken=bool(r.get("partial_taken")),
            )
            self._positions[pos.position_id] = pos
            self._entry_charges[pos.position_id] = float(r.get("entry_charges") or 0.0)
            self._entry_slippage_bps[pos.position_id] = float(r.get("entry_slippage_bps") or 0.0)
        return len(self._positions)

    def all_positions(self) -> list[Position]:
        return list(self._positions.values())

    def remaining_entry_charges(self, position_id: str) -> float:
        return self._entry_charges.get(position_id, 0.0)

    def has_open_for_strategy(self, strategy_id: str) -> bool:
        return any(p.strategy_id == strategy_id for p in self._positions.values())

    @staticmethod
    def entry_key(sig: Signal) -> str:
        """Share the durable candle key across daemon, replay and direct book entry."""
        if sig.strategy_id and sig.ts_ms > 0:
            return f"{sig.strategy_id}:{int(sig.ts_ms)}:{sig.side.upper()}"
        return f"signal:{sig.signal_id}" if sig.signal_id else ""

    def open_position(
        self,
        signal: Signal,
        order: Order,
        *,
        spec: ContractSpec | None = None,
        entry_context: dict[str, Any] | None = None,
        idempotency_key: str = "",
    ) -> Position:
        """Open and persist a new paper position with its per-strategy ExitPlan."""
        entry_px = order.price
        side = order.side.upper()
        ep = signal.exit_plan
        stop_px: float | None = None
        target_px: float | None = None
        if ep is not None:
            if side == "BUY":
                stop_px = round(entry_px * (1.0 - ep.sl_pct), 6)
                target_px = round(entry_px * (1.0 + ep.target_pct), 6)
            else:
                stop_px = round(entry_px * (1.0 + ep.sl_pct), 6)
                target_px = round(entry_px * (1.0 - ep.target_pct), 6)

        if spec is None or float(spec.contract_value) <= 0.0:
            raise ValueError(
                f"Missing or invalid ContractSpec for {order.instrument_key}; "
                "cannot open position without verified contract_value"
            )
        cv = float(spec.contract_value)
        eff_mm_pct = max(
            self.maintenance_margin_pct,
            spec.maintenance_margin_pct if spec is not None else 0.0,
        )
        eff_im_pct = compute_isolated_margin_pct(
            instrument_type=signal.instrument_type,
            sl_pct=float(ep.sl_pct) if ep is not None else 0.0,
            initial_margin_pct=spec.initial_margin_pct if spec is not None else 0.0,
            maintenance_margin_pct=eff_mm_pct,
            min_margin_pct=self.default_leverage_margin_pct,
        )
        if signal.instrument_type.upper() == "OPTIONS" and side == "SELL":
            notional_inr = max(1e-9, entry_px * order.qty * cv * self.usd_inr_rate)
            raw_sw = signal.meta.get("spread_width_inr")
            try:
                sw_inr = float(raw_sw) if raw_sw else 0.0
            except (TypeError, ValueError):
                sw_inr = 0.0
            eff_im_pct = max(1.0, sw_inr / notional_inr) if sw_inr > 0.0 else 2.5
        init_risk_inr = (
            round(abs(entry_px - stop_px) * order.qty * cv * self.usd_inr_rate, 2)
            if (stop_px is not None and entry_px > 0.0 and order.qty > 0)
            else 0.0
        )
        ctx_json = json.dumps(entry_context, separators=(",", ":")) if entry_context else ""
        pos = Position(
            position_id=f"pos_{uuid.uuid4().hex[:12]}",
            instrument_key=order.instrument_key,
            side=side,
            qty=order.qty,
            entry_price=entry_px,
            opened_ts_ms=order.ts_ms,
            last_price=entry_px,
            stop_price=stop_px,
            target_price=target_px,
            unrealized_pnl=0.0,
            strategy_id=signal.strategy_id,
            underlying=signal.underlying.upper(),
            direction=signal.direction.upper() or ("BULL" if side == "BUY" else "BEAR"),
            instrument_type=signal.instrument_type.upper(),
            contract_value=cv,
            high_water_price=entry_px,
            low_water_price=entry_px,
            trail_active=False,
            funding_accrued=0.0,
            initial_risk_inr=init_risk_inr,
            initial_margin_pct=eff_im_pct,
            maintenance_margin_pct=eff_mm_pct,
            entry_order_id=order.order_id,
            entry_context_json=ctx_json,
            exit_plan=ep,
        )
        idempotency_key = idempotency_key.strip() or self.entry_key(signal)
        if not idempotency_key:
            raise ValueError("Cannot persist an entry without a candle key or signal ID")
        ep_json = msgspec.json.encode(ep).decode("utf-8") if ep is not None else ""
        with self.store._lock:
            with self.store.connect() as conn:
                conn.execute(
                    """
                    INSERT INTO orders (
                        order_id, signal_id, instrument_key, side, qty, price,
                        charges, status, ts_ms, ref_price, slippage_bps, idempotency_key
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        order.order_id,
                        order.signal_id,
                        order.instrument_key,
                        order.side,
                        order.qty,
                        order.price,
                        order.charges,
                        order.status,
                        order.ts_ms,
                        order.ref_price,
                        order.slippage_bps,
                        idempotency_key,
                    ),
                )
                conn.execute(
                    """
                    INSERT INTO positions (
                        position_id, instrument_key, side, qty, entry_price, opened_ts_ms,
                        last_price, stop_price, target_price, unrealized_pnl, strategy_id,
                        underlying, direction, instrument_type, contract_value,
                        high_water_price, low_water_price, trail_active, funding_accrued,
                        initial_risk_inr, initial_margin_pct, maintenance_margin_pct,
                        entry_order_id, entry_context_json, exit_plan_json,
                        entry_charges, entry_slippage_bps
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        pos.position_id,
                        pos.instrument_key,
                        pos.side,
                        pos.qty,
                        pos.entry_price,
                        pos.opened_ts_ms,
                        pos.last_price,
                        pos.stop_price,
                        pos.target_price,
                        pos.unrealized_pnl,
                        pos.strategy_id,
                        pos.underlying,
                        pos.direction,
                        pos.instrument_type,
                        pos.contract_value,
                        pos.high_water_price,
                        pos.low_water_price,
                        int(pos.trail_active),
                        pos.funding_accrued,
                        pos.initial_risk_inr,
                        pos.initial_margin_pct,
                        pos.maintenance_margin_pct,
                        pos.entry_order_id,
                        pos.entry_context_json,
                        ep_json,
                        order.charges,
                        order.slippage_bps,
                    ),
                )
            # Publish only committed fills. Rejected concurrent inserts never enter memory.
            self._entry_charges[pos.position_id] = order.charges
            self._entry_slippage_bps[pos.position_id] = order.slippage_bps
            self._positions[pos.position_id] = pos
        return pos

    def _compute_gross_pnl_inr(self, pos: Position, price: float) -> float:
        diff = (price - pos.entry_price) if pos.side == "BUY" else (pos.entry_price - price)
        return diff * pos.qty * pos.contract_value * self.usd_inr_rate

    def apply_funding_settlement(self, instrument_key: str, funding_rate: float) -> float:
        """Apply an 8-hour funding rate settlement to open FUTURES positions on instrument_key."""
        total_delta = 0.0
        for pos in self._positions.values():
            if pos.instrument_key != instrument_key or pos.instrument_type != "FUTURES":
                continue
            ref_px = pos.last_price if pos.last_price > 0.0 else pos.entry_price
            notional_inr = ref_px * pos.qty * pos.contract_value * self.usd_inr_rate
            delta = compute_funding_payment_inr(notional_inr=notional_inr, side=pos.side, funding_rate=funding_rate)
            pos.funding_accrued = round(pos.funding_accrued + delta, 4)
            total_delta += delta
            self.store.execute(
                "UPDATE positions SET funding_accrued = ? WHERE position_id = ?",
                (pos.funding_accrued, pos.position_id),
            )
        return round(total_delta, 4)

    @staticmethod
    def _advance_stop(pos: Position, candidate: float, is_buy: bool) -> None:
        if pos.stop_price is None or (candidate > pos.stop_price if is_buy else candidate < pos.stop_price):
            pos.stop_price = candidate

    def mark_for_decision(self, pos: Position, ltp: float) -> None:
        """Refresh valuation and excursions without moving the stop before staged decisions."""
        if not math.isfinite(ltp) or ltp <= 0:
            return
        pos.last_price = ltp
        pos.unrealized_pnl = round(self._compute_gross_pnl_inr(pos, ltp), 4)
        is_buy = pos.side == "BUY"
        if is_buy:
            pos.high_water_price = max(pos.high_water_price, ltp)
            pos.low_water_price = ltp if pos.low_water_price <= 0.0 else min(pos.low_water_price, ltp)
        else:
            pos.high_water_price = ltp if pos.high_water_price <= 0.0 else min(pos.high_water_price, ltp)
            pos.low_water_price = max(pos.low_water_price, ltp)

    @staticmethod
    def _advance_plan_stops(pos: Position) -> None:
        is_buy = pos.side == "BUY"
        ep = pos.exit_plan
        if ep is None or pos.entry_price <= 0.0:
            return
        mfe_pct = (
            (pos.high_water_price - pos.entry_price) / pos.entry_price
            if is_buy
            else (pos.entry_price - pos.high_water_price) / pos.entry_price
        )
        if ep.sl_pct > 0.0:
            be_r = 1.20 if ep.auto_be_r is None else float(ep.auto_be_r)
            if be_r > 0.0 and mfe_pct >= (be_r * ep.sl_pct):
                fee_buf = 0.05 if pos.instrument_type.upper() == "OPTIONS" else 0.0015
                be_stop = round(pos.entry_price * (1.0 + fee_buf if is_buy else 1.0 - fee_buf), 6)
                PositionBook._advance_stop(pos, be_stop, is_buy)

        if ep.trail_activate_pct and ep.trail_step_pct and mfe_pct >= ep.trail_activate_pct:
            pos.trail_active = True
            eff_step = float(ep.trail_step_pct)
            if (
                pos.instrument_type.upper() == "FUTURES"
                and mfe_pct >= (1.5 * float(ep.trail_activate_pct))
            ):
                eff_step *= 0.65
            new_stop = round(
                pos.high_water_price * (1.0 - eff_step if is_buy else 1.0 + eff_step),
                6,
            )
            PositionBook._advance_stop(pos, new_stop, is_buy)

    def _evaluate_mtm_exit_reason(self, pos: Position, ltp: float, now_ts_ms: int) -> str:
        is_buy = pos.side == "BUY"
        ep = pos.exit_plan
        if pos.instrument_type.upper() == "FUTURES" and pos.entry_price > 0.0:
            eff_im = (
                pos.initial_margin_pct
                if pos.initial_margin_pct > 0.0
                else compute_isolated_margin_pct(
                    instrument_type=pos.instrument_type,
                    sl_pct=float(ep.sl_pct) if ep is not None else 0.0,
                    min_margin_pct=self.default_leverage_margin_pct,
                )
            )
            eff_mm = max(self.maintenance_margin_pct, pos.maintenance_margin_pct)
            liq_px = compute_liquidation_price(
                entry_price=pos.entry_price,
                side=pos.side,
                qty=pos.qty,
                contract_value=pos.contract_value,
                usd_inr_rate=self.usd_inr_rate,
                funding_accrued_inr=pos.funding_accrued,
                initial_margin_pct=eff_im,
                maintenance_margin_pct=eff_mm,
            )
            if liq_px > 0.0 and ((is_buy and ltp <= liq_px) or (not is_buy and ltp >= liq_px)):
                return "LIQUIDATION"
        if pos.stop_price is not None and (
            (is_buy and ltp <= pos.stop_price) or (not is_buy and ltp >= pos.stop_price)
        ):
            return "TRAIL_SL" if pos.trail_active else "STOP_LOSS"
        if pos.target_price is not None and (
            (is_buy and ltp >= pos.target_price) or (not is_buy and ltp <= pos.target_price)
        ):
            return "TARGET"
        if (
            not pos.partial_taken
            and pos.qty >= 2
            and ep is not None
            and ep.partial_tp_r is not None
            and ep.partial_tp_r > 0.0
            and ep.sl_pct > 0.0
            and pos.entry_price > 0.0
        ):
            cur_gain_pct = (
                (ltp - pos.entry_price) / pos.entry_price
                if is_buy
                else (pos.entry_price - ltp) / pos.entry_price
            )
            if cur_gain_pct >= (float(ep.partial_tp_r) * float(ep.sl_pct)):
                return "PARTIAL_TP"
        return self._evaluate_time_stop(pos, now_ts_ms)

    def mark_to_market(
        self,
        instrument_key: str,
        ltp: float,
        now_ts_ms: int,
    ) -> list[tuple[Position, str]]:
        """Update MTM, advance trailing stops, and return [(Position, exit_reason)] to close."""
        to_close: list[tuple[Position, str]] = []
        if not math.isfinite(ltp) or ltp <= 0.0:
            return to_close

        for pos in list(self._positions.values()):
            if pos.instrument_key != instrument_key:
                continue
            self.mark_for_decision(pos, ltp)

            prev_stop = pos.stop_price
            prev_trail = pos.trail_active
            self._advance_plan_stops(pos)
            reason = self._evaluate_mtm_exit_reason(pos, ltp, now_ts_ms)

            last_flush = self._last_db_flush_ms.get(pos.position_id, 0)
            must_flush = (
                bool(reason)
                or pos.stop_price != prev_stop
                or pos.trail_active != prev_trail
                or last_flush == 0
                or (now_ts_ms - last_flush) >= 2_500
            )
            if must_flush:
                self._last_db_flush_ms[pos.position_id] = now_ts_ms
                self.store.execute(
                    """
                    UPDATE positions
                    SET last_price = ?, stop_price = ?, unrealized_pnl = ?,
                        high_water_price = ?, low_water_price = ?, trail_active = ?
                    WHERE position_id = ?
                    """,
                    (
                        pos.last_price,
                        pos.stop_price,
                        pos.unrealized_pnl,
                        pos.high_water_price,
                        pos.low_water_price,
                        int(pos.trail_active),
                        pos.position_id,
                    ),
                )
            if reason:
                to_close.append((pos, reason))
        return to_close

    @staticmethod
    def _evaluate_time_stop(pos: Position, now_ts_ms: int) -> str:
        ep = pos.exit_plan
        is_opt = pos.instrument_type.upper() == "OPTIONS"
        if ep is None or not ep.max_hold_min or ep.max_hold_min <= 0:
            if not is_opt:
                return ""
            eff_max_hold = DEFAULT_OPTION_MAX_HOLD_MIN
        else:
            eff_max_hold = float(ep.max_hold_min)
        held_min = (now_ts_ms - pos.opened_ts_ms) / 60_000.0
        # Theta-aware option runner protection: give profitable trailing option winners +50% room
        if is_opt and pos.trail_active and pos.unrealized_pnl > 0.0:
            eff_max_hold *= 1.5
        if held_min >= eff_max_hold:
            return "TIME_STOP"
        return ""

    def check_option_expiries(
        self,
        now_ts_ms: int,
        spot_by_underlying: dict[str, float],
    ) -> list[tuple[Position, float, str]]:
        """Identify expired OPTIONS positions and compute intrinsic settlement price."""
        expired: list[tuple[Position, float, str]] = []
        for pos in list(self._positions.values()):
            if pos.instrument_type.upper() != "OPTIONS":
                continue
            parts = parse_option_contract_parts(pos.instrument_key)
            if parts is None:
                continue
            opt_type, underlying, strike, exp_ts_ms = parts
            if now_ts_ms < exp_ts_ms:
                continue
            spot = float(spot_by_underlying.get(underlying) or spot_by_underlying.get(pos.underlying.upper()) or 0.0)
            if spot > 0.0:
                intrinsic = max(0.0, spot - strike) if opt_type == "C" else max(0.0, strike - spot)
            else:
                intrinsic = 0.0
            expired.append((pos, round(intrinsic, 6), "OPTION_EXPIRY"))
        return expired

    @staticmethod
    def _excursions(pos: Position) -> tuple[float, float]:
        is_buy = pos.side == "BUY"
        mfe_pct = 0.0
        mae_pct = 0.0
        if pos.entry_price > 0.0:
            if is_buy:
                mfe_pct = max(0.0, ((pos.high_water_price - pos.entry_price) / pos.entry_price) * 100.0)
                lw = pos.low_water_price if pos.low_water_price > 0.0 else pos.entry_price
                mae_pct = max(0.0, ((pos.entry_price - lw) / pos.entry_price) * 100.0)
            else:
                hw = pos.high_water_price if pos.high_water_price > 0.0 else pos.entry_price
                mfe_pct = max(0.0, ((pos.entry_price - hw) / pos.entry_price) * 100.0)
                lw = pos.low_water_price if pos.low_water_price > 0.0 else pos.entry_price
                mae_pct = max(0.0, ((lw - pos.entry_price) / pos.entry_price) * 100.0)
        return mfe_pct, mae_pct

    def partial_close_position(
        self,
        position_id: str,
        exit_order: Order,
        exit_reason: str = "PARTIAL_TP",
        *,
        exit_context: dict[str, Any] | None = None,
    ) -> Trade | None:
        """Scale out part of a position atomically and shift remaining runner stop to breakeven."""
        pos = self._positions.get(position_id)
        if pos is None or pos.partial_taken or pos.qty < 2:
            return None
        close_qty = max(1, min(pos.qty - 1, int(exit_order.qty)))
        rem_qty = pos.qty - close_qty
        frac = close_qty / float(pos.qty)
        entry_charges = self._entry_charges.get(position_id, 0.0)
        alloc_entry_charges = round(entry_charges * frac, 4)
        rem_entry_charges = round(max(0.0, entry_charges - alloc_entry_charges), 4)
        entry_slip = self._entry_slippage_bps.get(position_id, 0.0)

        diff = (exit_order.price - pos.entry_price) if pos.side == "BUY" else (pos.entry_price - exit_order.price)
        gross_pnl = round(diff * close_qty * pos.contract_value * self.usd_inr_rate, 4)
        total_charges = round(alloc_entry_charges + exit_order.charges, 4)
        alloc_funding = round(pos.funding_accrued * frac, 4)
        rem_funding = round(pos.funding_accrued - alloc_funding, 4)
        net_pnl = round(gross_pnl - total_charges + alloc_funding, 4)
        avg_slip = round((entry_slip + exit_order.slippage_bps) / 2.0, 3)
        alloc_risk = round(pos.initial_risk_inr * frac, 2)
        r_mult = round(net_pnl / alloc_risk, 3) if alloc_risk > 0.0 else 0.0

        is_buy = pos.side == "BUY"
        fee_buf = 0.05 if pos.instrument_type.upper() == "OPTIONS" else 0.0015
        new_stop = (
            round(pos.entry_price * (1.0 + fee_buf), 6)
            if is_buy
            else round(pos.entry_price * (1.0 - fee_buf), 6)
        )
        if pos.stop_price is not None:
            new_stop = max(pos.stop_price, new_stop) if is_buy else min(pos.stop_price, new_stop)

        mfe_pct, mae_pct = self._excursions(pos)
        ex_ctx = {
            **(exit_context or {}),
            "partial_close": True,
            "closed_qty": close_qty,
            "remaining_qty": rem_qty,
            "runner_stop": new_stop,
        }
        trade = Trade(
            trade_id=f"trd_{uuid.uuid4().hex[:12]}",
            instrument_key=pos.instrument_key,
            side=pos.side,
            qty=close_qty,
            entry_price=pos.entry_price,
            exit_price=exit_order.price,
            gross_pnl=gross_pnl,
            charges=total_charges,
            net_pnl=net_pnl,
            exit_reason=exit_reason,
            opened_ts_ms=pos.opened_ts_ms,
            closed_ts_ms=exit_order.ts_ms,
            strategy_id=pos.strategy_id,
            underlying=pos.underlying,
            instrument_type=pos.instrument_type,
            slippage_bps=avg_slip,
            funding_paid=round(-alloc_funding, 4),
            mfe_pct=round(mfe_pct, 3),
            mae_pct=round(mae_pct, 3),
            r_multiple=r_mult,
            trail_activated=pos.trail_active,
            position_id=f"{pos.position_id}:partial",
            entry_order_id=pos.entry_order_id,
            exit_order_id=exit_order.order_id,
            entry_context_json=pos.entry_context_json,
            exit_context_json=json.dumps(ex_ctx, separators=(",", ":")),
        )
        rem_pnl = round(pos.unrealized_pnl * rem_qty / pos.qty, 4)
        new_rem_risk = round(max(0.0, pos.initial_risk_inr - alloc_risk), 2)
        with self.store._lock, self.store.connect() as conn:
            updated = conn.execute(
                """
                UPDATE positions
                SET qty = ?, unrealized_pnl = ?, stop_price = ?, funding_accrued = ?, initial_risk_inr = ?,
                    entry_charges = ?, partial_taken = 1
                WHERE position_id = ? AND partial_taken = 0
                """,
                (rem_qty, rem_pnl, new_stop, rem_funding, new_rem_risk, rem_entry_charges, position_id),
            ).rowcount
            if updated == 0:
                return None
            conn.execute(
                """
                INSERT INTO orders (
                    order_id, signal_id, instrument_key, side, qty, price,
                    charges, status, ts_ms, ref_price, slippage_bps, idempotency_key
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    exit_order.order_id,
                    exit_order.signal_id,
                    exit_order.instrument_key,
                    exit_order.side,
                    close_qty,
                    exit_order.price,
                    exit_order.charges,
                    exit_order.status,
                    exit_order.ts_ms,
                    exit_order.ref_price,
                    exit_order.slippage_bps,
                    f"partial:{position_id}",
                ),
            )
            conn.execute(
                """
                INSERT INTO trades (
                    trade_id, instrument_key, side, qty, entry_price, exit_price,
                    gross_pnl, charges, net_pnl, exit_reason, opened_ts_ms, closed_ts_ms,
                    strategy_id, underlying, instrument_type, slippage_bps, funding_paid,
                    mfe_pct, mae_pct, r_multiple, trail_activated,
                    position_id, entry_order_id, exit_order_id,
                    entry_context_json, exit_context_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    trade.trade_id,
                    trade.instrument_key,
                    trade.side,
                    trade.qty,
                    trade.entry_price,
                    trade.exit_price,
                    trade.gross_pnl,
                    trade.charges,
                    trade.net_pnl,
                    trade.exit_reason,
                    trade.opened_ts_ms,
                    trade.closed_ts_ms,
                    trade.strategy_id,
                    trade.underlying,
                    trade.instrument_type,
                    trade.slippage_bps,
                    trade.funding_paid,
                    trade.mfe_pct,
                    trade.mae_pct,
                    trade.r_multiple,
                    int(trade.trail_activated),
                    trade.position_id,
                    trade.entry_order_id,
                    trade.exit_order_id,
                    trade.entry_context_json,
                    trade.exit_context_json,
                ),
            )
        pos.qty = rem_qty
        pos.unrealized_pnl = rem_pnl
        pos.stop_price = new_stop
        pos.funding_accrued = rem_funding
        pos.initial_risk_inr = new_rem_risk
        pos.partial_taken = True
        self._entry_charges[position_id] = rem_entry_charges
        return trade

    def check_time_stops(self, now_ts_ms: int) -> list[tuple[Position, str]]:
        """Evaluate TIME_STOP across all open positions even when ticks pause."""
        to_close: list[tuple[Position, str]] = []
        for pos in list(self._positions.values()):
            reason = self._evaluate_time_stop(pos, now_ts_ms)
            if reason:
                to_close.append((pos, reason))
        return to_close

    def close_position(
        self,
        position_id: str,
        exit_order: Order,
        exit_reason: str,
        *,
        exit_context: dict[str, Any] | None = None,
    ) -> Trade | None:
        """Close position atomically: commit SQLite first, then mutate in-memory state."""
        pos = self._positions.get(position_id)
        if pos is None:
            return None
        entry_charges = self._entry_charges.get(position_id, 0.0)
        entry_slip = self._entry_slippage_bps.get(position_id, 0.0)

        gross_pnl = round(self._compute_gross_pnl_inr(pos, exit_order.price), 4)
        total_charges = round(entry_charges + exit_order.charges, 4)
        funding_paid = round(-pos.funding_accrued, 4)  # positive means net funding cost
        net_pnl = round(gross_pnl - total_charges + pos.funding_accrued, 4)
        avg_slip = round((entry_slip + exit_order.slippage_bps) / 2.0, 3)

        mfe_pct, mae_pct = self._excursions(pos)

        exit_notional_inr = exit_order.price * pos.qty * pos.contract_value * self.usd_inr_rate
        vda_tds_stress_inr = compute_vda_tds_inr(
            notional_inr=exit_notional_inr,
            underlying=pos.underlying,
            cumulative_annual_turnover_inr=self._annual_vda_turnover_inr,
        )

        r_mult = round(net_pnl / pos.initial_risk_inr, 3) if pos.initial_risk_inr > 0.0 else 0.0
        ex_ctx = {
            **(exit_context or {}),
            "entry_slip_bps": entry_slip,
            "exit_slip_bps": exit_order.slippage_bps,
            "trail_activated": pos.trail_active,
            "high_water": pos.high_water_price,
            "low_water": pos.low_water_price,
            "initial_risk_inr": pos.initial_risk_inr,
            "vda_tds_stress_inr": vda_tds_stress_inr,
        }
        exit_ctx_json = json.dumps(ex_ctx, separators=(",", ":"))

        trade = Trade(
            trade_id=f"trd_{uuid.uuid4().hex[:12]}",
            instrument_key=pos.instrument_key,
            side=pos.side,
            qty=pos.qty,
            entry_price=pos.entry_price,
            exit_price=exit_order.price,
            gross_pnl=gross_pnl,
            charges=total_charges,
            net_pnl=net_pnl,
            exit_reason=exit_reason,
            opened_ts_ms=pos.opened_ts_ms,
            closed_ts_ms=exit_order.ts_ms,
            strategy_id=pos.strategy_id,
            underlying=pos.underlying,
            instrument_type=pos.instrument_type,
            slippage_bps=avg_slip,
            funding_paid=funding_paid,
            mfe_pct=round(mfe_pct, 3),
            mae_pct=round(mae_pct, 3),
            r_multiple=r_mult,
            trail_activated=pos.trail_active,
            position_id=pos.position_id,
            entry_order_id=pos.entry_order_id,
            exit_order_id=exit_order.order_id,
            entry_context_json=pos.entry_context_json,
            exit_context_json=exit_ctx_json,
        )
        with self.store._lock, self.store.connect() as conn:
            deleted = conn.execute("DELETE FROM positions WHERE position_id = ?", (position_id,)).rowcount
            if deleted == 0:
                self._positions.pop(position_id, None)
                self._entry_charges.pop(position_id, None)
                self._entry_slippage_bps.pop(position_id, None)
                self._last_db_flush_ms.pop(position_id, None)
                return None
            conn.execute(
                """
                INSERT INTO orders (
                    order_id, signal_id, instrument_key, side, qty, price,
                    charges, status, ts_ms, ref_price, slippage_bps, idempotency_key
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    exit_order.order_id,
                    exit_order.signal_id,
                    exit_order.instrument_key,
                    exit_order.side,
                    exit_order.qty,
                    exit_order.price,
                    exit_order.charges,
                    exit_order.status,
                    exit_order.ts_ms,
                    exit_order.ref_price,
                    exit_order.slippage_bps,
                    f"exit:{position_id}",
                ),
            )
            conn.execute(
                """
                INSERT INTO trades (
                    trade_id, instrument_key, side, qty, entry_price, exit_price,
                    gross_pnl, charges, net_pnl, exit_reason, opened_ts_ms, closed_ts_ms,
                    strategy_id, underlying, instrument_type, slippage_bps, funding_paid,
                    mfe_pct, mae_pct, r_multiple, trail_activated,
                    position_id, entry_order_id, exit_order_id,
                    entry_context_json, exit_context_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    trade.trade_id,
                    trade.instrument_key,
                    trade.side,
                    trade.qty,
                    trade.entry_price,
                    trade.exit_price,
                    trade.gross_pnl,
                    trade.charges,
                    trade.net_pnl,
                    trade.exit_reason,
                    trade.opened_ts_ms,
                    trade.closed_ts_ms,
                    trade.strategy_id,
                    trade.underlying,
                    trade.instrument_type,
                    trade.slippage_bps,
                    trade.funding_paid,
                    trade.mfe_pct,
                    trade.mae_pct,
                    trade.r_multiple,
                    int(trade.trail_activated),
                    trade.position_id,
                    trade.entry_order_id,
                    trade.exit_order_id,
                    trade.entry_context_json,
                    trade.exit_context_json,
                ),
            )

        self._positions.pop(position_id, None)
        self._entry_charges.pop(position_id, None)
        self._entry_slippage_bps.pop(position_id, None)
        self._last_db_flush_ms.pop(position_id, None)
        if pos.underlying.upper().strip() in {"BTC", "ETH", "SOL", "XRP", "DOGE", "ZEC", "LTC", "AAVE"}:
            self._annual_vda_turnover_inr += exit_notional_inr
        return trade

    def update_position_stops(
        self,
        position_id: str,
        *,
        stop_price: float | None = None,
        target_price: float | None = None,
        trail_active: bool | None = None,
    ) -> bool:
        """Persist monotonic stop/target/trail updates from staged trade management."""
        pos = self._positions.get(position_id)
        if pos is None:
            return False
        changed = False
        tighter = not pos.stop_price or (
            stop_price is not None and (
                stop_price > pos.stop_price if pos.side.upper() == "BUY" else stop_price < pos.stop_price
            )
        )
        if tighter and stop_price is not None and stop_price > 0.0:
            pos.stop_price = round(float(stop_price), 6)
            changed = True
        if target_price is not None and target_price > 0.0 and target_price != pos.target_price:
            pos.target_price = round(float(target_price), 6)
            changed = True
        if trail_active and not pos.trail_active:
            pos.trail_active = bool(trail_active)
            changed = True
        if not changed:
            return False
        self.store.execute(
            "UPDATE positions SET stop_price = ?, target_price = ?, trail_active = ? WHERE position_id = ?",
            (pos.stop_price, pos.target_price, int(pos.trail_active), position_id),
        )
        return True

    def to_dicts(self) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for p in self._positions.values():
            ep = p.exit_plan
            init_sl: float | None = p.stop_price
            if ep is not None and ep.sl_pct > 0.0 and p.entry_price > 0.0:
                init_sl = (
                    round(p.entry_price * (1.0 - ep.sl_pct), 6)
                    if p.side == "BUY"
                    else round(p.entry_price * (1.0 + ep.sl_pct), 6)
                )
            liq_px: float | None = None
            liq_dist_pct: float | None = None
            eff_im = (
                p.initial_margin_pct
                if p.initial_margin_pct > 0.0
                else compute_isolated_margin_pct(
                    instrument_type=p.instrument_type,
                    sl_pct=float(ep.sl_pct) if ep is not None else 0.0,
                    min_margin_pct=self.default_leverage_margin_pct,
                )
            )
            eff_mm = max(self.maintenance_margin_pct, p.maintenance_margin_pct)
            lev_x = 1.0 if p.instrument_type.upper() == "OPTIONS" else round(1.0 / max(eff_im, 0.01), 2)
            if p.instrument_type.upper() == "FUTURES" and p.entry_price > 0.0:
                liq_px = compute_liquidation_price(
                    entry_price=p.entry_price,
                    side=p.side,
                    qty=p.qty,
                    contract_value=p.contract_value,
                    usd_inr_rate=self.usd_inr_rate,
                    funding_accrued_inr=p.funding_accrued,
                    initial_margin_pct=eff_im,
                    maintenance_margin_pct=eff_mm,
                )
                ref_mark = p.last_price if p.last_price > 0.0 else p.entry_price
                if ref_mark > 0.0 and liq_px > 0.0:
                    dist = (ref_mark - liq_px) if p.side == "BUY" else (liq_px - ref_mark)
                    liq_dist_pct = round((dist / ref_mark) * 100.0, 2)
            out.append(
                {
                    "position_id": p.position_id,
                    "instrument_key": p.instrument_key,
                    "side": p.side,
                    "qty": p.qty,
                    "entry_price": p.entry_price,
                    "last_price": p.last_price,
                    "stop_price": p.stop_price,
                    "initial_stop_price": init_sl,
                    "target_price": p.target_price,
                    "liquidation_price": liq_px,
                    "liq_distance_pct": liq_dist_pct,
                    "high_water_price": p.high_water_price,
                    "contract_value": p.contract_value,
                    "initial_risk_inr": p.initial_risk_inr,
                    "initial_margin_pct": eff_im,
                    "maintenance_margin_pct": eff_mm,
                    "leverage_x": lev_x,
                    "entry_charges": self._entry_charges.get(p.position_id, 0.0),
                    "entry_slippage_bps": self._entry_slippage_bps.get(p.position_id, 0.0),
                    "partial_taken": p.partial_taken,
                    "unrealized_pnl": round(p.unrealized_pnl, 2),
                    "funding_accrued": round(p.funding_accrued, 2),
                    "strategy_id": p.strategy_id,
                    "underlying": p.underlying,
                    "direction": p.direction,
                    "instrument_type": p.instrument_type,
                    "trail_active": p.trail_active,
                    "sl_pct": ep.sl_pct if ep is not None else None,
                    "auto_be_r": (
                        1.20
                        if (ep is None or ep.auto_be_r is None)
                        else max(0.0, float(ep.auto_be_r))
                    ),
                    "trail_activate_pct": ep.trail_activate_pct if ep is not None else None,
                    "trail_step_pct": ep.trail_step_pct if ep is not None else None,
                    "opened_ts_ms": p.opened_ts_ms,
                }
            )
        return out


def apply_regime_profit_floor(
    *,
    side: str,
    entry_price: float,
    current_price: float,
    stop_price: float,
    initial_stop_price: float,
    peak_price: float,
    regime_name: str = "NORMAL",
    adx: float = 20.0,
    efficiency_ratio: float = 0.34,
    tick_size: float = 0.1,
    bid: float = 0.0,
    ask: float = 0.0,
    taker_fee_rate: float = 0.0005,
    typical_spread_bps: float = 6.0,
) -> float | None:
    """Compute a monotonic regime-aware profit-lock stop after +1R peak.

    Retains 40% of peak favorable move in strong trending expansion (ADX>=28, ER>=0.45),
    55% in chop/mean-reverting regimes, and 50% normally. Never loosens an existing stop
    and always preserves spread/tick cushion below live price.
    """
    if entry_price <= 0.0 or current_price <= 0.0:
        return None
    is_buy = side.upper() == "BUY"
    tick = max(float(tick_size), 1e-8)
    raw_init_sl = initial_stop_price if initial_stop_price > 0.0 else stop_price
    init_risk = abs(entry_price - raw_init_sl)
    if init_risk <= tick:
        return None

    eff_peak = (
        max(peak_price, current_price, entry_price)
        if is_buy
        else min(peak_price if peak_price > 0.0 else entry_price, current_price, entry_price)
    )
    peak_move = (eff_peak - entry_price) if is_buy else (entry_price - eff_peak)
    if peak_move < init_risk:
        return None

    reg = (regime_name or "NORMAL").upper()
    if reg == "TRENDING_EXPANSION" and adx >= 28.0 and efficiency_ratio >= 0.45:
        retain = 0.40
    elif reg == "CHOP_MEAN_REVERTING":
        retain = 0.55
    else:
        retain = 0.50

    fav_move = (current_price - entry_price) if is_buy else (entry_price - current_price)
    spread = max(0.0, ask - bid) if (bid > 0.0 and ask > 0.0) else 0.0
    cushion = max(2.0 * tick, init_risk * 0.15, 2.0 * spread)
    fee_buf = entry_price * (taker_fee_rate * 2.0 * 1.18 + max(2.0, typical_spread_bps) / 10_000.0 * 1.25)

    desired_off = min(fav_move - cushion, max(peak_move * retain, fee_buf))
    if desired_off < fee_buf:
        return None
    candidate = (entry_price + desired_off) if is_buy else (entry_price - desired_off)
    candidate = round(round(candidate / tick) * tick, 8)
    if is_buy:
        safe = min(candidate, round(round((current_price - 2.0 * tick) / tick) * tick, 8))
        return safe if safe > (stop_price + tick * 0.5) else None
    safe = max(candidate, round(round((current_price + 2.0 * tick) / tick) * tick, 8))
    return safe if (stop_price <= 0.0 or safe < (stop_price - tick * 0.5)) else None
