"""Independent rejected-signal experiments. No wallet, order routing or portfolio netting."""

from __future__ import annotations

import json
import math
from datetime import UTC, datetime
from typing import Any

import msgspec

from core.models import BookSnapshot, ContractSpec, Signal
from core.store import DeskStore
from execution.paper_broker import PaperBroker
from execution.position_book import PositionBook
from execution.risk_gate import RiskGate


class RejectedBook:
    def __init__(self, store: DeskStore, risk: RiskGate):
        self.store = store
        self.risk = risk
        self.broker = PaperBroker(usd_inr_rate=risk.usd_inr_rate)
        self.book = PositionBook(
            store, usd_inr_rate=risk.usd_inr_rate, default_leverage_margin_pct=risk.default_leverage_margin_pct
        )
        self.keys = {p.instrument_key for p in self.book.all_positions()}

    def enter(
        self,
        sig: Signal,
        spec: ContractSpec | None,
        reason: str,
        ts: int,
        book: BookSnapshot | None,
        spot: float | None,
        trend: str,
    ) -> bool:
        plan = sig.exit_plan
        if (
            not spec
            or not plan
            or sig.qty <= 0
            or not math.isfinite(sig.ref_price)
            or sig.ref_price <= 0
            or plan.sl_pct <= 0
            or plan.target_pct <= 0
            or spec.contract_value <= 0
        ):
            return False
        key = f"rejected:{sig.strategy_id}:{sig.signal_id}:{ts}"
        if self.store.query("SELECT 1 FROM orders WHERE idempotency_key=?", (key,)):
            return False
        hold = plan.max_hold_min or 1440
        if spec.instrument_type == "OPTIONS" and spec.expiry_iso:
            try:
                expiry = datetime.fromisoformat(spec.expiry_iso.replace("Z", "+00:00"))
            except ValueError:
                return False
            if expiry.tzinfo is None:
                expiry = expiry.replace(tzinfo=UTC)
            # Stop one minute before settlement, while quotes are still available.
            hold = min(hold, int((expiry.timestamp() * 1000 - ts) // 60_000) - 1)
            if hold <= 0:
                return False
        if hold != plan.max_hold_min:
            sig = msgspec.structs.replace(sig, exit_plan=msgspec.structs.replace(plan, max_hold_min=hold))
        self.broker.usd_inr_rate = self.book.usd_inr_rate = self.risk.usd_inr_rate
        order = self.broker.execute_signal(sig, spec=spec, book=book, spot_price=spot, ts_ms=ts)
        margin = self.risk.estimate_margin_inr(
            price=order.price,
            qty=order.qty,
            contract_value=spec.contract_value,
            instrument_type=sig.instrument_type,
            initial_margin_pct=spec.initial_margin_pct,
            maintenance_margin_pct=spec.maintenance_margin_pct,
            sl_pct=plan.sl_pct,
            side=sig.side,
        )
        ctx: dict[str, Any] = dict(
            ledger="REJECTED",
            strategy_id=sig.strategy_id,
            maker="iron_condor" in sig.strategy_id or sig.meta.get("order_type", "").upper() == "MAKER",
            reason=reason,
            signal_id=sig.signal_id,
            reg_1h_trend=trend,
            margin_inr=round(margin, 2),
            ref_price=sig.ref_price,
            fallback_hold=not plan.max_hold_min,
            submitted_qty=sig.qty,
            sized="lot_cap" in sig.meta,
            entry_book_age_ms=ts - book.ts_ms if book else None,
            contract=msgspec.to_builtins(spec),
        )
        # Independent hypotheses may overlap even for the same strategy and direction.
        sig = msgspec.structs.replace(sig, strategy_id=key)
        self.book.open_position(sig, order, spec=spec, entry_context=ctx, idempotency_key=key)
        self.keys.add(sig.instrument_key)
        return True

    def mark(self, key: str, price: float, ts: int, book: BookSnapshot | None, spot: float | None) -> None:
        if key not in self.keys:
            return
        self.broker.usd_inr_rate = self.book.usd_inr_rate = self.risk.usd_inr_rate
        exits = self.book.mark_to_market(key, price, ts)
        for pos, reason in exits:
            ctx = json.loads(pos.entry_context_json)
            spec = ContractSpec(**ctx["contract"])
            qty = pos.qty
            if reason == "PARTIAL_TP" and pos.exit_plan:
                frac = pos.exit_plan.partial_tp_frac or 0.5
                qty = max(1, min(qty - 1, round(qty * max(0.1, min(0.9, frac)))))
            order = self.broker.execute_exit(
                instrument_key=key,
                side=pos.side,
                qty=qty,
                ref_price=price,
                ts_ms=ts,
                spec=spec,
                book=book,
                spot_price=spot,
                is_maker=reason in {"TARGET", "PARTIAL_TP"}
                or (ctx["maker"] and reason not in {"STOP_LOSS", "TRAIL_SL", "LIQUIDATION"}),
            )
            if reason == "PARTIAL_TP":
                self.book.partial_close_position(pos.position_id, order, reason)
            else:
                self.book.close_position(pos.position_id, order, reason)
        if exits:
            self.keys = {p.instrument_key for p in self.book.all_positions()}
