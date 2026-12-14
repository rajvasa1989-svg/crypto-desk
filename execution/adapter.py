"""Layer 4: Broker-agnostic ExecutionAdapter protocol and PaperExecutionAdapter."""

from __future__ import annotations

from typing import Protocol, runtime_checkable

import msgspec

from core.models import BookSnapshot, ExitPlan, Signal
from execution.position_book import PositionBook


class OrderRequest(msgspec.Struct, frozen=True):
    """Normalized order intent routed through any ExecutionAdapter."""

    signal_id: str
    strategy_id: str
    instrument_key: str
    underlying: str
    direction: str
    side: str
    qty: int
    ref_price: float
    ts_ms: int
    order_type: str = "LIMIT"
    limit_price: float | None = None
    exit_plan: ExitPlan | None = None
    tag: str = ""


class OrderAck(msgspec.Struct, frozen=True):
    """Normalized broker/paper execution acknowledgement."""

    accepted: bool
    order_id: str
    status: str
    fill_price: float
    qty: int
    message: str = ""


@runtime_checkable
class ExecutionAdapter(Protocol):
    """Uniform execution contract for PAPER, SHADOW, CANARY, and LIVE brokers."""

    @property
    def mode(self) -> str: ...

    def submit_order(
        self,
        req: OrderRequest,
        *,
        book: BookSnapshot | None = None,
        tick_size: float = 0.0,
    ) -> OrderAck: ...

    def flatten_all(self, *, ts_ms: int, reason: str) -> int: ...


class PaperExecutionAdapter:
    """ExecutionAdapter backed by the local L2-book-sweeping PositionBook."""

    mode: str = "PAPER"

    def __init__(self, positions: PositionBook) -> None:
        self._positions = positions

    def submit_order(
        self,
        req: OrderRequest,
        *,
        book: BookSnapshot | None = None,
        tick_size: float = 0.0,
    ) -> OrderAck:
        sig = Signal(
            signal_id=req.signal_id,
            strategy_id=req.strategy_id,
            instrument_key=req.instrument_key,
            side=req.side,
            qty=req.qty,
            ref_price=req.limit_price if req.limit_price is not None else req.ref_price,
            ts_ms=req.ts_ms,
            exit_plan=req.exit_plan,
            underlying=req.underlying,
            direction=req.direction,
        )
        order, pos = self._positions.open_from_signal(sig, book=book, tick_size=tick_size)
        return OrderAck(
            accepted=pos is not None,
            order_id=order.order_id,
            status=order.status,
            fill_price=(pos.entry_price if pos is not None else float(getattr(order, "avg_price", req.ref_price))),
            qty=order.qty,
            message=order.status,
        )

    def flatten_all(self, *, ts_ms: int, reason: str) -> int:
        return len(self._positions.flatten_all(ts_ms=ts_ms, exit_reason=reason))
