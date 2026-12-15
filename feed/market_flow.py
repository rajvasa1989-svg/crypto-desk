"""Layer 2: Real-time 10-second binned aggressive order flow, midpoint conflict filter, and runner scale limits."""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass
from typing import Any

from core.models import BookSnapshot, Position


@dataclass(slots=True)
class _FlowBucket:
    bucket: int
    volume: float = 0.0
    buy: float = 0.0
    sell: float = 0.0
    price: float = 0.0
    oi: float = 0.0
    trades: int = 0


@dataclass(frozen=True, slots=True)
class FlowSnapshot:
    """5-minute vs prior 5-minute aggressive order-flow snapshot."""

    volume: float
    ratio: float | None
    move: float | None
    oi_change: float | None
    imbalance: float | None
    trades: int
    ready: bool
    signal: str  # "BUY" | "SELL" | "WAIT"

    def to_dict(self) -> dict[str, Any]:
        return {
            "volume": round(self.volume, 2),
            "ratio": round(self.ratio, 3) if self.ratio is not None else None,
            "move": round(self.move, 5) if self.move is not None else None,
            "oi_change": round(self.oi_change, 5) if self.oi_change is not None else None,
            "imbalance": round(self.imbalance, 4) if self.imbalance is not None else None,
            "trades": self.trades,
            "ready": self.ready,
            "signal": self.signal,
        }


class MarketFlow:
    """Bounded 10-second binned aggressive trade & OI flow tracker for one underlying.

    Compares two adjacent 5-minute windows (30 buckets each). Emits ``BUY`` or ``SELL``
    only after >10 minutes of live streaming, >=10 prints per window, volume surge
    >= 1.25x prior, OI growth >= 0.1%, price move >= 0.1%, and aligned aggressive
    buy/sell imbalance >= 20%.
    """

    BAR_TFS: tuple[int, ...] = (300, 900, 3600, 7200, 14400)

    def __init__(self) -> None:
        self._points: deque[_FlowBucket] = deque()
        self._bars: dict[int, dict[int, float]] = {}
        self._last_trade_ms: int = 0
        self._last_oi_ms: int = 0
        self._start_ms: int = 0

    def reset_window(self) -> None:
        self._points.clear()
        self._start_ms = 0
        self._last_trade_ms = 0
        self._last_oi_ms = 0

    def _bucket_for(self, ts_ms: int) -> _FlowBucket:
        bucket = int(ts_ms // 10_000)
        if self._start_ms == 0:
            self._start_ms = int(ts_ms)
        if not self._points or self._points[-1].bucket != bucket:
            self._points.append(_FlowBucket(bucket=bucket))
            while self._points and self._points[0].bucket < bucket - 60:
                self._points.popleft()
        return self._points[-1]

    def record_oi(self, ts_ms: int, oi: float) -> None:
        if math.isfinite(oi) and oi > 0.0:
            self._bucket_for(ts_ms).oi = float(oi)
            self._last_oi_ms = int(ts_ms)

    def record_trade(
        self,
        ts_ms: int,
        price: float,
        size: float,
        buyer_role: Any,
        *,
        exchange_ms: int | None = None,
    ) -> None:
        ex_ms = int(exchange_ms if exchange_ms is not None else ts_ms)
        if (
            not (math.isfinite(price) and price > 0.0 and math.isfinite(size) and size > 0.0)
            or abs(int(ts_ms) - ex_ms) > 10_000
        ):
            return
        pt = self._bucket_for(ts_ms)
        pt.price = float(price)
        pt.trades += 1
        pt.volume += float(size)
        self._last_trade_ms = int(ts_ms)
        role = str(buyer_role or "").strip().lower()
        if role in {"t", "taker"}:
            pt.buy += float(size)
        elif role in {"m", "maker"}:
            pt.sell += float(size)
        for tf in self.BAR_TFS:
            key = (ex_ms // (tf * 1000)) * tf * 1000
            tf_map = self._bars.setdefault(tf, {})
            tf_map[key] = tf_map.get(key, 0.0) + float(size)
            stale_keys = [k for k in tf_map if k < key - tf * 1000]
            for sk in stale_keys:
                tf_map.pop(sk, None)

    def bar_volume(self, tf_sec: int, bar_start_ms: int) -> float:
        return self._bars.get(int(tf_sec), {}).get(int(bar_start_ms), 0.0)

    def snapshot(self, now_ts_ms: int) -> FlowSnapshot:
        cutoff = int(now_ts_ms // 10_000)
        prior = 0.0
        volume = 0.0
        buy = 0.0
        sell = 0.0
        trades = 0
        prior_trades = 0
        price = 0.0
        oi = 0.0
        base_price = 0.0
        base_oi = 0.0

        for pt in self._points:
            if pt.bucket < cutoff - 60 or pt.bucket >= cutoff:
                continue
            if pt.bucket < cutoff - 30:
                prior += pt.volume
                prior_trades += pt.trades
                if pt.bucket >= cutoff - 33:
                    base_price = pt.price or base_price
                    base_oi = pt.oi or base_oi
            else:
                volume += pt.volume
                trades += pt.trades
                buy += pt.buy
                sell += pt.sell
                if pt.bucket >= cutoff - 3:
                    price = pt.price or price
                    oi = pt.oi or oi

        ratio = (volume / prior) if prior > 0.0 else None
        move = ((price / base_price) - 1.0) if (base_price > 0.0 and price > 0.0) else None
        oi_change = ((oi / base_oi) - 1.0) if (base_oi > 0.0 and oi > 0.0) else None
        imbalance = (
            ((buy - sell) / (buy + sell))
            if (volume > 0.0 and (buy + sell) >= volume * 0.95 and (buy + sell) > 0.0)
            else None
        )
        ready = (
            self._start_ms > 0
            and (now_ts_ms - self._start_ms) >= 610_000
            and (now_ts_ms - self._last_trade_ms) < 20_000
            and (now_ts_ms - self._last_oi_ms) < 15_000
            and prior_trades >= 10
            and trades >= 10
            and ratio is not None
            and move is not None
            and oi_change is not None
            and imbalance is not None
        )
        signal = "WAIT"
        if (
            ready
            and ratio is not None
            and oi_change is not None
            and move is not None
            and imbalance is not None
            and ratio >= 1.25
            and oi_change >= 0.001
            and abs(move) >= 0.001
            and abs(imbalance) >= 0.20
            and ((move > 0.0 and imbalance > 0.0) or (move < 0.0 and imbalance < 0.0))
        ):
            signal = "BUY" if move > 0.0 else "SELL"

        return FlowSnapshot(
            volume=volume,
            ratio=ratio,
            move=move,
            oi_change=oi_change,
            imbalance=imbalance,
            trades=trades,
            ready=ready,
            signal=signal,
        )


def resolve_decision_price(
    ltp: float,
    book: BookSnapshot | None,
    *,
    tick_size: float,
    now_ts_ms: int,
    max_book_age_ms: int = 3_000,
) -> tuple[float, float | None]:
    """Replace materially out-of-band trade prints with tick-rounded midpoint when a fresh L2 book exists.

    Returns ``(used_price, raw_conflicting_ltp_or_None)``.
    """
    if (
        not math.isfinite(ltp)
        or ltp <= 0.0
        or book is None
        or not book.bid_prices
        or not book.ask_prices
    ):
        return ltp, None
    bid = float(book.bid_prices[0])
    ask = float(book.ask_prices[0])
    if bid <= 0.0 or ask < bid:
        return ltp, None
    if book.ts_ms > 0 and (now_ts_ms - book.ts_ms) > max_book_age_ms:
        return ltp, None
    eff_tick = tick_size if (math.isfinite(tick_size) and tick_size > 0.0) else 0.01
    outside = max(bid - ltp, ltp - ask)
    if outside <= max(2.0 * eff_tick, 2.0 * (ask - bid)):
        return ltp, None
    mid = 0.5 * (bid + ask)
    rounded_mid = round(round(mid / eff_tick) * eff_tick, 8)
    return rounded_mid, ltp


def compute_runner_scale_limit(
    pos: Position,
    *,
    book: BookSnapshot | None,
    ltp: float,
    flow: FlowSnapshot | None,
    now_ts_ms: int,
    usd_inr_rate: float,
    taker_rate: float,
    entry_charges_inr: float = 0.0,
) -> int:
    """Compute safe single pyramid add-on lot count for a qualifying PAPER FUTURES runner at >= +1R.

    Capped at ``min(20% of qty, 50% of protected net gain at stop / add-on stop cost, 10% displayed depth)``.
    Returns ``0`` unless all strict safety preconditions pass.
    """
    if (
        flow is None
        or not flow.ready
        or flow.signal != pos.side.upper()
        or pos.instrument_type.upper() != "FUTURES"
        or pos.partial_taken
        or pos.qty < 5
        or pos.unrealized_pnl <= 0.0
        or pos.stop_price is None
        or pos.target_price is None
        or book is None
        or not book.bid_prices
        or not book.ask_prices
        or not book.bid_qtys
        or not book.ask_qtys
    ):
        return 0

    bid = float(book.bid_prices[0])
    ask = float(book.ask_prices[0])
    if bid <= 0.0 or ask < bid or (book.ts_ms > 0 and not (0 <= (now_ts_ms - book.ts_ms) < 2_500)):
        return 0

    sign = 1.0 if pos.side.upper() == "BUY" else -1.0
    fill = max(ask, ltp) if sign == 1.0 else min(bid, ltp)
    exit_px = bid if sign == 1.0 else ask
    sl_pct = float(pos.exit_plan.sl_pct) if (pos.exit_plan and pos.exit_plan.sl_pct > 0.0) else 0.0
    init_stop = (
        (pos.entry_price * (1.0 - sl_pct) if sign == 1.0 else pos.entry_price * (1.0 + sl_pct))
        if sl_pct > 0.0
        else float(pos.stop_price)
    )
    risk = abs(pos.entry_price - init_stop)
    spread = ask - bid
    dist = sign * (fill - float(pos.stop_price))
    if not (
        risk > 0.0
        and sign * (exit_px - pos.entry_price) >= risk
        and dist > 0.0
        and sign * (float(pos.target_price) - fill) >= dist
        and (spread / max(fill, 1e-9)) <= 0.001
        and sign * (exit_px - float(pos.stop_price)) > spread * 2.0
    ):
        return 0

    cv_inr = pos.contract_value * usd_inr_rate
    fee = taker_rate * 1.18
    slip = max(spread, fill * 0.0005)
    protected_net = (
        (sign * (float(pos.stop_price) - pos.entry_price) - float(pos.stop_price) * fee - slip) * cv_inr * pos.qty
        - entry_charges_inr
        + min(0.0, pos.funding_accrued)
    )
    unit_cost = (dist + (fill + float(pos.stop_price)) * fee + slip) * cv_inr
    if protected_net <= 0.0 or unit_cost <= 0.0:
        return 0
    depth = int(book.ask_qtys[0]) if sign == 1.0 else int(book.bid_qtys[0])
    return max(0, int(math.floor(min(pos.qty * 0.20, (protected_net * 0.50) / unit_cost, depth * 0.10))))
