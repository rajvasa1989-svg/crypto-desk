"""Layer 4: 4-Leg Synchronous Iron Condor Pricer & Lifecycle Manager.

Ported from the institutional 4-leg synchronous Iron Condor engine:
- Enforces strict 4-leg quote synchronicity (<= 1000 ms skew across all legs)
- Selects symmetric wings [long_put, short_put, short_call, long_call] with
  0.15 <= |delta| <= 0.30 short legs closest to |delta| = 0.22 and IV >= RV * min_vrp
- Enforces net-of-GST credit, spread friction, and INR risk-budget gates
- Marks to market on executable exit prices [a.bid, b.ask, c.ask, d.bid] and exits
  on Time exit, Profit target, or Loss limit (-0.5 * risk) only when all 4 quotes
  are fresh and synchronous.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

_IC_HOUR_MS = 3_600_000
_IC_SYMBOL_RE = re.compile(r"^(C|P)-([A-Z0-9]+)-([0-9]+(?:\.[0-9]+)?)-(\d{6})$")
_IC_DEFAULT_CONTRACT_VALUES: dict[str, float] = {"BTC": 0.001, "ETH": 0.01, "XAUT": 0.001}


@dataclass(frozen=True)
class CondorLegQuote:
    symbol: str
    underlying: str
    kind: str  # "P" or "C"
    strike: float
    spot: float
    bid: float
    ask: float
    delta: float
    iv: float
    expiry_ms: int
    quoted_ms: int
    contract_value: float
    reduce_only: bool = False


@dataclass(frozen=True)
class CondorPlan:
    plan_id: str
    underlying: str
    bars_1h: list[Any]
    blocked_reason: str = ""
    bandwidth: float = 0.06
    min_vrp: float = 1.05
    cooldown_hours: float = 12.0
    hold_min: int = 1_440
    target_frac: float = 0.50


@dataclass(frozen=True)
class CondorPosition:
    plan_id: str
    underlying: str
    legs: tuple[CondorLegQuote, CondorLegQuote, CondorLegQuote, CondorLegQuote]
    opened_ms: int
    expiry_ms: int
    deadline_ms: int
    credit: float
    entry_fee: float
    risk_inr: float
    scale: float
    target_inr: float
    marked_ms: int
    fees_inr: float = 0.0
    pnl_inr: float | None = None
    unavailable: bool = False
    exit_reason: str | None = None
    closed_ms: int | None = None
    exit_prices: tuple[float, float, float, float] | None = None


@dataclass
class CondorBookState:
    open_positions: list[CondorPosition] = field(default_factory=list)
    history: list[CondorPosition] = field(default_factory=list)
    status: dict[str, str] = field(default_factory=dict)


def calculate_condor_leg_fees(legs: list[CondorLegQuote] | tuple[CondorLegQuote, ...]) -> float:
    """Delta India option fee (0.01% of spot) + 18% GST summed across all 4 legs."""
    return sum(leg.spot * 0.0001 * 1.18 for leg in legs)


def _ic_exit_prices(legs: list[CondorLegQuote] | tuple[CondorLegQuote, ...]) -> tuple[float, float, float, float]:
    return (legs[0].bid, legs[1].ask, legs[2].ask, legs[3].bid)


def are_condor_legs_synchronous(
    legs: list[CondorLegQuote] | tuple[CondorLegQuote, ...],
    max_skew_ms: int = 1_000,
) -> bool:
    if len(legs) != 4:
        return False
    times = [leg.quoted_ms for leg in legs]
    return (max(times) - min(times)) <= max_skew_ms


def mark_condor_position(
    pos: CondorPosition,
    legs: list[CondorLegQuote] | tuple[CondorLegQuote, ...],
) -> CondorPosition:
    """Mark an open 4-leg Iron Condor to executable exit prices net of round-trip GST fees."""
    a, b, c, d = _ic_exit_prices(legs)
    fees_inr = (pos.entry_fee + calculate_condor_leg_fees(legs)) * pos.scale
    pnl_inr = (pos.credit + a - b - c + d) * pos.scale - fees_inr
    return CondorPosition(
        plan_id=pos.plan_id,
        underlying=pos.underlying,
        legs=pos.legs,
        opened_ms=pos.opened_ms,
        expiry_ms=pos.expiry_ms,
        deadline_ms=pos.deadline_ms,
        credit=pos.credit,
        entry_fee=pos.entry_fee,
        risk_inr=pos.risk_inr,
        scale=pos.scale,
        target_inr=pos.target_inr,
        marked_ms=min(leg.quoted_ms for leg in legs),
        fees_inr=round(fees_inr, 2),
        pnl_inr=round(pnl_inr, 2),
        unavailable=False,
        exit_reason=pos.exit_reason,
        closed_ms=pos.closed_ms,
        exit_prices=pos.exit_prices,
    )


def _ic_bar_close(bar: Any) -> float:
    val = bar.get("close", 0.0) if isinstance(bar, dict) else getattr(bar, "close", 0.0)
    try:
        return float(val)
    except (TypeError, ValueError):
        return 0.0


def _ic_bar_ts_ms(bar: Any) -> int:
    val = bar.get("ts_ms", 0) if isinstance(bar, dict) else getattr(bar, "ts_ms", 0)
    try:
        return int(val)
    except (TypeError, ValueError):
        return 0


def _ic_bollinger(closes: list[float], period: int = 20) -> tuple[float, float] | None:
    if len(closes) < period:
        return None
    win = closes[-period:]
    mean = sum(win) / period
    if mean <= 0.0:
        return None
    var = sum((x - mean) ** 2 for x in win) / period
    std = math.sqrt(max(0.0, var))
    z_score = (win[-1] - mean) / std if std > 1e-12 else 0.0
    bandwidth = (4.0 * std) / mean
    return (z_score, bandwidth)


def _ic_rsi(closes: list[float], period: int = 14) -> float | None:
    if len(closes) < period + 1:
        return None
    gains = 0.0
    losses = 0.0
    for i in range(1, period + 1):
        diff = closes[i] - closes[i - 1]
        if diff >= 0.0:
            gains += diff
        else:
            losses -= diff
    avg_g = gains / period
    avg_l = losses / period
    for i in range(period + 1, len(closes)):
        diff = closes[i] - closes[i - 1]
        avg_g = (avg_g * (period - 1) + max(0.0, diff)) / period
        avg_l = (avg_l * (period - 1) + max(0.0, -diff)) / period
    if avg_l <= 1e-12:
        return 100.0 if avg_g > 0.0 else 50.0
    rs = avg_g / avg_l
    return 100.0 - (100.0 / (1.0 + rs))


def find_condor_candidate(
    plan: CondorPlan,
    chain: list[CondorLegQuote],
    *,
    now_ms: int,
    fx: float,
    budget_inr: float,
    realized_vol: float,
    contract_value: float,
) -> CondorPosition | None:
    """Find the best symmetric 4-leg Iron Condor passing VRP, synchronicity, friction, and budget gates."""
    eligible = sorted(
        (
            leg
            for leg in chain
            if not leg.reduce_only
            and abs(leg.contract_value - contract_value) < 1e-9
            and leg.bid > 0.0
            and leg.ask >= leg.bid
        ),
        key=lambda leg: leg.strike,
    )
    puts = [leg for leg in eligible if leg.kind.upper() == "P" and leg.strike < leg.spot]
    calls = [leg for leg in eligible if leg.kind.upper() == "C" and leg.strike > leg.spot]

    def _short_candidates(side_legs: list[CondorLegQuote]) -> list[CondorLegQuote]:
        return sorted(
            (
                leg
                for leg in side_legs
                if 0.15 <= abs(leg.delta) <= 0.30
                and math.isfinite(leg.iv)
                and leg.iv >= realized_vol * plan.min_vrp
            ),
            key=lambda leg: abs(abs(leg.delta) - 0.22),
        )

    for short_put in _short_candidates(puts):
        for short_call in _short_candidates(calls):
            if not (short_put.strike < short_call.strike and short_put.delta < 0.0 and short_call.delta > 0.0):
                continue
            wing_puts = [p for p in puts if p.strike < short_put.strike]
            for long_put in reversed(wing_puts):
                width = short_put.strike - long_put.strike
                long_call = next(
                    (c for c in calls if abs((c.strike - short_call.strike) - width) < 1e-7),
                    None,
                )
                if long_call is None:
                    continue
                legs = (long_put, short_put, short_call, long_call)
                if not are_condor_legs_synchronous(legs):
                    continue
                credit = short_put.bid + short_call.bid - long_put.ask - long_call.ask
                entry_fee = calculate_condor_leg_fees(legs)
                scale = fx * long_put.contract_value
                risk_inr = (width - credit + 2.0 * entry_fee) * scale
                friction = sum(leg.ask - leg.bid for leg in legs) + 2.0 * entry_fee
                if not (
                    scale > 0.0
                    and credit > 2.0 * entry_fee
                    and credit < width
                    and risk_inr <= budget_inr
                    and friction < credit * 0.5
                    and friction * scale < risk_inr * 0.5
                ):
                    continue
                deadline_ms = min(long_put.expiry_ms - 2 * _IC_HOUR_MS, now_ms + plan.hold_min * 60_000)
                base_pos = CondorPosition(
                    plan_id=plan.plan_id,
                    underlying=plan.underlying.upper(),
                    legs=legs,
                    opened_ms=now_ms,
                    expiry_ms=long_put.expiry_ms,
                    deadline_ms=deadline_ms,
                    credit=credit,
                    entry_fee=entry_fee,
                    risk_inr=round(risk_inr, 2),
                    scale=scale,
                    target_inr=round((credit - 2.0 * entry_fee) * scale * plan.target_frac, 2),
                    marked_ms=now_ms,
                )
                return mark_condor_position(base_pos, legs)
    return None


def _step_open_condor_position(
    pos: CondorPosition,
    by_symbol: dict[str, CondorLegQuote],
    now_ms: int,
) -> tuple[CondorPosition | None, CondorPosition | None, str | None]:
    """Advance one open Iron Condor. Returns (open_pos, closed_pos, status_text)."""
    if now_ms >= pos.expiry_ms:
        expired = CondorPosition(
            plan_id=pos.plan_id,
            underlying=pos.underlying,
            legs=pos.legs,
            opened_ms=pos.opened_ms,
            expiry_ms=pos.expiry_ms,
            deadline_ms=pos.deadline_ms,
            credit=pos.credit,
            entry_fee=pos.entry_fee,
            risk_inr=pos.risk_inr,
            scale=pos.scale,
            target_inr=pos.target_inr,
            marked_ms=pos.marked_ms,
            fees_inr=pos.fees_inr,
            pnl_inr=None,
            unavailable=True,
            exit_reason="Settlement unknown",
            closed_ms=now_ms,
        )
        return None, expired, None

    live_legs = [by_symbol[leg.symbol] for leg in pos.legs if leg.symbol in by_symbol]
    due = now_ms >= pos.deadline_ms
    min_req_ts = max(pos.marked_ms, pos.deadline_ms if due else 0)
    if (
        len(live_legs) != 4
        or not are_condor_legs_synchronous(live_legs)
        or any(
            abs(live_legs[i].contract_value - pos.legs[i].contract_value) > 1e-9
            or live_legs[i].quoted_ms < min_req_ts
            for i in range(4)
        )
    ):
        pending = CondorPosition(
            plan_id=pos.plan_id,
            underlying=pos.underlying,
            legs=pos.legs,
            opened_ms=pos.opened_ms,
            expiry_ms=pos.expiry_ms,
            deadline_ms=pos.deadline_ms,
            credit=pos.credit,
            entry_fee=pos.entry_fee,
            risk_inr=pos.risk_inr,
            scale=pos.scale,
            target_inr=pos.target_inr,
            marked_ms=pos.marked_ms,
            fees_inr=pos.fees_inr,
            pnl_inr=None,
            unavailable=True,
        )
        st = "Exit pending · waiting for all four quotes" if due else "Waiting for all four quotes"
        return pending, None, st

    updated = mark_condor_position(pos, live_legs)
    pnl_val = float(updated.pnl_inr or 0.0)
    exit_reason = (
        "Time exit"
        if due
        else (
            "Profit target"
            if pnl_val >= pos.target_inr
            else ("Loss limit" if pnl_val <= -pos.risk_inr * 0.5 else "")
        )
    )
    if exit_reason:
        closed = CondorPosition(
            plan_id=updated.plan_id,
            underlying=updated.underlying,
            legs=updated.legs,
            opened_ms=updated.opened_ms,
            expiry_ms=updated.expiry_ms,
            deadline_ms=updated.deadline_ms,
            credit=updated.credit,
            entry_fee=updated.entry_fee,
            risk_inr=updated.risk_inr,
            scale=updated.scale,
            target_inr=updated.target_inr,
            marked_ms=updated.marked_ms,
            fees_inr=updated.fees_inr,
            pnl_inr=updated.pnl_inr,
            unavailable=False,
            exit_reason=exit_reason,
            closed_ms=now_ms,
            exit_prices=_ic_exit_prices(live_legs),
        )
        return None, closed, None
    return updated, None, "Open"


def _evaluate_condor_plan_entry(
    plan: CondorPlan,
    quotes: list[CondorLegQuote],
    history: list[CondorPosition],
    *,
    now_ms: int,
    fx: float,
    budget_inr: float,
    contract_values: dict[str, float],
) -> tuple[CondorPosition | None, str]:
    """Evaluate a single CondorPlan for a new entry. Returns (opened_pos, status_text)."""
    pid = plan.plan_id
    if plan.blocked_reason:
        return None, plan.blocked_reason
    if any(
        h.plan_id == pid and h.closed_ms is not None and (now_ms - h.closed_ms) < plan.cooldown_hours * _IC_HOUR_MS
        for h in history
    ):
        return None, "Cooling down"

    bars = plan.bars_1h[-24:]
    hour_start = (now_ms // _IC_HOUR_MS) * _IC_HOUR_MS
    if len(bars) != 24 or any(
        _ic_bar_ts_ms(bars[i]) != hour_start - (24 - i) * _IC_HOUR_MS or _ic_bar_close(bars[i]) <= 0.0
        for i in range(24)
    ):
        return None, "Waiting for 24 closed hourly bars"

    closes = [_ic_bar_close(b) for b in bars]
    bb = _ic_bollinger(closes)
    strength = _ic_rsi(closes)
    if (
        bb is None
        or abs(bb[0]) > 0.65
        or bb[1] > plan.bandwidth
        or strength is None
        or strength < 42.0
        or strength > 58.0
    ):
        return None, "Waiting for a neutral range"

    log_sq = sum(math.log(closes[i] / closes[i - 1]) ** 2 for i in range(1, len(closes)))
    realized_vol = math.sqrt((log_sq / 23.0) * 8_760.0)
    u = plan.underlying.upper()
    cv = float(contract_values.get(u, 0.0))
    pool = [
        q
        for q in quotes
        if q.underlying.upper() == u
        and q.quoted_ms >= hour_start
        and 8 * _IC_HOUR_MS <= (q.expiry_ms - now_ms) <= 36 * _IC_HOUR_MS
    ]
    for expiry_ms in sorted({q.expiry_ms for q in pool}):
        trade = find_condor_candidate(
            plan,
            [q for q in pool if q.expiry_ms == expiry_ms],
            now_ms=now_ms,
            fx=fx,
            budget_inr=budget_inr,
            realized_vol=realized_vol,
            contract_value=cv,
        )
        if trade is not None:
            return trade, "Open"
    return None, "Waiting for four liquid legs within risk budget"


def step_iron_condors(
    prev: CondorBookState,
    quotes: list[CondorLegQuote],
    plans: list[CondorPlan],
    *,
    now_ms: int,
    fx: float,
    budget_inr: float,
    contract_values: dict[str, float],
) -> CondorBookState:
    """Advance all open Iron Condors and evaluate new range-bound entries synchronously."""
    by_symbol = {q.symbol: q for q in quotes}
    open_list: list[CondorPosition] = []
    history = list(prev.history)
    status: dict[str, str] = {}

    for pos in prev.open_positions:
        kept, closed, st = _step_open_condor_position(pos, by_symbol, now_ms)
        if closed is not None:
            history.insert(0, closed)
        if kept is not None:
            open_list.append(kept)
        if st is not None:
            status[pos.plan_id] = st

    open_plan_ids = {p.plan_id for p in open_list}
    for plan in plans:
        if plan.plan_id in open_plan_ids:
            continue
        trade, st = _evaluate_condor_plan_entry(
            plan,
            quotes,
            history,
            now_ms=now_ms,
            fx=fx,
            budget_inr=budget_inr,
            contract_values=contract_values,
        )
        status[plan.plan_id] = st
        if trade is not None:
            open_list.append(trade)
            open_plan_ids.add(plan.plan_id)

    return CondorBookState(open_positions=open_list, history=history, status=status)


def _ic_float(val: Any, default: float = 0.0) -> float:
    try:
        out = float(val)
        return out if math.isfinite(out) else default
    except (TypeError, ValueError):
        return default


def _ic_parse_expiry_ms(row: dict[str, Any], ddmmyy: str) -> int:
    raw_settle = row.get("settlement_time") or row.get("expiry_time")
    if isinstance(raw_settle, str) and raw_settle.strip():
        try:
            dt = datetime.fromisoformat(raw_settle.strip().replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            return int(dt.timestamp() * 1000)
        except ValueError:
            pass
    if len(ddmmyy) == 6 and ddmmyy.isdigit():
        try:
            day = int(ddmmyy[0:2])
            month = int(ddmmyy[2:4])
            year = 2000 + int(ddmmyy[4:6])
            return int(datetime(year, month, day, 12, 0, 0, tzinfo=UTC).timestamp() * 1000)
        except ValueError:
            pass
    return 0


def parse_delta_option_ticker(
    symbol: str,
    row: dict[str, Any],
    *,
    now_ms: int,
    contract_value: float = 0.0,
) -> CondorLegQuote | None:
    """Parse a Delta Exchange India option ticker row into a CondorLegQuote."""
    sym = str(symbol or row.get("symbol") or "").upper().strip()
    match = _IC_SYMBOL_RE.match(sym)
    if match is None:
        return None
    kind, underlying, strike_s, ddmmyy = match.groups()
    strike = _ic_float(row.get("strike_price") or strike_s)
    spot = _ic_float(row.get("spot_price") or row.get("underlying_price"))
    quotes = row.get("quotes") if isinstance(row.get("quotes"), dict) else {}
    greeks = row.get("greeks") if isinstance(row.get("greeks"), dict) else {}
    bid = _ic_float(quotes.get("best_bid") if quotes else row.get("best_bid"))
    ask = _ic_float(quotes.get("best_ask") if quotes else row.get("best_ask"))
    delta = _ic_float(greeks.get("delta") if greeks else row.get("delta"))
    raw_iv = _ic_float(
        (quotes.get("mark_iv") or quotes.get("ask_iv") or quotes.get("bid_iv")) if quotes else row.get("mark_iv")
    )
    iv = (raw_iv / 100.0) if raw_iv > 5.0 else raw_iv
    expiry_ms = _ic_parse_expiry_ms(row, ddmmyy)
    raw_ts = row.get("timestamp")
    quoted_ms = now_ms
    if raw_ts is not None:
        ts_val = int(_ic_float(raw_ts, 0.0))
        if ts_val > 10**14:
            quoted_ms = ts_val // 1_000
        elif ts_val > 10**11:
            quoted_ms = ts_val
    cv = contract_value if contract_value > 0.0 else _ic_float(
        row.get("contract_value"),
        _IC_DEFAULT_CONTRACT_VALUES.get(underlying, 0.0),
    )
    if strike <= 0.0 or spot <= 0.0 or bid <= 0.0 or ask < bid or expiry_ms <= 0 or cv <= 0.0:
        return None
    return CondorLegQuote(
        symbol=sym,
        underlying=underlying,
        kind=kind,
        strike=strike,
        spot=spot,
        bid=bid,
        ask=ask,
        delta=delta,
        iv=iv,
        expiry_ms=expiry_ms,
        quoted_ms=quoted_ms,
        contract_value=cv,
        reduce_only=bool(row.get("only_reduce_only")),
    )


def _ic_serialize_leg(leg: CondorLegQuote) -> dict[str, Any]:
    return {
        "symbol": leg.symbol,
        "underlying": leg.underlying,
        "kind": leg.kind,
        "strike": leg.strike,
        "spot": leg.spot,
        "bid": leg.bid,
        "ask": leg.ask,
        "delta": leg.delta,
        "iv": leg.iv,
        "expiry_ms": leg.expiry_ms,
        "quoted_ms": leg.quoted_ms,
        "contract_value": leg.contract_value,
        "reduce_only": leg.reduce_only,
    }


def _ic_deserialize_leg(raw: dict[str, Any]) -> CondorLegQuote:
    return CondorLegQuote(
        symbol=str(raw.get("symbol") or ""),
        underlying=str(raw.get("underlying") or "").upper(),
        kind=str(raw.get("kind") or "").upper(),
        strike=_ic_float(raw.get("strike")),
        spot=_ic_float(raw.get("spot")),
        bid=_ic_float(raw.get("bid")),
        ask=_ic_float(raw.get("ask")),
        delta=_ic_float(raw.get("delta")),
        iv=_ic_float(raw.get("iv")),
        expiry_ms=int(_ic_float(raw.get("expiry_ms"))),
        quoted_ms=int(_ic_float(raw.get("quoted_ms"))),
        contract_value=_ic_float(raw.get("contract_value")),
        reduce_only=bool(raw.get("reduce_only")),
    )


def _ic_serialize_pos(pos: CondorPosition) -> dict[str, Any]:
    return {
        "plan_id": pos.plan_id,
        "underlying": pos.underlying,
        "legs": [_ic_serialize_leg(leg) for leg in pos.legs],
        "opened_ms": pos.opened_ms,
        "expiry_ms": pos.expiry_ms,
        "deadline_ms": pos.deadline_ms,
        "credit": pos.credit,
        "entry_fee": pos.entry_fee,
        "risk_inr": pos.risk_inr,
        "scale": pos.scale,
        "target_inr": pos.target_inr,
        "marked_ms": pos.marked_ms,
        "fees_inr": pos.fees_inr,
        "pnl_inr": pos.pnl_inr,
        "unavailable": pos.unavailable,
        "exit_reason": pos.exit_reason,
        "closed_ms": pos.closed_ms,
        "exit_prices": list(pos.exit_prices) if pos.exit_prices is not None else None,
    }


def _ic_deserialize_pos(raw: dict[str, Any]) -> CondorPosition | None:
    raw_legs = raw.get("legs")
    if not isinstance(raw_legs, list) or len(raw_legs) != 4:
        return None
    legs_list = [_ic_deserialize_leg(item) for item in raw_legs if isinstance(item, dict)]
    if len(legs_list) != 4:
        return None
    raw_ep = raw.get("exit_prices")
    exit_prices: tuple[float, float, float, float] | None = None
    if isinstance(raw_ep, list) and len(raw_ep) == 4:
        exit_prices = (
            _ic_float(raw_ep[0]),
            _ic_float(raw_ep[1]),
            _ic_float(raw_ep[2]),
            _ic_float(raw_ep[3]),
        )
    pnl_val = raw.get("pnl_inr")
    closed_val = raw.get("closed_ms")
    return CondorPosition(
        plan_id=str(raw.get("plan_id") or ""),
        underlying=str(raw.get("underlying") or "").upper(),
        legs=(legs_list[0], legs_list[1], legs_list[2], legs_list[3]),
        opened_ms=int(_ic_float(raw.get("opened_ms"))),
        expiry_ms=int(_ic_float(raw.get("expiry_ms"))),
        deadline_ms=int(_ic_float(raw.get("deadline_ms"))),
        credit=_ic_float(raw.get("credit")),
        entry_fee=_ic_float(raw.get("entry_fee")),
        risk_inr=_ic_float(raw.get("risk_inr")),
        scale=_ic_float(raw.get("scale")),
        target_inr=_ic_float(raw.get("target_inr")),
        marked_ms=int(_ic_float(raw.get("marked_ms"))),
        fees_inr=_ic_float(raw.get("fees_inr")),
        pnl_inr=_ic_float(pnl_val) if pnl_val is not None else None,
        unavailable=bool(raw.get("unavailable")),
        exit_reason=str(raw["exit_reason"]) if raw.get("exit_reason") is not None else None,
        closed_ms=int(_ic_float(closed_val)) if closed_val is not None else None,
        exit_prices=exit_prices,
    )


def serialize_condor_state(state: CondorBookState) -> dict[str, Any]:
    """Serialize CondorBookState into a JSON-safe snapshot with aggregate P&L counts."""
    history_slice = state.history[:100]
    realized = round(sum(float(p.pnl_inr or 0.0) for p in history_slice if p.pnl_inr is not None), 2)
    unrealized = round(sum(float(p.pnl_inr or 0.0) for p in state.open_positions if p.pnl_inr is not None), 2)
    return {
        "open_count": len(state.open_positions),
        "closed_count": len(history_slice),
        "realized_pnl_inr": realized,
        "unrealized_pnl_inr": unrealized,
        "open_positions": [_ic_serialize_pos(p) for p in state.open_positions],
        "history": [_ic_serialize_pos(p) for p in history_slice],
        "status": dict(state.status),
    }


def deserialize_condor_state(raw: dict[str, Any] | None) -> CondorBookState:
    """Restore CondorBookState safely from persisted JSON."""
    if not isinstance(raw, dict):
        return CondorBookState()
    open_positions = [
        p
        for item in (raw.get("open_positions") or [])
        if isinstance(item, dict) and (p := _ic_deserialize_pos(item)) is not None
    ]
    history = [
        p
        for item in (raw.get("history") or [])
        if isinstance(item, dict) and (p := _ic_deserialize_pos(item)) is not None
    ]
    raw_status = raw.get("status")
    status = {str(k): str(v) for k, v in raw_status.items()} if isinstance(raw_status, dict) else {}
    return CondorBookState(open_positions=open_positions, history=history[:100], status=status)
