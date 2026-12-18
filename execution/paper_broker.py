"""Layer 4: Realistic L2-sweep PaperBroker with Delta Exchange India fees, 18% GST & 8h funding."""

from __future__ import annotations

import math
import uuid
from dataclasses import dataclass

from config import DEFAULT_USD_INR_RATE
from core.models import BookSnapshot, ContractSpec, Order, Signal

GST_RATE: float = 0.18
OPTIONS_PREMIUM_FEE_CAP_PCT: float = 0.035  # 3.5% promotional cap (standard 10%)
VDA_TDS_RATE: float = 0.01  # 1% Indian VDA TDS (Section 194S / Income-tax Act 2025)
VDA_TDS_ANNUAL_THRESHOLD_INR: float = 10_000.0
VDA_UNDERLYINGS: frozenset[str] = frozenset({"BTC", "ETH", "SOL", "XRP", "DOGE", "ZEC", "LTC", "AAVE"})


@dataclass(frozen=True, slots=True)
class FeeBreakdown:
    base_fee_inr: float
    gst_inr: float
    total_charges_inr: float
    effective_rate_bps: float


_RWA_SYMBOLS: frozenset[str] = frozenset({"XAUT", "PAXG", "SLVON", "CRUDE", "GOLD", "SILVER"})
_MAJOR_CRYPTO: frozenset[str] = frozenset({"BTC", "ETH"})


def _effective_fallback_slippage_bps(
    base_bps: float, *, instrument_type: str = "", underlying: str = ""
) -> float:
    """FIX-33: Scale missing/stale-book slippage penalty by instrument liquidity class."""
    itype = (instrument_type or "").upper()
    u = (underlying or "").upper()
    if itype == "OPTIONS":
        return max(float(base_bps), 45.0)
    if u in _RWA_SYMBOLS:
        return max(float(base_bps), 15.0)
    if u and u not in _MAJOR_CRYPTO:
        return max(float(base_bps), 8.0)
    return float(base_bps)


def futures_stop_cost_fraction(spec: ContractSpec, side: str, sl: float, fallback_bps: float) -> float:
    """Estimated loss per unit of entry notional, excluding funding and gaps beyond the reserve."""
    slip = _effective_fallback_slippage_bps(
        fallback_bps, instrument_type="FUTURES", underlying=spec.underlying
    ) / 10_000
    short = side.upper() != "BUY"
    stop = 1 + sl if short else 1 - sl
    exit_ratio = stop * (1 + slip if short else 1 - slip)
    fees = (1 + exit_ratio) * max(0.0, spec.taker_fee_rate) * (1 + GST_RATE)
    return sl + stop * slip + fees


def _sweep_book_levels(
    prices: tuple[float, ...], qtys: tuple[int, ...], qty: int, is_buy: bool
) -> float | None:
    if not prices or not qtys:
        return None
    rem = qty
    cost = 0.0
    filled = 0
    for p, q in zip(prices, qtys, strict=False):
        take = min(rem, max(0, q))
        if take <= 0:
            continue
        cost += take * p
        filled += take
        rem -= take
        if rem <= 0:
            break
    if rem > 0:
        # FIX-32: Depth-scaled residual market impact instead of flat 2 bps
        overshoot = rem / max(1, filled)
        tail_bps = min(250.0, 5.0 + 15.0 * overshoot)
        tail_mult = 1.0 + (tail_bps / 10_000.0) if is_buy else 1.0 - (tail_bps / 10_000.0)
        cost += rem * (prices[-1] * tail_mult)
        filled += rem
    return (cost / filled) if filled > 0 else None


def sweep_orderbook(
    *,
    side: str,
    qty: int,
    ref_price: float,
    book: BookSnapshot | None,
    fallback_slippage_bps: float = 4.0,
    now_ts_ms: int | None = None,
    max_book_age_ms: int = 15_000,
    price_band_pct: float | None = None,
    instrument_type: str = "",
    underlying: str = "",
) -> tuple[float, float]:
    """Simulate market-order sweep across top-15 L2 book levels; returns (fill_price, slippage_bps)."""
    if qty <= 0 or not math.isfinite(ref_price) or ref_price <= 0.0:
        return (ref_price if math.isfinite(ref_price) else 0.0), 0.0

    is_buy = side.upper() == "BUY"
    book_fresh = book is not None and (
        now_ts_ms is None or book.ts_ms <= 0 or (now_ts_ms - book.ts_ms) <= max_book_age_ms
    )
    if book_fresh and book is not None:
        prices = book.ask_prices if is_buy else book.bid_prices
        qtys = book.ask_qtys if is_buy else book.bid_qtys
        fill_px = _sweep_book_levels(prices, qtys, qty, is_buy)
        if fill_px is not None:
            if price_band_pct is not None and price_band_pct > 0.0:
                band = float(price_band_pct) / 100.0
                fill_px = max(ref_price * (1.0 - band), min(ref_price * (1.0 + band), fill_px))
            slip = ((fill_px - ref_price) / ref_price) * 10_000.0
            return fill_px, round(slip if is_buy else -slip, 3)

    eff_fb = _effective_fallback_slippage_bps(
        fallback_slippage_bps, instrument_type=instrument_type, underlying=underlying
    )
    mult = 1.0 + (eff_fb / 10_000.0) if is_buy else 1.0 - (eff_fb / 10_000.0)
    return ref_price * mult, float(eff_fb)


def calculate_delta_charges(
    *,
    spec: ContractSpec | None,
    fill_price: float,
    qty: int,
    usd_inr_rate: float = DEFAULT_USD_INR_RATE,
    is_maker: bool = False,
    spot_price: float | None = None,
) -> FeeBreakdown:
    """Compute exact Delta Exchange India trading fee + 18% GST in INR."""
    if (
        not (math.isfinite(fill_price) and math.isfinite(usd_inr_rate))
        or fill_price <= 0.0
        or qty <= 0
        or usd_inr_rate <= 0.0
    ):
        return FeeBreakdown(0.0, 0.0, 0.0, 0.0)

    inst_type = spec.instrument_type if spec is not None else "FUTURES"
    cv = spec.contract_value if spec is not None else 1.0
    rate = (
        (spec.maker_fee_rate if is_maker else spec.taker_fee_rate)
        if spec is not None
        else (0.0002 if is_maker else 0.0005)
    )

    if inst_type == "OPTIONS":
        # Options fee is based on underlying notional, capped at Delta's live premium_commission_rate
        premium_cap = (
            spec.premium_commission_rate
            if (spec is not None and spec.premium_commission_rate > 0.0)
            else OPTIONS_PREMIUM_FEE_CAP_PCT
        )
        premium_val_inr = fill_price * qty * cv * usd_inr_rate
        underlying_ref = (
            spot_price
            if (spot_price and spot_price > 0.0)
            else (spec.strike if (spec and spec.strike > 0.0) else fill_price * 20.0)
        )
        notional_inr = underlying_ref * qty * cv * usd_inr_rate
        raw_fee = min(notional_inr * rate, premium_val_inr * premium_cap)
        base_denom = max(premium_val_inr, 1e-6)
    else:
        notional_inr = fill_price * qty * cv * usd_inr_rate
        raw_fee = notional_inr * rate
        base_denom = max(notional_inr, 1e-6)

    gst = raw_fee * GST_RATE
    total = raw_fee + gst
    eff_bps = (total / base_denom) * 10_000.0
    return FeeBreakdown(
        base_fee_inr=round(raw_fee, 4),
        gst_inr=round(gst, 4),
        total_charges_inr=round(total, 4),
        effective_rate_bps=round(eff_bps, 3),
    )


def compute_funding_payment_inr(
    *,
    notional_inr: float,
    side: str,
    funding_rate: float,
) -> float:
    """Return signed 8h funding cashflow in INR (negative = paid, positive = received).

    When funding_rate > 0, LONGS (BUY) pay SHORTS (SELL).
    When funding_rate < 0, SHORTS (SELL) pay LONGS (BUY).
    """
    if notional_inr <= 0.0 or funding_rate == 0.0:
        return 0.0
    cashflow = notional_inr * funding_rate
    return -cashflow if side.upper() == "BUY" else cashflow


def compute_vda_tds_inr(
    *,
    notional_inr: float,
    underlying: str,
    cumulative_annual_turnover_inr: float = 0.0,
) -> float:
    """Compute Indian 1% VDA TDS stress-accounting line once annual VDA turnover exceeds ₹10,000.

    Returns 0.0 for non-VDA RWA commodities (XAUT, SLVON, CRUDE) or below the ₹10,000 annual floor.
    Tracked separately in trade forensics so Delta Exchange India invoice parity stays exact.
    """
    if notional_inr <= 0.0 or underlying.upper().strip() not in VDA_UNDERLYINGS:
        return 0.0
    if (cumulative_annual_turnover_inr + notional_inr) <= VDA_TDS_ANNUAL_THRESHOLD_INR:
        return 0.0
    return round(notional_inr * VDA_TDS_RATE, 4)


def compute_liquidation_price(
    *,
    entry_price: float,
    side: str,
    qty: int,
    contract_value: float,
    usd_inr_rate: float = DEFAULT_USD_INR_RATE,
    funding_accrued_inr: float = 0.0,
    initial_margin_pct: float = 0.125,
    maintenance_margin_pct: float = 0.005,
) -> float:
    """Compute funding-adjusted isolated-margin liquidation price for a leveraged perpetual.

    Negative `funding_accrued_inr` drains isolated margin and pulls liquidation closer to entry.
    """
    if (
        not (
            math.isfinite(entry_price)
            and math.isfinite(contract_value)
            and math.isfinite(usd_inr_rate)
            and math.isfinite(funding_accrued_inr)
        )
        or entry_price <= 0.0
        or qty <= 0
        or contract_value <= 0.0
        or usd_inr_rate <= 0.0
    ):
        return 0.0
    unit_inr = qty * contract_value * usd_inr_rate
    notional_inr = entry_price * unit_inr
    initial_margin_inr = notional_inr * max(0.01, float(initial_margin_pct))
    maint_margin_inr = notional_inr * max(0.0, float(maintenance_margin_pct))
    effective_buffer_inr = max(0.0, initial_margin_inr + float(funding_accrued_inr) - maint_margin_inr)
    liq_dist = effective_buffer_inr / unit_inr
    if side.upper() == "BUY":
        return round(max(0.0, entry_price - liq_dist), 6)
    return round(entry_price + liq_dist, 6)


class PaperBroker:
    """In-process realistic paper execution broker for Delta Exchange India."""

    def __init__(
        self,
        *,
        usd_inr_rate: float = DEFAULT_USD_INR_RATE,
        fallback_slippage_bps: float = 4.0,
    ) -> None:
        self.usd_inr_rate = float(usd_inr_rate)
        self.fallback_slippage_bps = float(fallback_slippage_bps)

    def execute_signal(
        self,
        signal: Signal,
        *,
        spec: ContractSpec | None = None,
        book: BookSnapshot | None = None,
        spot_price: float | None = None,
        ts_ms: int | None = None,
    ) -> Order:
        eff_ts = ts_ms if ts_ms is not None else signal.ts_ms
        band_pct = spec.price_band_pct if (spec is not None and spec.price_band_pct > 0.0) else None
        itype = spec.instrument_type if spec is not None else signal.instrument_type
        underlying = spec.underlying if spec is not None else signal.underlying
        is_maker = str(signal.meta.get("order_type") or "").upper() == "MAKER"
        book_fresh = book is not None and (book.ts_ms <= 0 or (eff_ts - book.ts_ms) <= 15_000)
        has_two_sided_book = (
            book_fresh
            and book is not None
            and bool(book.bid_prices and book.ask_prices and book.bid_prices[0] > 0.0 and book.ask_prices[0] > 0.0)
        )
        # FIX-34: Maker orders require a fresh two-sided book and incur spread-scaled adverse selection;
        # without a fresh book, fall back to taker sweep.
        if is_maker and has_two_sided_book and book is not None:
            is_buy = signal.side.upper() == "BUY"
            b0, a0 = float(book.bid_prices[0]), float(book.ask_prices[0])
            mid = 0.5 * (b0 + a0)
            spread_bps = ((a0 - b0) / mid) * 10_000.0 if mid > 0.0 and a0 >= b0 else 0.0
            passive_px = b0 if is_buy else a0
            adverse_bps = max(3.5, 0.35 * spread_bps)
            fill_px = passive_px * (1.0 + adverse_bps / 10_000.0 if is_buy else 1.0 - adverse_bps / 10_000.0)
            slip_bps = (
                round((((fill_px - signal.ref_price) / signal.ref_price) * 10_000.0) * (1.0 if is_buy else -1.0), 3)
                if signal.ref_price > 0.0
                else adverse_bps
            )
        else:
            is_maker = False
            fill_px, slip_bps = sweep_orderbook(
                side=signal.side,
                qty=signal.qty,
                ref_price=signal.ref_price,
                book=book,
                fallback_slippage_bps=self.fallback_slippage_bps,
                now_ts_ms=eff_ts,
                price_band_pct=band_pct,
                instrument_type=itype,
                underlying=underlying,
            )
        fees = calculate_delta_charges(
            spec=spec,
            fill_price=fill_px,
            qty=signal.qty,
            usd_inr_rate=self.usd_inr_rate,
            is_maker=is_maker,
            spot_price=spot_price,
        )
        return Order(
            order_id=f"ord_{uuid.uuid4().hex[:12]}",
            signal_id=signal.signal_id,
            instrument_key=signal.instrument_key,
            side=signal.side.upper(),
            qty=signal.qty,
            price=round(fill_px, 6),
            charges=fees.total_charges_inr,
            status="FILLED",
            ts_ms=eff_ts,
            ref_price=signal.ref_price,
            slippage_bps=slip_bps,
        )

    def execute_exit(
        self,
        *,
        instrument_key: str,
        side: str,
        qty: int,
        ref_price: float,
        ts_ms: int,
        spec: ContractSpec | None = None,
        book: BookSnapshot | None = None,
        spot_price: float | None = None,
        is_maker: bool = False,
    ) -> Order:
        exit_side = "SELL" if side.upper() == "BUY" else "BUY"
        band_pct = spec.price_band_pct if (spec is not None and spec.price_band_pct > 0.0) else None
        itype = spec.instrument_type if spec is not None else ""
        underlying = spec.underlying if spec is not None else ""
        book_fresh = book is not None and (book.ts_ms <= 0 or (ts_ms - book.ts_ms) <= 15_000)
        has_two_sided_book = (
            book_fresh
            and book is not None
            and bool(book.bid_prices and book.ask_prices and book.bid_prices[0] > 0.0 and book.ask_prices[0] > 0.0)
        )
        # FIX-34: Maker exits require fresh two-sided book + spread-scaled adverse selection; else taker.
        if is_maker and has_two_sided_book and book is not None:
            is_buy_exit = exit_side == "BUY"
            b0, a0 = float(book.bid_prices[0]), float(book.ask_prices[0])
            mid = 0.5 * (b0 + a0)
            spread_bps = ((a0 - b0) / mid) * 10_000.0 if mid > 0.0 and a0 >= b0 else 0.0
            passive_px = b0 if is_buy_exit else a0
            adverse_bps = max(3.5, 0.40 * spread_bps)
            fill_px = passive_px * (
                1.0 + adverse_bps / 10_000.0 if is_buy_exit else 1.0 - adverse_bps / 10_000.0
            )
            slip_bps = (
                round(
                    (((fill_px - ref_price) / ref_price) * 10_000.0) * (1.0 if is_buy_exit else -1.0),
                    3,
                )
                if ref_price > 0.0
                else adverse_bps
            )
        else:
            is_maker = False
            fill_px, slip_bps = sweep_orderbook(
                side=exit_side,
                qty=qty,
                ref_price=ref_price,
                book=book,
                fallback_slippage_bps=self.fallback_slippage_bps,
                now_ts_ms=ts_ms,
                price_band_pct=band_pct,
                instrument_type=itype,
                underlying=underlying,
            )
        fees = calculate_delta_charges(
            spec=spec,
            fill_price=fill_px,
            qty=qty,
            usd_inr_rate=self.usd_inr_rate,
            is_maker=is_maker,
            spot_price=spot_price,
        )
        return Order(
            order_id=f"ord_{uuid.uuid4().hex[:12]}",
            signal_id=f"exit_{uuid.uuid4().hex[:8]}",
            instrument_key=instrument_key,
            side=exit_side,
            qty=qty,
            price=round(fill_px, 6),
            charges=fees.total_charges_inr,
            status="FILLED",
            ts_ms=ts_ms,
            ref_price=ref_price,
            slippage_bps=slip_bps,
        )
