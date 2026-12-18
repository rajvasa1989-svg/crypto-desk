"""Shared test data factories to avoid duplicated boilerplate across test modules."""

from __future__ import annotations

from typing import Any

from core.models import Candle, ContractSpec, ExitPlan, Signal


def make_candle(
    ikey: str,
    tf: int,
    ts_ms: int,
    o: float,
    h: float,
    lo: float,
    c: float,
    vol: int = 100,
    *,
    oi: int = 0,
) -> Candle:
    return Candle(
        instrument_key=ikey,
        timeframe_sec=tf,
        ts_ms=ts_ms,
        open=o,
        high=h,
        low=lo,
        close=c,
        volume=vol,
        oi=oi,
    )


def make_perp_spec(
    underlying: str = "BTC",
    *,
    instrument_key: str | None = None,
    contract_value: float = 0.001,
    product_id: int = 0,
    maker_fee_rate: float = 0.0002,
    taker_fee_rate: float = 0.0005,
    initial_margin_pct: float = 0.0,
    maintenance_margin_pct: float = 0.0,
) -> ContractSpec:
    u = underlying.upper()
    sym = f"{u}USD"
    return ContractSpec(
        instrument_key=instrument_key or f"DELTA_PERP:{sym}",
        exchange="DELTA_INDIA",
        underlying=u,
        trading_symbol=sym,
        instrument_type="FUTURES",
        product_id=product_id,
        contract_value=contract_value,
        maker_fee_rate=maker_fee_rate,
        taker_fee_rate=taker_fee_rate,
        initial_margin_pct=initial_margin_pct,
        maintenance_margin_pct=maintenance_margin_pct,
    )


def make_btc_signal(
    *,
    ref_price: float,
    ts_ms: int,
    signal_id: str = "s1",
    strategy_id: str = "btc_fut_trend_breakout",
    side: str = "BUY",
    qty: int = 1,
    exit_plan: ExitPlan | None = None,
    direction: str = "BULL",
) -> Signal:
    return Signal(
        signal_id=signal_id,
        strategy_id=strategy_id,
        instrument_key="DELTA_PERP:BTCUSD",
        side=side,
        qty=qty,
        ref_price=ref_price,
        ts_ms=ts_ms,
        exit_plan=exit_plan,
        underlying="BTC",
        direction=direction,
        instrument_type="FUTURES",
    )


def btc_mirror_order_kwargs(
    *,
    paper_ref_id: str,
    paper_qty: int,
    price: float,
) -> dict[str, Any]:
    return {
        "paper_ref_id": paper_ref_id,
        "product_id": 27,
        "instrument_key": "DELTA_PERP:BTCUSD",
        "underlying": "BTC",
        "instrument_type": "FUTURES",
        "strategy_id": "btc_fut_trend_breakout",
        "side": "BUY",
        "paper_qty": paper_qty,
        "price": price,
    }
