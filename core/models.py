"""Layer 1: Zero-copy msgspec.Struct domain models for 24/7 Futures & Options."""

from __future__ import annotations

import msgspec


class ContractSpec(msgspec.Struct, frozen=True):
    instrument_key: str
    exchange: str
    underlying: str
    trading_symbol: str
    instrument_type: str = "FUTURES"  # "FUTURES" or "OPTIONS"
    product_id: int = 0
    option_type: str = ""  # "CE" / "PE" for options
    strike: float = 0.0
    expiry_iso: str = ""
    lot_size: int = 1
    contract_value: float = 1.0  # underlying units per 1 contract (e.g., 0.001 BTC)
    tick_size: float = 0.01
    freeze_qty: int = 0
    maker_fee_rate: float = 0.0002
    taker_fee_rate: float = 0.0005
    premium_commission_rate: float = 0.035
    funding_interval_sec: int = 28_800
    price_band_pct: float = 0.0
    impact_size: int = 0
    position_size_limit: int = 0
    initial_margin_pct: float = 0.0
    maintenance_margin_pct: float = 0.0
    trading_status: str = "operational"
    only_reduce_only: bool = False


class ExitPlan(msgspec.Struct, frozen=True):
    """Per-strategy exit parameters attached directly to a Signal/Position (never global)."""

    sl_pct: float
    target_pct: float
    trail_activate_pct: float | None = None
    trail_step_pct: float | None = None
    max_hold_min: int | None = None
    max_spread_bps: float | None = None
    auto_be_r: float | None = None
    min_top_book_qty: int | None = None
    partial_tp_r: float | None = None
    partial_tp_frac: float | None = None


class Tick(msgspec.Struct, frozen=True):
    instrument_key: str
    ts_ms: int
    ltp: float
    ltq: int = 0
    volume: int = 0
    oi: int = 0
    bid: float = 0.0
    ask: float = 0.0
    funding_rate: float | None = None
    mark_price: float | None = None
    spot_price: float | None = None
    iv: float | None = None
    delta: float | None = None
    gamma: float | None = None
    theta: float | None = None
    vega: float | None = None
    mark_basis: float | None = None
    oi_change_6h_usd: float | None = None
    bid_iv: float | None = None
    ask_iv: float | None = None


class Candle(msgspec.Struct, frozen=True):
    instrument_key: str
    timeframe_sec: int
    ts_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: int = 0
    oi: int = 0


class BookSnapshot(msgspec.Struct, frozen=True):
    instrument_key: str
    ts_ms: int
    bid_prices: tuple[float, ...] = ()
    bid_qtys: tuple[int, ...] = ()
    ask_prices: tuple[float, ...] = ()
    ask_qtys: tuple[int, ...] = ()


class Signal(msgspec.Struct, frozen=True):
    signal_id: str
    strategy_id: str
    instrument_key: str
    side: str  # "BUY" or "SELL"
    qty: int
    ref_price: float
    ts_ms: int
    meta: dict[str, str] = msgspec.field(default_factory=dict)
    exit_plan: ExitPlan | None = None
    underlying: str = ""
    direction: str = ""  # "BULL" or "BEAR"
    instrument_type: str = "FUTURES"


class Order(msgspec.Struct, frozen=True):
    order_id: str
    signal_id: str
    instrument_key: str
    side: str
    qty: int
    price: float
    charges: float
    status: str
    ts_ms: int
    ref_price: float = 0.0
    slippage_bps: float = 0.0


class Position(msgspec.Struct):
    position_id: str
    instrument_key: str
    side: str
    qty: int
    entry_price: float
    opened_ts_ms: int
    last_price: float = 0.0
    stop_price: float | None = None
    target_price: float | None = None
    unrealized_pnl: float = 0.0
    strategy_id: str = ""
    underlying: str = ""
    direction: str = ""
    instrument_type: str = "FUTURES"
    contract_value: float = 1.0
    high_water_price: float = 0.0
    low_water_price: float = 0.0
    trail_active: bool = False
    funding_accrued: float = 0.0
    initial_risk_inr: float = 0.0
    initial_margin_pct: float = 0.0
    maintenance_margin_pct: float = 0.0
    entry_order_id: str = ""
    entry_context_json: str = ""
    exit_plan: ExitPlan | None = None
    partial_taken: bool = False


class Trade(msgspec.Struct, frozen=True):
    trade_id: str
    instrument_key: str
    side: str
    qty: int
    entry_price: float
    exit_price: float
    gross_pnl: float
    charges: float
    net_pnl: float
    exit_reason: str
    opened_ts_ms: int
    closed_ts_ms: int
    strategy_id: str = ""
    underlying: str = ""
    instrument_type: str = "FUTURES"
    slippage_bps: float = 0.0
    funding_paid: float = 0.0
    mfe_pct: float = 0.0
    mae_pct: float = 0.0
    r_multiple: float = 0.0
    trail_activated: bool = False
    position_id: str = ""
    entry_order_id: str = ""
    exit_order_id: str = ""
    entry_context_json: str = ""
    exit_context_json: str = ""


class Health(msgspec.Struct, frozen=True):
    status: str
    ts_ms: int
    feed_connected: bool = False
    open_positions: int = 0
    details: dict[str, str] = msgspec.field(default_factory=dict)
