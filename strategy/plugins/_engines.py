"""Layer 3 private engines: Separate Futures & Options strategy archetypes for Delta Exchange India.

Futures Archetypes (11 underlyings: BTC, ETH, SOL, XRP, DOGE, ZEC, LTC, AAVE, XAUT, SLVON, CRUDE):
  1. FuturesTrendBreakoutStrategy    - EMA-aligned Donchian breakout + ATR expansion (long/short)
  2. FuturesVWAPMeanReversionStrategy - Rolling VWAP z-score + RSI stretch fade (long/short)
  3. FuturesVolatilitySqueezeStrategy - Bollinger squeeze expansion + funding-rate tilt filter

Options Archetypes (6 cartridges across BTC, ETH, XAUT Gold):
  4. OptionsDirectionalMomentumStrategy - Spot EMA/ATR impulse -> ATM CE or PE buyer
  5. OptionsSqueezeBreakoutStrategy     - Spot BB-squeeze expansion -> ATM CE/PE gamma buyer
"""

from __future__ import annotations

import math
import uuid
from collections import deque
from datetime import UTC, datetime
from typing import Any, ClassVar

from core.models import BookSnapshot, Candle, ExitPlan, Signal, Tick
from strategy.base import BaseStrategy
from strategy.plugins._helpers import (
    atr_value,
    bollinger_bandwidth,
    donchian_channel,
    ema_series,
    rsi_value,
    vwap_and_std,
)

# Empirical 138-day (73-day CRUDE) Delta Exchange India median 14-bar ATR% per (underlying, timeframe_sec)
# measured directly from cache/backtest_candles/*.parquet.
EMPIRICAL_MEDIAN_ATR_PCT: dict[tuple[str, int], float] = {
    ("BTC", 300): 0.00135,
    ("BTC", 900): 0.00252,
    ("BTC", 3600): 0.00538,
    ("BTC", 7200): 0.00794,
    ("BTC", 14400): 0.01120,
    ("ETH", 300): 0.00179,
    ("ETH", 900): 0.00332,
    ("ETH", 3600): 0.00727,
    ("ETH", 7200): 0.01067,
    ("ETH", 14400): 0.01556,
    ("SOL", 300): 0.00214,
    ("SOL", 900): 0.00397,
    ("SOL", 3600): 0.00878,
    ("SOL", 7200): 0.01291,
    ("SOL", 14400): 0.01858,
    ("XRP", 300): 0.00215,
    ("XRP", 900): 0.00399,
    ("XRP", 3600): 0.00868,
    ("XRP", 7200): 0.01276,
    ("XRP", 14400): 0.01861,
    ("DOGE", 300): 0.00194,
    ("DOGE", 900): 0.00387,
    ("DOGE", 3600): 0.00890,
    ("DOGE", 7200): 0.01353,
    ("DOGE", 14400): 0.01988,
    ("LTC", 300): 0.00165,
    ("LTC", 900): 0.00353,
    ("LTC", 3600): 0.00811,
    ("LTC", 7200): 0.01199,
    ("LTC", 14400): 0.01752,
    ("ZEC", 300): 0.00370,
    ("ZEC", 900): 0.00730,
    ("ZEC", 3600): 0.01633,
    ("ZEC", 7200): 0.02413,
    ("ZEC", 14400): 0.03604,
    ("AAVE", 300): 0.00239,
    ("AAVE", 900): 0.00495,
    ("AAVE", 3600): 0.01139,
    ("AAVE", 7200): 0.01682,
    ("AAVE", 14400): 0.02465,
    ("XAUT", 300): 0.00071,
    ("XAUT", 900): 0.00142,
    ("XAUT", 3600): 0.00325,
    ("XAUT", 7200): 0.00473,
    ("XAUT", 14400): 0.00650,
    ("SLVON", 300): 0.00142,
    ("SLVON", 900): 0.00273,
    ("SLVON", 3600): 0.00611,
    ("SLVON", 7200): 0.00891,
    ("SLVON", 14400): 0.01262,
    ("CRUDE", 300): 0.00189,
    ("CRUDE", 900): 0.00347,
    ("CRUDE", 3600): 0.00677,
    ("CRUDE", 7200): 0.00944,
    ("CRUDE", 14400): 0.01292,
}

# Per-symbol L2 liquidity gates (max_spread_bps, min_top_book_qty) calibrated from
# data/market_history/*_snapshots.parquet to protect thin-book RWAs (XAUT, SLVON, CRUDE/OILUSD).
SYMBOL_L2_LIQUIDITY_GATES: dict[str, tuple[float, int]] = {
    "BTC": (8.0, 200),
    "ETH": (10.0, 200),
    "SOL": (12.0, 50),
    "XRP": (12.0, 500),
    "DOGE": (15.0, 200),
    "LTC": (15.0, 150),
    "ZEC": (12.0, 40),
    "AAVE": (15.0, 15),
    "XAUT": (10.0, 250),
    "SLVON": (18.0, 300),
    "CRUDE": (45.0, 30),
}


class _BaseCryptoCartridge(BaseStrategy):
    """Shared state, cooldown, volatility-adaptive ExitPlan, and L2 spread/depth guard for all Crypto/RWA cartridges."""

    DEFAULT_EXIT_PLAN: ClassVar[ExitPlan | None] = None

    @staticmethod
    def _build_symbol_atr_exit_plan(underlying: str, timeframe_sec: int, instrument_type: str) -> ExitPlan:
        """Derive a per-symbol ATR/excursion ExitPlan with zero shared hardcoded futures targets."""
        u = underlying.upper()
        tf = max(60, int(timeframe_sec))
        max_sp, min_qty = SYMBOL_L2_LIQUIDITY_GATES.get(u, (20.0, 25))
        if instrument_type.upper() == "OPTIONS":
            return ExitPlan(
                sl_pct=0.25,
                target_pct=0.55,
                trail_activate_pct=0.22,
                trail_step_pct=0.09,
                max_hold_min=max(120, int((tf * 16) // 60)),
                max_spread_bps=180.0,
                auto_be_r=0.95,
                min_top_book_qty=5,
            )
        atr = EMPIRICAL_MEDIAN_ATR_PCT.get((u, tf))
        if atr is None:
            ref_1h = EMPIRICAL_MEDIAN_ATR_PCT.get((u, 3600), 0.0080)
            atr = ref_1h * math.sqrt(tf / 3600.0)
        sl = round(max(0.006, min(0.085, atr * 2.4)), 5)
        tgt = round(max(0.015, min(0.220, sl * 2.4)), 5)
        tra = round(sl * 1.15, 5)
        trs = round(sl * 0.55, 5)
        hold_min = max(120, min(5760, int((tf * 24) // 60)))
        return ExitPlan(
            sl_pct=sl,
            target_pct=tgt,
            trail_activate_pct=tra,
            trail_step_pct=trs,
            max_hold_min=hold_min,
            max_spread_bps=max_sp,
            auto_be_r=1.10,
            min_top_book_qty=min_qty,
        )

    def __init__(
        self,
        *,
        strategy_id: str,
        underlying: str,
        instrument_type: str = "FUTURES",
        perp_key: str = "",
        ce_key: str = "",
        pe_key: str = "",
        qty: int = 1,
        timeframe_sec: int = 300,
        cooldown_bars: int = 3,
        session_start_utc: int = 0,
        session_end_utc: int = 24,
        allow_weekends: int = 1,
        allowed_directions: str = "BOTH",
        order_type: str = "TAKER",
        size_mult: float = 1.0,
        btc_gate: str = "AUTO",
        exit_plan: ExitPlan | None = None,
    ) -> None:
        super().__init__(strategy_id)
        self.underlying = underlying.upper()
        self.instrument_type = instrument_type.upper()
        self.perp_key = perp_key
        self.ce_key = ce_key
        self.pe_key = pe_key
        self.qty = max(1, int(qty))
        self.timeframe_sec = int(timeframe_sec)
        self.cooldown_bars = max(1, int(cooldown_bars))
        self.session_start_utc = int(session_start_utc)
        self.session_end_utc = int(session_end_utc)
        self.allow_weekends = bool(int(allow_weekends))
        self.allowed_directions = str(allowed_directions or "BOTH").upper().strip()
        self.order_type = str(order_type or "TAKER").upper().strip()
        self.size_mult = max(0.1, min(2.0, float(size_mult))) if size_mult else 1.0
        self.btc_gate = str(btc_gate or "AUTO").upper().strip()
        self.exit_plan: ExitPlan
        if exit_plan is not None:
            self.exit_plan = exit_plan
        elif self.DEFAULT_EXIT_PLAN is not None and self.instrument_type == "OPTIONS":
            self.exit_plan = self.DEFAULT_EXIT_PLAN
        else:
            self.exit_plan = self._build_symbol_atr_exit_plan(
                self.underlying, self.timeframe_sec, self.instrument_type
            )

        self._candles: deque[Candle] = deque(maxlen=120)
        self._last_funding_rate: float = 0.0
        self._last_mark_price: float = 0.0
        self._last_spot_price: float = 0.0
        self._last_oi: float = 0.0
        self._basis_hist: deque[float] = deque(maxlen=120)
        self._funding_hist: deque[float] = deque(maxlen=120)
        self._oi_hist: deque[float] = deque(maxlen=120)
        self._last_ltp: dict[str, float] = {}
        self._last_tick_ts_ms: dict[str, int] = {}
        self._last_spread_bps: dict[str, float] = {}
        self._last_top_book_qty: dict[str, int] = {}
        self._last_obi: dict[str, float] = {}
        self._last_book_ts_ms: dict[str, int] = {}
        self._last_option_delta: dict[str, float] = {}
        self._last_option_iv: dict[str, float] = {}
        self._last_oi_chg_6h: float | None = None
        self._bars_since_signal: int = 999
        self._squeeze_bars_ago: int | None = None
        self._last_scan_state: str = "Warming up"
        self._warming = False

    def warm_candle(self, candle: Candle, snapshot: Tick | None = None) -> None:
        """Seed indicators without backfilling today's quotes into every historical bar."""
        if candle.timeframe_sec != self.timeframe_sec:
            return
        saved = self._last_mark_price, self._last_spot_price, self._last_oi, self._last_funding_rate
        self._warming = True
        try:
            self._last_mark_price = self._last_spot_price = self._last_oi = self._last_funding_rate = 0.0
            if snapshot and snapshot.instrument_key == self.perp_key:
                self._last_mark_price = snapshot.mark_price or 0.0
                self._last_spot_price = snapshot.spot_price or 0.0
                self._last_oi = snapshot.oi
                self._last_funding_rate = snapshot.funding_rate or 0.0
            self.on_candle(candle)
        finally:
            self._last_mark_price, self._last_spot_price, self._last_oi, self._last_funding_rate = saved
            self._warming = False

    def scanner_status(self, now_ts_ms: int | None = None) -> dict[str, str | int | float | bool]:
        """Return compact live scanner readiness for dashboard visibility."""
        ts = now_ts_ms or (self._candles[-1].ts_ms if self._candles else 0)
        sess_ok = self._session_ok(ts) if ts > 0 else True
        off_reason = (
            "Off-Session (Weekend)"
            if (ts > 0 and not self.allow_weekends and datetime.fromtimestamp(ts / 1000.0, tz=UTC).weekday() >= 5)
            else f"Off-Session ({self.session_start_utc:02d}-{self.session_end_utc:02d} UTC)"
        )
        return {
            "timeframe_min": max(1, self.timeframe_sec // 60),
            "bars": len(self._candles),
            "session_open": sess_ok,
            "state": self._last_scan_state if sess_ok else off_reason,
            "ce_ltp": round(self._last_ltp.get(self.ce_key, 0.0), 2) if self.ce_key else 0.0,
            "pe_ltp": round(self._last_ltp.get(self.pe_key, 0.0), 2) if self.pe_key else 0.0,
        }

    def _update_squeeze_window(self, bw: float, squeeze_bw_max: float, expiry_bars: int) -> bool:
        """Track whether a volatility squeeze happened within the last `expiry_bars` bars."""
        if bw > 0.0 and bw <= squeeze_bw_max:
            self._squeeze_bars_ago = 0
        elif self._squeeze_bars_ago is not None:
            self._squeeze_bars_ago += 1
            if self._squeeze_bars_ago > expiry_bars:
                self._squeeze_bars_ago = None
        return self._squeeze_bars_ago is not None

    def on_tick(self, tick: Tick) -> Signal | None:
        self._last_ltp[tick.instrument_key] = tick.ltp
        self._last_tick_ts_ms[tick.instrument_key] = tick.ts_ms
        if tick.instrument_key == self.perp_key:
            if tick.funding_rate is not None:
                self._last_funding_rate = tick.funding_rate
            if tick.oi > 0:
                self._last_oi = float(tick.oi)
            if tick.oi_change_6h_usd is not None:
                self._last_oi_chg_6h = tick.oi_change_6h_usd
            if tick.mark_price is not None and tick.mark_price > 0.0:
                self._last_mark_price = float(tick.mark_price)
            if tick.spot_price is not None and tick.spot_price > 0.0:
                self._last_spot_price = float(tick.spot_price)
        else:
            if tick.delta is not None:
                self._last_option_delta[tick.instrument_key] = float(tick.delta)
            if tick.iv is not None:
                self._last_option_iv[tick.instrument_key] = float(tick.iv)
        if tick.bid > 0.0 and tick.ask > tick.bid:
            mid = 0.5 * (tick.bid + tick.ask)
            self._last_spread_bps[tick.instrument_key] = ((tick.ask - tick.bid) / mid) * 10_000.0
        return None

    def _fresh_option_price(self, opt_key: str, ref_ts_ms: int, max_age_ms: int = 300_000) -> float | None:
        """Return live option LTP if present, fresh, and delta is within tradable ATM/near-ATM bounds."""
        if not opt_key:
            return None
        px = self._last_ltp.get(opt_key, 0.0)
        ts = self._last_tick_ts_ms.get(opt_key, 0)
        if px <= 0.0 or ts <= 0:
            return None
        if ref_ts_ms > ts and (ref_ts_ms - ts) > max_age_ms:
            return None
        opt_delta = self._last_option_delta.get(opt_key)
        if opt_delta is not None and not (0.20 <= abs(opt_delta) <= 0.80):
            return None
        return px

    def on_book(self, book: BookSnapshot) -> Signal | None:
        if book.bid_prices and book.ask_prices and book.ask_prices[0] > book.bid_prices[0]:
            mid = 0.5 * (book.bid_prices[0] + book.ask_prices[0])
            self._last_spread_bps[book.instrument_key] = ((book.ask_prices[0] - book.bid_prices[0]) / mid) * 10_000.0
        if book.bid_qtys and book.ask_qtys:
            self._last_top_book_qty[book.instrument_key] = int(min(book.bid_qtys[0], book.ask_qtys[0]))
        bid_top5 = sum(book.bid_qtys[:5]) if book.bid_qtys else 0
        ask_top5 = sum(book.ask_qtys[:5]) if book.ask_qtys else 0
        tot_top5 = bid_top5 + ask_top5
        if tot_top5 > 0:
            self._last_obi[book.instrument_key] = (bid_top5 - ask_top5) / float(tot_top5)
            self._last_book_ts_ms[book.instrument_key] = book.ts_ms
        return None

    def _spot_obi_allows(self, direction: str, ref_ts_ms: int, max_opposing_obi: float = 0.45) -> bool:
        """Reject entries pushing directly into a heavy L2 opposing wall when fresh L2 depth exists."""
        if max_opposing_obi <= 0.0 or not self.perp_key:
            return True
        obi = self._last_obi.get(self.perp_key)
        ts = self._last_book_ts_ms.get(self.perp_key, 0)
        if obi is None or ts <= 0 or abs(ref_ts_ms - ts) > 120_000:
            return True
        if direction == "BULL" and obi < -max_opposing_obi:
            return False
        if direction == "BEAR" and obi > max_opposing_obi:
            return False
        return True

    @staticmethod
    def _volume_surge_ok(candles: deque[Candle], min_vol_mult: float) -> bool:
        """Confirm relative bar volume surge; fail closed when volume data is missing."""
        if min_vol_mult <= 0.0:
            return True
        if len(candles) < 12:
            return False
        cur = candles[-1]
        if cur.volume <= 0:
            return False
        hist = list(candles)[-21:-1]
        nonzero = [c.volume for c in hist if c.volume > 0]
        if len(nonzero) < 5:
            return False
        avg_v = sum(nonzero) / float(len(nonzero))
        return avg_v > 0.0 and cur.volume >= min_vol_mult * avg_v

    def _spread_ok(self, key: str) -> bool:
        cap = self.exit_plan.max_spread_bps
        if cap is None:
            return True
        cur = self._last_spread_bps.get(key)
        return cur is not None and cur <= cap

    def _depth_ok(self, key: str) -> bool:
        floor = self.exit_plan.min_top_book_qty
        if floor is None or floor <= 0:
            return True
        cur = self._last_top_book_qty.get(key)
        return cur is not None and cur >= floor

    def _session_ok(self, ts_ms: int) -> bool:
        """Check per-strategy UTC trading window and weekend filter."""
        if self.allow_weekends and self.session_start_utc <= 0 and self.session_end_utc >= 24:
            return True
        dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC)
        if not self.allow_weekends and dt.weekday() >= 5:
            return False
        if self.session_start_utc < self.session_end_utc:
            return self.session_start_utc <= dt.hour < self.session_end_utc
        if self.session_start_utc > self.session_end_utc:
            return dt.hour >= self.session_start_utc or dt.hour < self.session_end_utc
        return True

    def _is_dead_bar(self, candle: Candle) -> bool:
        """Return True for flat zero-volume bars emitted when traditional commodity venues are closed."""
        return (
            not self.allow_weekends
            and candle.open == candle.high == candle.low == candle.close
            and candle.volume <= 0
        )

    def _accept_perp_candle(self, candle: Candle) -> bool:
        if candle.instrument_key != self.perp_key or candle.timeframe_sec != self.timeframe_sec:
            return False
        return not self._is_dead_bar(candle)

    def _compute_basis_bps(self) -> float | None:
        # Price extension from an EMA is not a mark/spot observation.
        mark, spot = self._last_mark_price, self._last_spot_price
        # Require both legs to refresh before the next sample. Warmup restores live quotes.
        self._last_mark_price = self._last_spot_price = 0.0
        if not (math.isfinite(mark) and math.isfinite(spot) and mark > 0 and spot > 0):
            self._last_scan_state = "Waiting for mark and spot"
            return None
        return (mark - spot) / spot * 10_000.0

    def _resolve_adaptive_exit_plan(self, spot_close: float) -> tuple[ExitPlan, float, float]:
        """Scale this strategy's ExitPlan dynamically using live 14-bar ATR% vs its empirical baseline.

        Tightens targets/SL/trail in calm regimes so positions resolve cleanly instead of clogging slots,
        and widens smoothly within bounded limits in volatile regimes to avoid noise stop-outs.
        """
        base = self.exit_plan
        if spot_close <= 0.0 or len(self._candles) < 15:
            return base, 1.0, 0.0
        cur_atr = atr_value(self._candles, 14)
        cur_atr_pct = (cur_atr / spot_close) if cur_atr > 0.0 else 0.0
        baseline = EMPIRICAL_MEDIAN_ATR_PCT.get((self.underlying, self.timeframe_sec))
        if cur_atr_pct <= 0.0 or not baseline or baseline <= 0.0:
            return base, 1.0, cur_atr_pct

        is_opt = self.instrument_type == "OPTIONS"
        lo_mult, hi_mult = (0.75, 1.20) if is_opt else (0.85, 1.20)
        vol_ratio = max(lo_mult, min(hi_mult, cur_atr_pct / baseline))
        digits = 4 if is_opt else 5

        dyn_sl = round(base.sl_pct * vol_ratio, digits)
        dyn_tgt = round(base.target_pct * vol_ratio, digits)
        dyn_tra = (
            round(base.trail_activate_pct * vol_ratio, digits)
            if base.trail_activate_pct is not None
            else None
        )
        dyn_trs = (
            round(base.trail_step_pct * vol_ratio, digits)
            if base.trail_step_pct is not None
            else None
        )
        resolved = ExitPlan(
            sl_pct=dyn_sl,
            target_pct=dyn_tgt,
            trail_activate_pct=dyn_tra,
            trail_step_pct=dyn_trs,
            max_hold_min=base.max_hold_min,
            max_spread_bps=base.max_spread_bps,
            auto_be_r=base.auto_be_r,
            min_top_book_qty=base.min_top_book_qty,
            partial_tp_r=base.partial_tp_r,
            partial_tp_frac=base.partial_tp_frac,
        )
        return resolved, round(vol_ratio, 3), cur_atr_pct

    def _direction_allowed(self, side: str) -> bool:
        if self.allowed_directions == "LONG":
            return side.upper() == "BUY"
        if self.allowed_directions == "SHORT":
            return side.upper() == "SELL"
        return True

    def _emit(
        self,
        *,
        instrument_key: str,
        side: str,
        direction: str,
        ref_price: float,
        ts_ms: int,
        reason: str,
    ) -> Signal | None:
        if self._warming:
            return None
        if ref_price <= 0.0 or not instrument_key:
            self._last_scan_state = "No valid contract price"
            return None
        for allowed, label in (
            (self._direction_allowed(side), "Direction disabled"),
            (self._spread_ok(instrument_key), "Spread above limit"),
            (self._depth_ok(instrument_key), "Insufficient depth"),
            (self._session_ok(ts_ms), "Outside session"),
        ):
            if not allowed:
                self._last_scan_state = label
                return None
        self._bars_since_signal = 0
        spot_close = self._candles[-1].close if self._candles else ref_price
        resolved_ep, vol_ratio, cur_atr_pct = self._resolve_adaptive_exit_plan(spot_close)
        return Signal(
            signal_id=f"sig_{uuid.uuid4().hex[:12]}",
            strategy_id=self.strategy_id,
            instrument_key=instrument_key,
            side=side,
            qty=self.qty,
            ref_price=ref_price,
            ts_ms=ts_ms,
            meta={
                "reason": reason,
                "order_type": self.order_type,
                "size_mult": f"{self.size_mult:.3f}",
                "btc_gate": self.btc_gate,
                "funding_rate": f"{self._last_funding_rate:.6f}",
                "vol_ratio": f"{vol_ratio:.3f}",
                "atr_pct": f"{cur_atr_pct * 100.0:.3f}%",
                "spot_obi": f"{self._last_obi.get(self.perp_key, 0.0):+.3f}",
                "opt_delta": (
                    f"{self._last_option_delta[instrument_key]:+.3f}"
                    if instrument_key in self._last_option_delta
                    else ""
                ),
                "opt_iv": (
                    f"{self._last_option_iv[instrument_key]:.3f}"
                    if instrument_key in self._last_option_iv
                    else ""
                ),
            },
            exit_plan=resolved_ep,
            underlying=self.underlying,
            direction=direction,
            instrument_type=self.instrument_type,
        )


class FuturesTrendBreakoutStrategy(_BaseCryptoCartridge):
    """Perpetual Futures trend-following Donchian breakout aligned with EMA slope."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.014,
        target_pct=0.032,
        trail_activate_pct=0.012,
        trail_step_pct=0.006,
        max_hold_min=240,
        max_spread_bps=30.0,
    )

    def __init__(
        self,
        *,
        fast_ema: int = 9,
        slow_ema: int = 21,
        breakout_lookback: int = 12,
        min_atr_pct: float = 0.0015,
        max_funding_abs: float = 0.0008,
        max_ext_atr: float = 2.2,
        min_vol_mult: float = 0.0,
        min_body_atr: float = 0.0,
        max_opposing_obi: float = 0.45,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.fast_ema = int(fast_ema)
        self.slow_ema = int(slow_ema)
        self.breakout_lookback = int(breakout_lookback)
        self.min_atr_pct = float(min_atr_pct)
        self.max_funding_abs = float(max_funding_abs)
        self.max_ext_atr = float(max_ext_atr)
        self.min_vol_mult = float(min_vol_mult)
        self.min_body_atr = float(min_body_atr)
        self.max_opposing_obi = float(max_opposing_obi)

    def on_candle(self, candle: Candle) -> Signal | None:
        if candle.instrument_key != self.perp_key or candle.timeframe_sec != self.timeframe_sec:
            return None
        if self._is_dead_bar(candle):
            self._last_scan_state = "Flat zero-volume bar"
            return None
        self._bars_since_signal += 1
        prev_candles = deque(self._candles)
        self._candles.append(candle)
        if len(prev_candles) < max(self.slow_ema, self.breakout_lookback, 15):
            self._last_scan_state = "Warming up EMA and channel"
            return None
        if self._bars_since_signal < self.cooldown_bars:
            self._last_scan_state = "Cooldown"
            return None

        closes = [c.close for c in self._candles]
        ef = ema_series(closes, self.fast_ema)
        es = ema_series(closes, self.slow_ema)
        atr = atr_value(self._candles, 14)
        if candle.close <= 0.0 or (atr / candle.close) < self.min_atr_pct:
            self._last_scan_state = "Invalid close or ATR below minimum"
            return None
        hi, lo = donchian_channel(prev_candles, self.breakout_lookback)
        trend = "Bull" if ef > es else "Bear"
        if self.max_ext_atr > 0.0 and atr > 0.0 and abs(candle.close - es) > self.max_ext_atr * atr:
            self._last_scan_state = f"Extended ({abs(candle.close - es) / atr:.1f} ATR)"
            return None
        if not self._volume_surge_ok(self._candles, self.min_vol_mult):
            self._last_scan_state = f"EMA {trend} · Low Vol"
            return None
        body = candle.close - candle.open
        self._last_scan_state = f"EMA {trend} · Ch [{lo:.2f}..{hi:.2f}]"

        if (
            candle.close > hi
            and ef > es
            and body >= self.min_body_atr * atr
            and self._last_funding_rate <= self.max_funding_abs
            and self._spot_obi_allows("BULL", candle.ts_ms, self.max_opposing_obi)
        ):
            return self._emit(
                instrument_key=self.perp_key,
                side="BUY",
                direction="BULL",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_donchian_breakout_long",
            )
        if (
            candle.close < lo
            and ef < es
            and -body >= self.min_body_atr * atr
            and self._last_funding_rate >= -self.max_funding_abs
            and self._spot_obi_allows("BEAR", candle.ts_ms, self.max_opposing_obi)
        ):
            return self._emit(
                instrument_key=self.perp_key,
                side="SELL",
                direction="BEAR",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_donchian_breakout_short",
            )
        missed = "Inside channel" if lo <= candle.close <= hi else "Trend, body, funding or book mismatch"
        self._last_scan_state += f" · {missed}"
        return None


class FuturesVWAPMeanReversionStrategy(_BaseCryptoCartridge):
    """Perpetual Futures VWAP z-score & RSI exhaustion mean-reversion fade."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.011,
        target_pct=0.022,
        trail_activate_pct=0.010,
        trail_step_pct=0.005,
        max_hold_min=150,
        max_spread_bps=30.0,
    )

    def __init__(
        self,
        *,
        vwap_lookback: int = 24,
        zscore_entry: float = 1.8,
        rsi_period: int = 14,
        rsi_oversold: float = 32.0,
        rsi_overbought: float = 68.0,
        require_reversal_bar: int = 1,
        max_ema_gap_pct: float = 0.0,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.vwap_lookback = int(vwap_lookback)
        self.zscore_entry = float(zscore_entry)
        self.rsi_period = int(rsi_period)
        self.rsi_oversold = float(rsi_oversold)
        self.rsi_overbought = float(rsi_overbought)
        self.require_reversal_bar = bool(int(require_reversal_bar))
        self.max_ema_gap_pct = float(max_ema_gap_pct)

    def on_candle(self, candle: Candle) -> Signal | None:
        if not self._accept_perp_candle(candle):
            return None
        self._bars_since_signal += 1
        self._candles.append(candle)
        if len(self._candles) < max(self.vwap_lookback, self.rsi_period + 2, 24):
            return None
        if self._bars_since_signal < self.cooldown_bars:
            return None

        vwap, std = vwap_and_std(self._candles, self.vwap_lookback)
        if vwap <= 0.0 or std <= 0.0 or (std / vwap) < 0.0003:
            return None
        closes = [c.close for c in self._candles]
        if self.max_ema_gap_pct > 0.0:
            ef = ema_series(closes, 9)
            es = ema_series(closes, 21)
            if candle.close > 0.0 and abs(ef - es) / candle.close > self.max_ema_gap_pct:
                return None

        z = (candle.close - vwap) / std
        rsi = rsi_value(closes, self.rsi_period)
        self._last_scan_state = f"VWAP Z={z:+.2f} · RSI={rsi:.0f}"

        if (
            z <= -self.zscore_entry
            and rsi <= self.rsi_oversold
            and not (self.require_reversal_bar and candle.close <= candle.open)
        ):
            return self._emit(
                instrument_key=self.perp_key,
                side="BUY",
                direction="BULL",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_vwap_reversion_long",
            )
        if (
            z >= self.zscore_entry
            and rsi >= self.rsi_overbought
            and not (self.require_reversal_bar and candle.close >= candle.open)
        ):
            return self._emit(
                instrument_key=self.perp_key,
                side="SELL",
                direction="BEAR",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_vwap_reversion_short",
            )
        return None


class FuturesVolatilitySqueezeStrategy(_BaseCryptoCartridge):
    """Perpetual Futures Bollinger-squeeze expansion breakout for volatile altcoins & macro RWAs."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.016,
        target_pct=0.036,
        trail_activate_pct=0.014,
        trail_step_pct=0.007,
        max_hold_min=240,
        max_spread_bps=35.0,
    )

    def __init__(
        self,
        *,
        bb_period: int = 20,
        squeeze_bw_max: float = 0.025,
        squeeze_quantile: float = 0.0,
        quantile_lookback: int = 100,
        band_mult: float = 1.6,
        squeeze_expiry_bars: int = 8,
        min_vol_mult: float = 0.0,
        max_opposing_obi: float = 0.45,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.bb_period = int(bb_period)
        self.squeeze_bw_max = float(squeeze_bw_max)
        self.squeeze_quantile = float(squeeze_quantile)
        self.quantile_lookback = max(20, int(quantile_lookback))
        self.band_mult = float(band_mult)
        self.squeeze_expiry_bars = max(1, int(squeeze_expiry_bars))
        self.min_vol_mult = float(min_vol_mult)
        self.max_opposing_obi = float(max_opposing_obi)
        self._bw_hist: deque[float] = deque(maxlen=max(120, self.quantile_lookback + 5))

    def on_candle(self, candle: Candle) -> Signal | None:
        if not self._accept_perp_candle(candle):
            if candle.instrument_key == self.perp_key and candle.timeframe_sec == self.timeframe_sec:
                self._last_scan_state = "Flat zero-volume bar"
            return None
        self._bars_since_signal += 1
        self._candles.append(candle)
        if len(self._candles) < self.bb_period + 2:
            self._last_scan_state = "Warming up Bollinger bands"
            return None

        closes = [c.close for c in self._candles]
        mid, std, bw = bollinger_bandwidth(closes[:-1], self.bb_period)
        if bw > 0.0:
            self._bw_hist.append(bw)
        eff_bw_max = self.squeeze_bw_max
        if self.squeeze_quantile > 0.0:
            min_q_bars = min(20, self.quantile_lookback)
            if len(self._bw_hist) < min_q_bars:
                self._last_scan_state = f"BB Q-Warmup ({len(self._bw_hist)}/{min_q_bars})"
                return None
            win = sorted(list(self._bw_hist)[-self.quantile_lookback :])
            pos = max(0.0, min(1.0, self.squeeze_quantile)) * (len(win) - 1)
            lo_i = int(math.floor(pos))
            hi_i = int(math.ceil(pos))
            eff_bw_max = win[lo_i] + (win[hi_i] - win[lo_i]) * (pos - lo_i)
        in_squeeze = self._update_squeeze_window(bw, eff_bw_max, self.squeeze_expiry_bars)
        self._last_scan_state = (
            f"Squeeze Armed ({self._squeeze_bars_ago}b)" if in_squeeze else f"BB BW={bw * 100:.2f}%"
        )
        if not in_squeeze or self._bars_since_signal < self.cooldown_bars or std <= 0.0:
            return None
        if not self._volume_surge_ok(self._candles, self.min_vol_mult):
            self._last_scan_state = "Volume below surge threshold"
            return None

        if (
            candle.close > mid + self.band_mult * std
            and self._spot_obi_allows("BULL", candle.ts_ms, self.max_opposing_obi)
        ):
            self._squeeze_bars_ago = None
            return self._emit(
                instrument_key=self.perp_key,
                side="BUY",
                direction="BULL",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_squeeze_expansion_long",
            )
        if (
            candle.close < mid - self.band_mult * std
            and self._spot_obi_allows("BEAR", candle.ts_ms, self.max_opposing_obi)
        ):
            self._squeeze_bars_ago = None
            return self._emit(
                instrument_key=self.perp_key,
                side="SELL",
                direction="BEAR",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_squeeze_expansion_short",
            )
        return None


class OptionsDirectionalMomentumStrategy(_BaseCryptoCartridge):
    """Options buyer (ATM CE on bull impulse, ATM PE on bear impulse) driven by perp EMA+ATR."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.22,
        target_pct=0.45,
        trail_activate_pct=0.18,
        trail_step_pct=0.08,
        max_hold_min=120,
        max_spread_bps=120.0,
    )

    def __init__(
        self,
        *,
        fast_ema: int = 8,
        slow_ema: int = 21,
        impulse_atr_mult: float = 0.85,
        max_impulse_atr_mult: float = 2.2,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.fast_ema = int(fast_ema)
        self.slow_ema = int(slow_ema)
        self.impulse_atr_mult = float(impulse_atr_mult)
        self.max_impulse_atr_mult = float(max_impulse_atr_mult)

    def on_candle(self, candle: Candle) -> Signal | None:
        if candle.instrument_key != self.perp_key or candle.timeframe_sec != self.timeframe_sec:
            return None
        if self._is_dead_bar(candle):
            return None
        self._bars_since_signal += 1
        self._candles.append(candle)
        if len(self._candles) < self.slow_ema + 2 or self._bars_since_signal < self.cooldown_bars:
            return None

        closes = [c.close for c in self._candles]
        ef = ema_series(closes, self.fast_ema)
        es = ema_series(closes, self.slow_ema)
        atr = atr_value(self._candles, 14)
        body = candle.close - candle.open
        if atr <= 0.0:
            return None
        trend = "Bull" if ef > es else "Bear"
        if self.max_impulse_atr_mult > 0.0 and abs(body) > self.max_impulse_atr_mult * atr:
            self._last_scan_state = f"Blow-off ({abs(body) / atr:.1f} ATR)"
            return None
        self._last_scan_state = f"EMA {trend} · Body={body / atr:+.2f} ATR"

        if body >= self.impulse_atr_mult * atr and ef > es and self._spot_obi_allows("BULL", candle.ts_ms):
            opt_price = self._fresh_option_price(self.ce_key, candle.ts_ms)
            if opt_price is None:
                return None
            return self._emit(
                instrument_key=self.ce_key,
                side="BUY",
                direction="BULL",
                ref_price=opt_price,
                ts_ms=candle.ts_ms,
                reason="opt_directional_momentum_ce",
            )
        if body <= -self.impulse_atr_mult * atr and ef < es and self._spot_obi_allows("BEAR", candle.ts_ms):
            opt_price = self._fresh_option_price(self.pe_key, candle.ts_ms)
            if opt_price is None:
                return None
            return self._emit(
                instrument_key=self.pe_key,
                side="BUY",
                direction="BEAR",
                ref_price=opt_price,
                ts_ms=candle.ts_ms,
                reason="opt_directional_momentum_pe",
            )
        return None


class OptionsSqueezeBreakoutStrategy(_BaseCryptoCartridge):
    """Options gamma buyer on volatility-squeeze breakout (ATM CE or PE on BTC, ETH, XAUT)."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.25,
        target_pct=0.60,
        trail_activate_pct=0.24,
        trail_step_pct=0.10,
        max_hold_min=120,
        max_spread_bps=160.0,
        auto_be_r=0.90,
    )

    def __init__(
        self,
        *,
        bb_period: int = 20,
        squeeze_bw_max: float = 0.028,
        band_mult: float = 1.5,
        squeeze_expiry_bars: int = 6,
        min_vol_mult: float = 0.0,
        min_body_atr: float = 0.0,
        max_opposing_obi: float = 0.45,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.bb_period = int(bb_period)
        self.squeeze_bw_max = float(squeeze_bw_max)
        self.band_mult = float(band_mult)
        self.squeeze_expiry_bars = max(1, int(squeeze_expiry_bars))
        self.min_vol_mult = float(min_vol_mult)
        self.min_body_atr = float(min_body_atr)
        self.max_opposing_obi = float(max_opposing_obi)

    def on_candle(self, candle: Candle) -> Signal | None:
        if candle.instrument_key != self.perp_key or candle.timeframe_sec != self.timeframe_sec:
            return None
        if self._is_dead_bar(candle):
            return None
        self._bars_since_signal += 1
        self._candles.append(candle)
        if len(self._candles) < self.bb_period + 2:
            return None

        closes = [c.close for c in self._candles]
        mid, std, bw = bollinger_bandwidth(closes[:-1], self.bb_period)
        in_squeeze = self._update_squeeze_window(bw, self.squeeze_bw_max, self.squeeze_expiry_bars)
        self._last_scan_state = (
            f"Opt Squeeze Armed ({self._squeeze_bars_ago}b)" if in_squeeze else f"BB BW={bw * 100:.2f}%"
        )
        if not in_squeeze or self._bars_since_signal < self.cooldown_bars or std <= 0.0:
            return None
        atr = atr_value(self._candles, 14)
        if not self._volume_surge_ok(self._candles, self.min_vol_mult):
            return None
        body = candle.close - candle.open
        min_body = self.min_body_atr * atr if atr > 0.0 else 0.0

        if (
            candle.close > mid + self.band_mult * std
            and body >= min_body
            and self._spot_obi_allows("BULL", candle.ts_ms, self.max_opposing_obi)
        ):
            self._squeeze_bars_ago = None
            opt_price = self._fresh_option_price(self.ce_key, candle.ts_ms)
            if opt_price is None:
                return None
            return self._emit(
                instrument_key=self.ce_key,
                side="BUY",
                direction="BULL",
                ref_price=opt_price,
                ts_ms=candle.ts_ms,
                reason="opt_gamma_squeeze_ce",
            )
        if (
            candle.close < mid - self.band_mult * std
            and -body >= min_body
            and self._spot_obi_allows("BEAR", candle.ts_ms, self.max_opposing_obi)
        ):
            self._squeeze_bars_ago = None
            opt_price = self._fresh_option_price(self.pe_key, candle.ts_ms)
            if opt_price is None:
                return None
            return self._emit(
                instrument_key=self.pe_key,
                side="BUY",
                direction="BEAR",
                ref_price=opt_price,
                ts_ms=candle.ts_ms,
                reason="opt_gamma_squeeze_pe",
            )
        return None


class FuturesTrendPullbackStrategy(_BaseCryptoCartridge):
    """Perpetual Futures trend-continuation pullback buyer/seller aligned with multi-EMA stack."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.025,
        target_pct=0.060,
        trail_activate_pct=0.020,
        trail_step_pct=0.010,
        max_hold_min=480,
        max_spread_bps=30.0,
    )

    def __init__(
        self,
        *,
        fast_ema: int = 9,
        slow_ema: int = 21,
        trend_ema: int = 50,
        rsi_period: int = 14,
        rsi_buy_max: float = 48.0,
        rsi_sell_min: float = 52.0,
        min_atr_pct: float = 0.0012,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.fast_ema = int(fast_ema)
        self.slow_ema = int(slow_ema)
        self.trend_ema = int(trend_ema)
        self.rsi_period = int(rsi_period)
        self.rsi_buy_max = float(rsi_buy_max)
        self.rsi_sell_min = float(rsi_sell_min)
        self.min_atr_pct = float(min_atr_pct)

    def on_candle(self, candle: Candle) -> Signal | None:
        if candle.instrument_key != self.perp_key or candle.timeframe_sec != self.timeframe_sec:
            return None
        if self._is_dead_bar(candle):
            return None
        self._bars_since_signal += 1
        self._candles.append(candle)
        if len(self._candles) < max(self.trend_ema + 5, self.rsi_period + 2):
            return None
        if self._bars_since_signal < self.cooldown_bars:
            return None

        closes = [c.close for c in self._candles]
        ef = ema_series(closes, self.fast_ema)
        es = ema_series(closes, self.slow_ema)
        et = ema_series(closes, self.trend_ema)
        atr = atr_value(self._candles, 14)
        rsi = rsi_value(closes, self.rsi_period)
        if candle.close <= 0.0 or (atr / candle.close) < self.min_atr_pct:
            self._last_scan_state = "Low ATR Chop"
            return None

        stack = "Up" if ef > es > et else ("Down" if ef < es < et else "Mixed")
        self._last_scan_state = f"EMA {stack} · RSI={rsi:.0f}"

        if ef > es > et and candle.low <= ef * 1.001 and candle.close > candle.open and rsi <= self.rsi_buy_max:
            return self._emit(
                instrument_key=self.perp_key,
                side="BUY",
                direction="BULL",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_trend_pullback_long",
            )
        if ef < es < et and candle.high >= ef * 0.999 and candle.close < candle.open and rsi >= self.rsi_sell_min:
            return self._emit(
                instrument_key=self.perp_key,
                side="SELL",
                direction="BEAR",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_trend_pullback_short",
            )
        return None


class OptionsTrendBreakoutStrategy(_BaseCryptoCartridge):
    """15m high-conviction Option buyer: Donchian breakout + EMA alignment + volume/OBI expansion."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.28,
        target_pct=0.72,
        trail_activate_pct=0.26,
        trail_step_pct=0.11,
        max_hold_min=180,
        max_spread_bps=160.0,
        auto_be_r=0.95,
    )

    def __init__(
        self,
        *,
        fast_ema: int = 8,
        slow_ema: int = 21,
        breakout_lookback: int = 12,
        min_atr_pct: float = 0.0024,
        min_body_atr: float = 0.45,
        min_vol_mult: float = 1.25,
        max_opposing_obi: float = 0.45,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.fast_ema = int(fast_ema)
        self.slow_ema = int(slow_ema)
        self.breakout_lookback = int(breakout_lookback)
        self.min_atr_pct = float(min_atr_pct)
        self.min_body_atr = float(min_body_atr)
        self.min_vol_mult = float(min_vol_mult)
        self.max_opposing_obi = float(max_opposing_obi)

    def on_candle(self, candle: Candle) -> Signal | None:
        if not self._accept_perp_candle(candle):
            return None
        self._bars_since_signal += 1
        prev_candles = deque(self._candles)
        self._candles.append(candle)
        if len(prev_candles) < max(self.slow_ema, self.breakout_lookback, 20):
            return None
        if self._bars_since_signal < self.cooldown_bars:
            return None

        closes = [c.close for c in self._candles]
        ef = ema_series(closes, self.fast_ema)
        es = ema_series(closes, self.slow_ema)
        atr = atr_value(self._candles, 14)
        if candle.close <= 0.0 or atr <= 0.0 or (atr / candle.close) < self.min_atr_pct:
            self._last_scan_state = "Low ATR Chop"
            return None
        hi, lo = donchian_channel(prev_candles, self.breakout_lookback)
        trend = "Bull" if ef > es else "Bear"
        if not self._volume_surge_ok(self._candles, self.min_vol_mult):
            self._last_scan_state = f"Opt {trend} · Low Vol"
            return None
        body = candle.close - candle.open
        self._last_scan_state = f"Opt {trend} · Ch [{lo:.2f}..{hi:.2f}]"

        if (
            candle.close > hi
            and ef > es
            and body >= self.min_body_atr * atr
            and self._spot_obi_allows("BULL", candle.ts_ms, self.max_opposing_obi)
        ):
            opt_price = self._fresh_option_price(self.ce_key, candle.ts_ms)
            if opt_price is None:
                return None
            return self._emit(
                instrument_key=self.ce_key,
                side="BUY",
                direction="BULL",
                ref_price=opt_price,
                ts_ms=candle.ts_ms,
                reason="opt_trend_breakout_ce",
            )
        if (
            candle.close < lo
            and ef < es
            and -body >= self.min_body_atr * atr
            and self._spot_obi_allows("BEAR", candle.ts_ms, self.max_opposing_obi)
        ):
            opt_price = self._fresh_option_price(self.pe_key, candle.ts_ms)
            if opt_price is None:
                return None
            return self._emit(
                instrument_key=self.pe_key,
                side="BUY",
                direction="BEAR",
                ref_price=opt_price,
                ts_ms=candle.ts_ms,
                reason="opt_trend_breakout_pe",
            )
        return None


class FuturesInsideBarBreakoutStrategy(_BaseCryptoCartridge):
    """HTF Inside-Bar compression breakout (BTC/ETH 4h Bang-On Chart Pattern Core)."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.036,
        target_pct=0.072,
        trail_activate_pct=0.0,
        trail_step_pct=0.0,
        max_hold_min=2880,
        max_spread_bps=30.0,
    )

    def __init__(
        self,
        *,
        min_vol_mult: float = 1.15,
        min_mother_atr: float = 0.50,
        max_opposing_obi: float = 0.45,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.min_vol_mult = float(min_vol_mult)
        self.min_mother_atr = float(min_mother_atr)
        self.max_opposing_obi = float(max_opposing_obi)

    def on_candle(self, candle: Candle) -> Signal | None:
        if candle.instrument_key != self.perp_key or candle.timeframe_sec != self.timeframe_sec:
            return None
        if self._is_dead_bar(candle):
            self._last_scan_state = "Flat zero-volume bar"
            return None
        self._bars_since_signal += 1
        self._candles.append(candle)
        if len(self._candles) < 16 or self._bars_since_signal < self.cooldown_bars:
            self._last_scan_state = "Cooldown" if self._bars_since_signal < self.cooldown_bars else "Warming up"
            return None

        mother = self._candles[-3]
        inside = self._candles[-2]
        is_inside = inside.high < mother.high and inside.low > mother.low
        atr = atr_value(self._candles, 14)
        mother_rng = mother.high - mother.low
        self._last_scan_state = (
            f"Inside Bar [{mother.low:.2f}..{mother.high:.2f}]"
            if is_inside
            else f"Scanning ({len(self._candles)}b)"
        )
        if not is_inside or atr <= 0.0 or mother_rng < (self.min_mother_atr * atr):
            self._last_scan_state = "No inside bar" if not is_inside else "Mother range or ATR too low"
            return None
        if not self._volume_surge_ok(self._candles, self.min_vol_mult):
            self._last_scan_state = "Inside Bar · Low Vol"
            return None

        if (
            candle.close > mother.high
            and self._spot_obi_allows("BULL", candle.ts_ms, self.max_opposing_obi)
        ):
            return self._emit(
                instrument_key=self.perp_key,
                side="BUY",
                direction="BULL",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_inside_bar_breakout_long",
            )
        if (
            candle.close < mother.low
            and self._spot_obi_allows("BEAR", candle.ts_ms, self.max_opposing_obi)
        ):
            return self._emit(
                instrument_key=self.perp_key,
                side="SELL",
                direction="BEAR",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_inside_bar_breakout_short",
            )
        missed = "No confirmed mother-bar breakout"
        self._last_scan_state += f" · {missed}"
        return None


class FuturesFakeoutTrapStrategy(_BaseCryptoCartridge):
    """2-bar failed Donchian/liquidation-cluster breakout trap (SLVON/DOGE 2h SHADOW Core)."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.029,
        target_pct=0.087,
        trail_activate_pct=0.024,
        trail_step_pct=0.019,
        max_hold_min=2160,
        max_spread_bps=35.0,
    )

    def __init__(
        self,
        *,
        channel_lookback: int = 20,
        min_sweep_atr: float = 0.15,
        max_opposing_obi: float = 0.50,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.channel_lookback = max(5, int(channel_lookback))
        self.min_sweep_atr = float(min_sweep_atr)
        self.max_opposing_obi = float(max_opposing_obi)

    def on_candle(self, candle: Candle) -> Signal | None:
        if candle.instrument_key != self.perp_key or candle.timeframe_sec != self.timeframe_sec:
            return None
        if self._is_dead_bar(candle):
            self._last_scan_state = "Flat zero-volume bar"
            return None
        self._bars_since_signal += 1
        self._candles.append(candle)
        if len(self._candles) < self.channel_lookback + 3 or self._bars_since_signal < self.cooldown_bars:
            self._last_scan_state = "Cooldown" if self._bars_since_signal < self.cooldown_bars else "Warming up"
            return None

        hist = list(self._candles)
        prior_window = deque(hist[-(self.channel_lookback + 2) : -2])
        ch_hi, ch_lo = donchian_channel(prior_window, self.channel_lookback)
        prev = hist[-2]
        atr = atr_value(self._candles, 14)
        min_sweep = self.min_sweep_atr * atr if atr > 0.0 else 0.0
        self._last_scan_state = f"Trap Ch [{ch_lo:.2f}..{ch_hi:.2f}]"

        if (
            prev.high >= ch_hi + min_sweep
            and candle.close < ch_hi
            and candle.close < candle.open
            and self._spot_obi_allows("BEAR", candle.ts_ms, self.max_opposing_obi)
        ):
            return self._emit(
                instrument_key=self.perp_key,
                side="SELL",
                direction="BEAR",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_fakeout_trap_short",
            )
        if (
            prev.low <= ch_lo - min_sweep
            and candle.close > ch_lo
            and candle.close > candle.open
            and self._spot_obi_allows("BULL", candle.ts_ms, self.max_opposing_obi)
        ):
            return self._emit(
                instrument_key=self.perp_key,
                side="BUY",
                direction="BULL",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_fakeout_trap_long",
            )
        return None


class FuturesBasisSpotFadeStrategy(_BaseCryptoCartridge):
    """Perpetual vs Spot basis z-score mean-reversion fade (SLVON 1h & XAUT 4h RWA Diamonds)."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.020,
        target_pct=0.060,
        trail_activate_pct=0.017,
        trail_step_pct=0.013,
        max_hold_min=1440,
        max_spread_bps=35.0,
    )

    def __init__(
        self,
        *,
        basis_lookback: int = 48,
        zscore_entry: float = 1.75,
        min_abs_basis_bps: float = 8.0,
        require_reversal_bar: int = 1,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.basis_lookback = max(12, int(basis_lookback))
        self.zscore_entry = float(zscore_entry)
        self.min_abs_basis_bps = float(min_abs_basis_bps)
        self.require_reversal_bar = bool(int(require_reversal_bar))

    def on_candle(self, candle: Candle) -> Signal | None:
        if not self._accept_perp_candle(candle):
            if candle.instrument_key == self.perp_key and candle.timeframe_sec == self.timeframe_sec:
                self._last_scan_state = "Flat zero-volume bar"
            return None
        self._bars_since_signal += 1
        self._candles.append(candle)

        basis_bps = self._compute_basis_bps()
        if basis_bps is None:
            return None
        self._basis_hist.append(basis_bps)
        if len(self._basis_hist) < self.basis_lookback or self._bars_since_signal < self.cooldown_bars:
            self._last_scan_state = f"Basis Warmup ({len(self._basis_hist)}/{self.basis_lookback})"
            return None

        win = list(self._basis_hist)[-self.basis_lookback :]
        mean_b = sum(win) / float(len(win))
        var_b = sum((x - mean_b) ** 2 for x in win) / float(len(win))
        std_b = math.sqrt(var_b)
        z = (basis_bps - mean_b) / std_b if std_b > 1e-6 else 0.0
        self._last_scan_state = f"Basis={basis_bps:+.1f}bp · Z={z:+.2f}"

        if z >= self.zscore_entry and basis_bps >= self.min_abs_basis_bps:
            if self.require_reversal_bar and candle.close >= candle.open:
                self._last_scan_state = "Bearish reversal required"
                return None
            return self._emit(
                instrument_key=self.perp_key,
                side="SELL",
                direction="BEAR",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_basis_spot_fade_short",
            )
        if z <= -self.zscore_entry and basis_bps <= -self.min_abs_basis_bps:
            if self.require_reversal_bar and candle.close <= candle.open:
                self._last_scan_state = "Bullish reversal required"
                return None
            return self._emit(
                instrument_key=self.perp_key,
                side="BUY",
                direction="BULL",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_basis_spot_fade_long",
            )
        missed = f"Need |Z| ≥ {self.zscore_entry:g} and |basis| ≥ {self.min_abs_basis_bps:g}bp"
        self._last_scan_state += f" · {missed}"
        return None


class FuturesFundingCLVFadeStrategy(_BaseCryptoCartridge):
    """Crowded funding-rate z-score + 4-bar Close Location Value absorption fade (DOGE 1h Diamond)."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.029,
        target_pct=0.058,
        trail_activate_pct=0.014,
        trail_step_pct=0.009,
        max_hold_min=1440,
        max_spread_bps=35.0,
    )

    def __init__(
        self,
        *,
        funding_lookback: int = 48,
        zscore_entry: float = 1.50,
        min_abs_funding: float = 0.00020,
        clv_ema_period: int = 4,
        clv_thresh: float = 0.15,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.funding_lookback = max(12, int(funding_lookback))
        self.zscore_entry = float(zscore_entry)
        self.min_abs_funding = float(min_abs_funding)
        self.clv_ema_period = max(2, int(clv_ema_period))
        self.clv_thresh = float(clv_thresh)

    def on_candle(self, candle: Candle) -> Signal | None:
        if candle.instrument_key != self.perp_key or candle.timeframe_sec != self.timeframe_sec:
            return None
        if self._is_dead_bar(candle):
            self._last_scan_state = "Flat zero-volume bar"
            return None
        self._bars_since_signal += 1
        self._candles.append(candle)
        self._funding_hist.append(self._last_funding_rate)
        if (
            len(self._candles) < max(16, self.clv_ema_period + 2)
            or len(self._funding_hist) < self.funding_lookback
            or self._bars_since_signal < self.cooldown_bars
        ):
            self._last_scan_state = f"Funding Warmup ({len(self._funding_hist)}/{self.funding_lookback})"
            return None

        win = list(self._funding_hist)[-self.funding_lookback :]
        mean_f = sum(win) / float(len(win))
        var_f = sum((x - mean_f) ** 2 for x in win) / float(len(win))
        std_f = math.sqrt(var_f)
        fr = self._last_funding_rate
        z_f = (fr - mean_f) / std_f if std_f > 1e-9 else 0.0

        clvs = [
            (((c.close - c.low) - (c.high - c.close)) / (c.high - c.low)) if (c.high > c.low) else 0.0
            for c in list(self._candles)[-max(16, self.clv_ema_period * 3) :]
        ]
        clv_ema = ema_series(clvs, self.clv_ema_period)
        self._last_scan_state = f"FundZ={z_f:+.2f} · CLV={clv_ema:+.2f}"

        crowded_long = (z_f >= self.zscore_entry or fr >= self.min_abs_funding) and clv_ema <= -self.clv_thresh
        crowded_short = (z_f <= -self.zscore_entry or fr <= -self.min_abs_funding) and clv_ema >= self.clv_thresh

        if crowded_long:
            return self._emit(
                instrument_key=self.perp_key,
                side="SELL",
                direction="BEAR",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_funding_clv_fade_short",
            )
        if crowded_short:
            return self._emit(
                instrument_key=self.perp_key,
                side="BUY",
                direction="BULL",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_funding_clv_fade_long",
            )
        return None


class OptionsIronCondorStrategy(_BaseCryptoCartridge):
    """24h Defined-Risk Option Theta Seller (Iron Condor / VRP & Squeeze Harvester)."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=1.50,
        target_pct=0.75,
        trail_activate_pct=0.0,
        trail_step_pct=0.0,
        max_hold_min=1320,
        max_spread_bps=250.0,
        auto_be_r=0.0,
        min_top_book_qty=5,
    )

    def __init__(
        self,
        *,
        entry_mode: str = "HIGH_VRP_IV_GT_RV",
        min_vrp_ratio: float = 1.10,
        bb_period: int = 20,
        squeeze_bw_max: float = 0.040,
        max_trend_gap_pct: float = 0.012,
        expiry_hour_utc: int = 12,
        no_entry_before_expiry_hours: int = 2,
        min_dte_hours: float = 2.0,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.entry_mode = str(entry_mode or "HIGH_VRP_IV_GT_RV").upper().strip()
        self.min_vrp_ratio = float(min_vrp_ratio)
        self.bb_period = max(10, int(bb_period))
        self.squeeze_bw_max = float(squeeze_bw_max)
        self.max_trend_gap_pct = float(max_trend_gap_pct)
        self.expiry_hour_utc = int(expiry_hour_utc)
        self.no_entry_before_expiry_hours = max(1, int(no_entry_before_expiry_hours))
        self.min_dte_hours = max(float(min_dte_hours), float(self.no_entry_before_expiry_hours))

    def _resolve_adaptive_exit_plan(self, spot_close: float) -> tuple[ExitPlan, float, float]:
        """Preserve fixed credit-percentage TP/SL (75% max credit TP / 1.5x credit SL) verbatim."""
        cur_atr = atr_value(self._candles, 14) if len(self._candles) >= 15 else 0.0
        cur_atr_pct = (cur_atr / spot_close) if (spot_close > 0.0 and cur_atr > 0.0) else 0.0
        return self.exit_plan, 1.0, cur_atr_pct

    def _realized_vol_annualized(self) -> float:
        closes = [c.close for c in list(self._candles)[-25:] if c.close > 0.0]
        if len(closes) < 12:
            return 0.0
        rets = [math.log(closes[i] / closes[i - 1]) for i in range(1, len(closes))]
        mean_r = sum(rets) / float(len(rets))
        var_r = sum((r - mean_r) ** 2 for r in rets) / float(max(1, len(rets) - 1))
        periods_per_year = (365.0 * 86400.0) / float(max(60, self.timeframe_sec))
        return math.sqrt(max(0.0, var_r) * periods_per_year)

    def _near_expiry_block(self, ts_ms: int) -> bool:
        dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC)
        cur_hour_frac = dt.hour + (dt.minute / 60.0) + (dt.second / 3600.0)
        hrs_to_exp = (float(self.expiry_hour_utc) - cur_hour_frac) % 24.0
        return 0.0 < hrs_to_exp <= self.min_dte_hours

    def on_candle(self, candle: Candle) -> Signal | None:
        if not self._accept_perp_candle(candle):
            return None
        self._bars_since_signal += 1
        self._candles.append(candle)
        if len(self._candles) < max(self.bb_period + 2, 22) or self._bars_since_signal < self.cooldown_bars:
            return None
        if self._near_expiry_block(candle.ts_ms):
            self._last_scan_state = "Expiry Cutoff (12:00 UTC)"
            return None

        closes = [c.close for c in self._candles]
        ef = ema_series(closes, 9)
        es = ema_series(closes, 21)
        gap_pct = abs(ef - es) / candle.close if candle.close > 0.0 else 0.0
        _, _, bw = bollinger_bandwidth(closes, self.bb_period)
        rv = self._realized_vol_annualized()

        self._fresh_option_price(self.ce_key, candle.ts_ms)
        self._fresh_option_price(self.pe_key, candle.ts_ms)
        ce_iv = self._last_option_iv.get(self.ce_key, 0.0)
        pe_iv = self._last_option_iv.get(self.pe_key, 0.0)
        live_iv = max(ce_iv, pe_iv)
        vrp = (live_iv / rv) if (live_iv > 0.0 and rv > 0.0) else 0.0

        if gap_pct > self.max_trend_gap_pct:
            self._last_scan_state = f"Trend Breakout ({gap_pct * 100:.2f}%)"
            return None

        is_saturday = datetime.fromtimestamp(candle.ts_ms / 1000.0, tz=UTC).weekday() == 5
        vrp_ok = vrp >= self.min_vrp_ratio
        sqz_ok = 0.0 < bw <= (self.squeeze_bw_max * (1.15 if is_saturday else 1.0))
        if self.entry_mode == "HYBRID_VRP_OR_SQUEEZE":
            self._last_scan_state = f"VRP={vrp:.2f}x · BW={bw * 100:.2f}%{' · SAT' if is_saturday else ''}"
            if not (vrp_ok or sqz_ok):
                return None
        elif self.entry_mode == "HIGH_VRP_IV_GT_RV":
            self._last_scan_state = f"VRP={vrp:.2f}x (IV={live_iv * 100:.0f}% RV={rv * 100:.0f}%)"
            if not vrp_ok:
                return None
        else:
            self._last_scan_state = f"Squeeze BW={bw * 100:.2f}%"
            if not sqz_ok:
                return None

        # FIX-09: Block naked single-leg short option emission.
        # True 4-leg defined-risk Iron Condors are managed atomically by execution/iron_condor.py.
        self._last_scan_state = "Disabled: naked single-leg short blocked (use 4-leg Condor)"
        return None


class FuturesOIMomentumBuildStrategy(_BaseCryptoCartridge):
    """Perpetual Futures Open-Interest expansion + directional price momentum continuation."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.0315,
        target_pct=0.095,
        trail_activate_pct=0.0231,
        trail_step_pct=0.0189,
        max_hold_min=5760,
        max_spread_bps=35.0,
    )

    def __init__(
        self,
        *,
        oi_lookback: int = 4,
        min_price_chg: float = 0.010,
        min_oi_chg: float = 0.025,
        max_opposing_obi: float = 0.45,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.oi_lookback = max(2, int(oi_lookback))
        self.min_price_chg = float(min_price_chg)
        self.min_oi_chg = float(min_oi_chg)
        self.max_opposing_obi = float(max_opposing_obi)

    def on_candle(self, candle: Candle) -> Signal | None:
        if candle.instrument_key != self.perp_key or candle.timeframe_sec != self.timeframe_sec:
            return None
        if self._is_dead_bar(candle):
            self._last_scan_state = "Flat zero-volume bar"
            return None
        self._bars_since_signal += 1
        self._candles.append(candle)
        cur_oi = float(candle.oi) if candle.oi > 0 else self._last_oi
        self._oi_hist.append(cur_oi)
        if len(self._candles) < max(self.oi_lookback + 2, 16) or len(self._oi_hist) < self.oi_lookback + 1:
            self._last_scan_state = f"OI Warmup ({len(self._candles)}b)"
            return None

        prev_close = self._candles[-(self.oi_lookback + 1)].close
        prev_oi = self._oi_hist[-(self.oi_lookback + 1)]
        if prev_close <= 0.0 or prev_oi <= 0.0 or cur_oi <= 0.0:
            self._last_scan_state = "Awaiting Live OI"
            return None

        px_chg = (candle.close - prev_close) / prev_close
        oi_chg = (cur_oi - prev_oi) / prev_oi
        self._last_scan_state = f"OI {oi_chg * 100:+.2f}% · Px {px_chg * 100:+.2f}%"
        if self._bars_since_signal < self.cooldown_bars:
            self._last_scan_state = "Cooldown"
            return None

        if (
            px_chg >= self.min_price_chg
            and oi_chg >= self.min_oi_chg
            and self._spot_obi_allows("BULL", candle.ts_ms, self.max_opposing_obi)
        ):
            return self._emit(
                instrument_key=self.perp_key,
                side="BUY",
                direction="BULL",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_oi_momentum_build_long",
            )
        if (
            px_chg <= -self.min_price_chg
            and oi_chg >= self.min_oi_chg
            and self._spot_obi_allows("BEAR", candle.ts_ms, self.max_opposing_obi)
        ):
            return self._emit(
                instrument_key=self.perp_key,
                side="SELL",
                direction="BEAR",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_oi_momentum_build_short",
            )
        return None


class FuturesBasisCLVFadeStrategy(_BaseCryptoCartridge):  # skylos: ignore[SKY-U004] - loaded via TOML entry_class
    """Perpetual vs Spot basis z-score + 4-bar CLV absorption fade (exports_v2 LTC/AAVE Diamond)."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.018,
        target_pct=0.045,
        trail_activate_pct=0.020,
        trail_step_pct=0.010,
        max_hold_min=2160,
        max_spread_bps=12.0,
    )

    def __init__(
        self,
        *,
        basis_lookback: int = 72,
        zscore_entry: float = 1.10,
        min_abs_basis_bps: float = 5.0,
        clv_ema_period: int = 4,
        clv_thresh: float = 0.10,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.basis_lookback = max(12, int(basis_lookback))
        self.zscore_entry = float(zscore_entry)
        self.min_abs_basis_bps = float(min_abs_basis_bps)
        self.clv_ema_period = max(2, int(clv_ema_period))
        self.clv_thresh = float(clv_thresh)

    def on_candle(self, candle: Candle) -> Signal | None:
        if candle.instrument_key != self.perp_key or candle.timeframe_sec != self.timeframe_sec:
            return None
        if self._is_dead_bar(candle):
            self._last_scan_state = "Flat zero-volume bar"
            return None
        self._bars_since_signal += 1
        self._candles.append(candle)

        basis_bps = self._compute_basis_bps()
        if basis_bps is None:
            return None
        self._basis_hist.append(basis_bps)

        if (
            len(self._candles) < max(16, self.clv_ema_period + 2)
            or len(self._basis_hist) < self.basis_lookback
            or self._bars_since_signal < self.cooldown_bars
        ):
            self._last_scan_state = (
                f"Cooldown ({self.cooldown_bars - self._bars_since_signal} bars)"
                if self._bars_since_signal < self.cooldown_bars
                else f"BasisCLV Warmup ({len(self._basis_hist)}/{self.basis_lookback})"
            )
            return None

        win = list(self._basis_hist)[-self.basis_lookback :]
        mean_b = sum(win) / float(len(win))
        var_b = sum((x - mean_b) ** 2 for x in win) / float(len(win))
        std_b = math.sqrt(var_b)
        z_b = (basis_bps - mean_b) / std_b if std_b > 1e-6 else 0.0

        clvs = [
            (((c.close - c.low) - (c.high - c.close)) / (c.high - c.low)) if (c.high > c.low) else 0.0
            for c in list(self._candles)[-max(16, self.clv_ema_period * 3) :]
        ]
        clv_ema = ema_series(clvs, self.clv_ema_period)
        self._last_scan_state = f"BasisZ={z_b:+.2f} · CLV={clv_ema:+.2f}"

        if z_b >= self.zscore_entry and basis_bps >= self.min_abs_basis_bps and clv_ema <= -self.clv_thresh:
            return self._emit(
                instrument_key=self.perp_key,
                side="SELL",
                direction="BEAR",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_basis_clv_fade_short",
            )
        if z_b <= -self.zscore_entry and basis_bps <= -self.min_abs_basis_bps and clv_ema >= self.clv_thresh:
            return self._emit(
                instrument_key=self.perp_key,
                side="BUY",
                direction="BULL",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_basis_clv_fade_long",
            )
        return None


class FuturesSqueezeFundingCLVStrategy(_BaseCryptoCartridge):  # skylos: ignore[SKY-U004] - loaded via TOML entry_class
    """Low-vol squeeze + funding z-score + 4-bar CLV + 48h momentum (exports_v2 ETH 3-yr Diamond)."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.030,
        target_pct=0.090,
        trail_activate_pct=0.035,
        trail_step_pct=0.018,
        max_hold_min=7200,
        max_spread_bps=5.0,
    )

    def __init__(
        self,
        *,
        funding_lookback: int = 120,
        mom_bars: int = 48,
        clv_ema_period: int = 4,
        bb_period: int = 20,
        squeeze_bw_max: float = 0.045,
        squeeze_expiry_bars: int = 6,
        zscore_entry: float = 0.75,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.funding_lookback = max(24, int(funding_lookback))
        self.mom_bars = max(12, int(mom_bars))
        self.clv_ema_period = max(2, int(clv_ema_period))
        self.bb_period = max(10, int(bb_period))
        self.squeeze_bw_max = float(squeeze_bw_max)
        self.squeeze_expiry_bars = max(1, int(squeeze_expiry_bars))
        self.zscore_entry = float(zscore_entry)

    def on_candle(self, candle: Candle) -> Signal | None:
        if candle.instrument_key != self.perp_key or candle.timeframe_sec != self.timeframe_sec:
            return None
        if self._is_dead_bar(candle):
            self._last_scan_state = "Flat zero-volume bar"
            return None
        self._bars_since_signal += 1
        self._candles.append(candle)
        self._funding_hist.append(self._last_funding_rate)

        min_bars = max(self.mom_bars + 1, self.bb_period + 2, 24)
        if len(self._candles) < min_bars or self._bars_since_signal < self.cooldown_bars:
            self._last_scan_state = f"SqzFundCLV Warmup ({len(self._candles)}/{min_bars})"
            return None

        closes = [c.close for c in self._candles]
        win_bb = closes[-self.bb_period :]
        mean_c = sum(win_bb) / float(len(win_bb))
        std_c = math.sqrt(sum((x - mean_c) ** 2 for x in win_bb) / float(len(win_bb)))
        bw = (4.0 * std_c / mean_c) if mean_c > 0.0 else 0.0
        in_squeeze = self._update_squeeze_window(bw, self.squeeze_bw_max, self.squeeze_expiry_bars)

        f_win = list(self._funding_hist)[-self.funding_lookback :]
        f_mean = sum(f_win) / float(len(f_win))
        f_std = math.sqrt(sum((x - f_mean) ** 2 for x in f_win) / float(len(f_win)))
        z_f = (self._last_funding_rate - f_mean) / f_std if f_std > 1e-8 else 0.0

        clvs = [
            (((c.close - c.low) - (c.high - c.close)) / (c.high - c.low)) if (c.high > c.low) else 0.0
            for c in list(self._candles)[-max(16, self.clv_ema_period * 3) :]
        ]
        clv_ema = ema_series(clvs, self.clv_ema_period)

        prev_c = closes[-(self.mom_bars + 1)]
        mom_48 = ((closes[-1] - prev_c) / prev_c) if prev_c > 0.0 else 0.0
        mom_z = mom_48 / 0.025  # normalized ~2.5% 48h move unit

        score = (z_f + (clv_ema * 2.0) + mom_z) / 3.0
        self._last_scan_state = f"BW={bw:.3f} Sqz={int(in_squeeze)} · Sc={score:+.2f}"

        if not in_squeeze:
            self._last_scan_state = "No active squeeze"
            return None
        if score <= -self.zscore_entry:
            return self._emit(
                instrument_key=self.perp_key,
                side="SELL",
                direction="BEAR",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_squeeze_funding_clv_short",
            )
        if score >= self.zscore_entry:
            return self._emit(
                instrument_key=self.perp_key,
                side="BUY",
                direction="BULL",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_squeeze_funding_clv_long",
            )
        missed = f"Need |score| ≥ {self.zscore_entry:g}"
        self._last_scan_state += f" · {missed}"
        return None


class FuturesCrossAssetMomFadeStrategy(_BaseCryptoCartridge):  # skylos: ignore[SKY-U004] - loaded via TOML entry_class
    """Cross-asset -cx_eth_btc_mom_24h relative momentum fade (exports_v2 SOL 3-yr Diamond)."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.030,
        target_pct=0.090,
        trail_activate_pct=0.035,
        trail_step_pct=0.018,
        max_hold_min=7200,
        max_spread_bps=8.0,
    )

    def __init__(
        self,
        *,
        mom_bars: int = 24,
        z_lookback: int = 72,
        zscore_entry: float = 1.10,
        eth_key: str = "DELTA_PERP:ETHUSD",
        btc_key: str = "DELTA_PERP:BTCUSD",
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.mom_bars = max(6, int(mom_bars))
        self.z_lookback = max(24, int(z_lookback))
        self.zscore_entry = float(zscore_entry)
        self.eth_key = str(eth_key)
        self.btc_key = str(btc_key)
        self._eth_closes: deque[float] = deque(maxlen=120)
        self._btc_closes: deque[float] = deque(maxlen=120)
        self._cx_spread_hist: deque[float] = deque(maxlen=120)

    def on_candle(self, candle: Candle) -> Signal | None:
        if candle.timeframe_sec != self.timeframe_sec:
            return None
        if candle.instrument_key == self.eth_key and candle.close > 0.0:
            self._eth_closes.append(candle.close)
            return None
        if candle.instrument_key == self.btc_key and candle.close > 0.0:
            self._btc_closes.append(candle.close)
            return None
        if candle.instrument_key != self.perp_key:
            return None
        if self._is_dead_bar(candle):
            self._last_scan_state = "Flat zero-volume bar"
            return None

        self._bars_since_signal += 1
        self._candles.append(candle)

        if len(self._eth_closes) <= self.mom_bars or len(self._btc_closes) <= self.mom_bars:
            self._last_scan_state = f"CX Warmup ETH={len(self._eth_closes)} BTC={len(self._btc_closes)}"
            return None

        eth_ret = (
            (self._eth_closes[-1] - self._eth_closes[-(self.mom_bars + 1)]) / self._eth_closes[-(self.mom_bars + 1)]
        )
        btc_ret = (
            (self._btc_closes[-1] - self._btc_closes[-(self.mom_bars + 1)]) / self._btc_closes[-(self.mom_bars + 1)]
        )
        cx_spread = eth_ret - btc_ret
        self._cx_spread_hist.append(cx_spread)

        if len(self._cx_spread_hist) < self.z_lookback or self._bars_since_signal < self.cooldown_bars:
            self._last_scan_state = f"CX Z-Warmup ({len(self._cx_spread_hist)}/{self.z_lookback})"
            return None

        win = list(self._cx_spread_hist)[-self.z_lookback :]
        mean_x = sum(win) / float(len(win))
        std_x = math.sqrt(sum((x - mean_x) ** 2 for x in win) / float(len(win)))
        z_cx = (cx_spread - mean_x) / std_x if std_x > 1e-6 else 0.0
        self._last_scan_state = f"CX_ETH_BTC_Z={z_cx:+.2f}"

        # -cx_eth_btc_mom_24h: fade extreme positive ETH-BTC 24h momentum by shorting SOL
        if z_cx >= self.zscore_entry:
            return self._emit(
                instrument_key=self.perp_key,
                side="SELL",
                direction="BEAR",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_cx_eth_btc_mom_fade_short",
            )
        if z_cx <= -self.zscore_entry:
            return self._emit(
                instrument_key=self.perp_key,
                side="BUY",
                direction="BULL",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_cx_eth_btc_mom_fade_long",
            )
        missed = f"Need |Z| ≥ {self.zscore_entry:g}"
        self._last_scan_state += f" · {missed}"
        return None


class FuturesMondayLowVolTrapStrategy(_BaseCryptoCartridge):
    """Monday low-vol fakeout trap: fade 4h Monday pumps when rolling vol is compressed (OOS +108.5 bps, t=+4.30)."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.022,
        target_pct=0.055,
        trail_activate_pct=0.020,
        trail_step_pct=0.010,
        max_hold_min=1440,
        max_spread_bps=18.0,
        auto_be_r=1.10,
        partial_tp_r=1.5,
        partial_tp_frac=0.5,
    )

    def __init__(
        self,
        *,
        vol_lookback: int = 72,
        max_vol_percentile: float = 0.25,
        min_pump_ret: float = 0.010,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.vol_lookback = max(20, int(vol_lookback))
        self.max_vol_percentile = float(max_vol_percentile)
        self.min_pump_ret = float(min_pump_ret)
        self._range_hist: deque[float] = deque(maxlen=max(120, self.vol_lookback + 10))

    def on_candle(self, candle: Candle) -> Signal | None:
        if candle.instrument_key != self.perp_key or candle.timeframe_sec != self.timeframe_sec:
            return None
        if self._is_dead_bar(candle):
            self._last_scan_state = "Flat zero-volume bar"
            return None
        self._bars_since_signal += 1
        self._candles.append(candle)
        rng_pct = (candle.high - candle.low) / candle.close if candle.close > 0.0 else 0.0
        self._range_hist.append(rng_pct)
        if len(self._candles) < 3 or len(self._range_hist) < 20 or self._bars_since_signal < self.cooldown_bars:
            self._last_scan_state = f"MonTrap Warmup ({len(self._range_hist)}/20)"
            return None

        dt = datetime.fromtimestamp(candle.ts_ms / 1000.0, tz=UTC)
        if dt.weekday() != 0:
            self._last_scan_state = f"Waiting Mon (dow={dt.weekday()})"
            return None

        hist = list(self._range_hist)[:-1]
        win = hist[-self.vol_lookback :]
        prior_regime_vol = sum(hist[-6:]) / float(max(1, len(hist[-6:])))
        vol_pct = sum(1 for x in win if x <= prior_regime_vol) / float(max(1, len(win)))
        prev_close = self._candles[-2].close
        bar_ret = ((candle.close - prev_close) / prev_close) if prev_close > 0.0 else 0.0
        self._last_scan_state = f"Mon VolPct={vol_pct:.2f} · Ret={bar_ret * 100:+.2f}%"

        if vol_pct <= self.max_vol_percentile and bar_ret >= self.min_pump_ret:
            return self._emit(
                instrument_key=self.perp_key,
                side="SELL",
                direction="BEAR",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_monday_lowvol_trap_short",
            )
        return None


class FuturesBasisSnapbackStrategy(_BaseCryptoCartridge):
    """1h Mark-Spot Basis Snapback: fade extreme 72h basis z-scores.

    (OOS +25.0bp short t=+3.58, +27.5bp long t=+2.43)."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.014,
        target_pct=0.032,
        trail_activate_pct=0.012,
        trail_step_pct=0.006,
        max_hold_min=480,
        max_spread_bps=15.0,
        auto_be_r=1.0,
        partial_tp_r=1.2,
        partial_tp_frac=0.5,
    )

    def __init__(
        self,
        *,
        basis_lookback: int = 72,
        zscore_entry: float = 2.0,
        min_abs_basis_bps: float = 4.5,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.basis_lookback = max(24, int(basis_lookback))
        self.zscore_entry = float(zscore_entry)
        self.min_abs_basis_bps = float(min_abs_basis_bps)

    def on_candle(self, candle: Candle) -> Signal | None:
        if candle.instrument_key != self.perp_key or candle.timeframe_sec != self.timeframe_sec:
            return None
        if self._is_dead_bar(candle):
            self._last_scan_state = "Flat zero-volume bar"
            return None
        self._bars_since_signal += 1
        self._candles.append(candle)

        basis_bps = self._compute_basis_bps()
        if basis_bps is None:
            return None
        self._basis_hist.append(basis_bps)
        if len(self._basis_hist) < self.basis_lookback or self._bars_since_signal < self.cooldown_bars:
            self._last_scan_state = f"BasisSnap Warmup ({len(self._basis_hist)}/{self.basis_lookback})"
            return None

        win = list(self._basis_hist)[-self.basis_lookback :]
        mean_b = sum(win) / float(len(win))
        std_b = math.sqrt(sum((x - mean_b) ** 2 for x in win) / float(len(win)))
        z = (basis_bps - mean_b) / std_b if std_b > 1e-6 else 0.0
        self._last_scan_state = f"Basis={basis_bps:+.1f}bp · Z={z:+.2f}"

        if z >= self.zscore_entry and basis_bps >= self.min_abs_basis_bps:
            return self._emit(
                instrument_key=self.perp_key,
                side="SELL",
                direction="BEAR",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_basis_snapback_short",
            )
        if z <= -self.zscore_entry and basis_bps <= -self.min_abs_basis_bps:
            return self._emit(
                instrument_key=self.perp_key,
                side="BUY",
                direction="BULL",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_basis_snapback_long",
            )
        missed = f"Need |Z| ≥ {self.zscore_entry:g} and |basis| ≥ {self.min_abs_basis_bps:g}bp"
        self._last_scan_state += f" · {missed}"
        return None


class FuturesOILeverageMomentumStrategy(_BaseCryptoCartridge):
    """4h OI Leverage Momentum: 4h pump >2% + OI expansion >4% + positive funding -> LONG (OOS +119.8 bps, t=+2.54)."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.028,
        target_pct=0.075,
        trail_activate_pct=0.024,
        trail_step_pct=0.012,
        max_hold_min=1440,
        max_spread_bps=18.0,
        auto_be_r=1.10,
        partial_tp_r=1.5,
        partial_tp_frac=0.5,
    )

    def __init__(
        self,
        *,
        min_ret: float = 0.020,
        min_oi_chg: float = 0.040,
        min_funding_8h: float = 0.0001,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.min_ret = float(min_ret)
        self.min_oi_chg = float(min_oi_chg)
        self.min_funding_8h = float(min_funding_8h)

    def on_candle(self, candle: Candle) -> Signal | None:
        if candle.instrument_key != self.perp_key or candle.timeframe_sec != self.timeframe_sec:
            return None
        if self._is_dead_bar(candle):
            self._last_scan_state = "Flat zero-volume bar"
            return None
        self._bars_since_signal += 1
        self._candles.append(candle)
        cur_oi = float(candle.oi) if candle.oi > 0 else self._last_oi
        self._oi_hist.append(cur_oi)
        if len(self._candles) < 3 or len(self._oi_hist) < 2 or self._bars_since_signal < self.cooldown_bars:
            self._last_scan_state = f"OILev Warmup ({len(self._candles)}b)"
            return None

        prev_close = self._candles[-2].close
        prev_oi = self._oi_hist[-2]
        if prev_close <= 0.0 or prev_oi <= 0.0 or cur_oi <= 0.0:
            self._last_scan_state = "Awaiting Live OI"
            return None

        ret = (candle.close - prev_close) / prev_close
        oi_chg = (cur_oi - prev_oi) / prev_oi
        fr = self._last_funding_rate
        self._last_scan_state = f"Ret={ret * 100:+.2f}% · OI={oi_chg * 100:+.2f}% · Fr={fr * 10000:+.1f}bp"

        if ret >= self.min_ret and oi_chg >= self.min_oi_chg and fr >= self.min_funding_8h:
            return self._emit(
                instrument_key=self.perp_key,
                side="BUY",
                direction="BULL",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_oi_leverage_momentum_long",
            )
        missed = "Return below minimum" if ret < self.min_ret else (
            "OI below minimum" if oi_chg < self.min_oi_chg else "Funding below minimum"
        )
        self._last_scan_state += f" · {missed}"
        return None


class FuturesLiqFlushSpringboardStrategy(_BaseCryptoCartridge):
    """1h Liquidation Flush Springboard: 4h dump <-2% + OI flush <-4% + negative basis <-10bps -> LONG.

    (ALL +150.2bps, t=+5.88)."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.025,
        target_pct=0.068,
        trail_activate_pct=0.022,
        trail_step_pct=0.011,
        max_hold_min=1440,
        max_spread_bps=20.0,
        auto_be_r=1.10,
        partial_tp_r=1.5,
        partial_tp_frac=0.5,
    )

    def __init__(
        self,
        *,
        lookback_bars: int = 4,
        max_ret: float = -0.020,
        max_oi_chg: float = -0.040,
        max_basis_bps: float = -10.0,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.lookback_bars = max(1, int(lookback_bars))
        self.max_ret = float(max_ret)
        self.max_oi_chg = float(max_oi_chg)
        self.max_basis_bps = float(max_basis_bps)

    def on_candle(self, candle: Candle) -> Signal | None:
        if candle.instrument_key != self.perp_key or candle.timeframe_sec != self.timeframe_sec:
            return None
        if self._is_dead_bar(candle):
            self._last_scan_state = "Flat zero-volume bar"
            return None
        self._bars_since_signal += 1
        self._candles.append(candle)
        cur_oi = float(candle.oi) if candle.oi > 0 else self._last_oi
        self._oi_hist.append(cur_oi)
        if (
            len(self._candles) <= self.lookback_bars
            or len(self._oi_hist) <= self.lookback_bars
            or self._bars_since_signal < self.cooldown_bars
        ):
            self._last_scan_state = f"LiqFlush Warmup ({len(self._candles)}b)"
            return None

        prev_close = self._candles[-(self.lookback_bars + 1)].close
        prev_oi = self._oi_hist[-(self.lookback_bars + 1)]
        if prev_close <= 0.0 or prev_oi <= 0.0 or cur_oi <= 0.0:
            self._last_scan_state = "Awaiting Live OI"
            return None

        ret = (candle.close - prev_close) / prev_close
        oi_chg = (cur_oi - prev_oi) / prev_oi
        basis_bps = self._compute_basis_bps()
        if basis_bps is None:
            return None
        self._last_scan_state = f"Ret={ret * 100:+.2f}% · OI={oi_chg * 100:+.2f}% · B={basis_bps:+.1f}bp"

        if ret <= self.max_ret and oi_chg <= self.max_oi_chg and basis_bps <= self.max_basis_bps:
            return self._emit(
                instrument_key=self.perp_key,
                side="BUY",
                direction="BULL",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_liq_flush_springboard_long",
            )
        missed = "Return above limit" if ret > self.max_ret else (
            "OI above limit" if oi_chg > self.max_oi_chg else "Basis above limit"
        )
        self._last_scan_state += f" · {missed}"
        return None


class FuturesClimaxSpikeFadeStrategy(_BaseCryptoCartridge):
    """5m Climax Volume-Spike Fade: fade |ret_z| > 2.5 with >3x volume surge (Alts/Metals t=2.2 to 4.0)."""

    DEFAULT_EXIT_PLAN = ExitPlan(
        sl_pct=0.009,
        target_pct=0.020,
        trail_activate_pct=0.008,
        trail_step_pct=0.004,
        max_hold_min=90,
        max_spread_bps=15.0,
        auto_be_r=1.0,
        partial_tp_r=1.2,
        partial_tp_frac=0.5,
    )

    def __init__(
        self,
        *,
        ret_lookback: int = 20,
        zscore_entry: float = 2.5,
        min_vol_mult: float = 3.0,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.ret_lookback = max(10, int(ret_lookback))
        self.zscore_entry = float(zscore_entry)
        self.min_vol_mult = float(min_vol_mult)
        self._ret_hist: deque[float] = deque(maxlen=max(60, self.ret_lookback + 10))

    def on_candle(self, candle: Candle) -> Signal | None:
        if candle.instrument_key != self.perp_key or candle.timeframe_sec != self.timeframe_sec:
            return None
        if self._is_dead_bar(candle):
            self._last_scan_state = "Flat zero-volume bar"
            return None
        self._bars_since_signal += 1
        prev_close = self._candles[-1].close if self._candles else 0.0
        self._candles.append(candle)
        if prev_close <= 0.0:
            self._last_scan_state = "Missing previous close"
            return None
        bar_ret = (candle.close - prev_close) / prev_close
        self._ret_hist.append(bar_ret)
        if len(self._ret_hist) < self.ret_lookback + 1 or self._bars_since_signal < self.cooldown_bars:
            self._last_scan_state = f"Climax Warmup ({len(self._ret_hist)}/{self.ret_lookback + 1})"
            return None

        hist_rets = list(self._ret_hist)[-(self.ret_lookback + 1) : -1]
        mean_r = sum(hist_rets) / float(len(hist_rets))
        std_r = math.sqrt(sum((x - mean_r) ** 2 for x in hist_rets) / float(len(hist_rets)))
        if std_r <= 1e-7:
            self._last_scan_state = "Insufficient return variation"
            return None
        z_ret = (bar_ret - mean_r) / std_r
        vol_ok = self._volume_surge_ok(self._candles, self.min_vol_mult)
        self._last_scan_state = f"RetZ={z_ret:+.2f} · VolSurge={int(vol_ok)}"
        if not vol_ok:
            self._last_scan_state = "Volume below threshold"
            return None

        if z_ret >= self.zscore_entry:
            return self._emit(
                instrument_key=self.perp_key,
                side="SELL",
                direction="BEAR",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_climax_spike_fade_short",
            )
        if z_ret <= -self.zscore_entry:
            return self._emit(
                instrument_key=self.perp_key,
                side="BUY",
                direction="BULL",
                ref_price=candle.close,
                ts_ms=candle.ts_ms,
                reason="fut_climax_spike_fade_long",
            )
        missed = f"Need |Z| ≥ {self.zscore_entry:g}"
        self._last_scan_state += f" · {missed}"
        return None
