"""Shared stateful Tick/L2-to-Bar Aggregator and strictly causal feature extractor.

Used identically by live `delta_ws.py` / `daemon.py` streams and offline replay/backtests
so there is zero train/serve skew and zero lookahead leakage.
"""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from core.models import BookSnapshot, Candle, Tick
from feed.bar_builder import BarBuilder


@dataclass(slots=True)
class L2MicroState:
    """Latest L2 book and ticker microstructure snapshot for one symbol."""

    bid: float = 0.0
    ask: float = 0.0
    spread_bps: float = 0.0
    top_bid_qty: int = 0
    top_ask_qty: int = 0
    top_book_qty: int = 0
    obi_top5: float = 0.0
    funding_rate: float = 0.0
    basis_bps: float = 0.0
    oi: float = 0.0
    ltp: float = 0.0
    book_ts_ms: int = 0
    tick_ts_ms: int = 0


class FeatureBridge:
    """One shared stateful Tick/L2-to-Bar Aggregator for live and replay execution."""

    DEFAULT_TIMEFRAMES: tuple[int, ...] = (60, 300, 900, 1800, 3600, 7200, 14400, 86400)

    def __init__(
        self,
        *,
        timeframes_sec: tuple[int, ...] = DEFAULT_TIMEFRAMES,
        max_bars_per_tf: int = 512,
    ) -> None:
        self._timeframes = tuple(sorted({int(tf) for tf in timeframes_sec if int(tf) > 0}))
        self._max_bars = max(64, int(max_bars_per_tf))
        self._bar_builder = BarBuilder(timeframes_sec=self._timeframes)
        # Keyed by (symbol_upper, timeframe_sec) -> deque of strictly closed Candle bars
        self._closed_bars: dict[tuple[str, int], deque[Candle]] = {}
        self._micro: dict[str, L2MicroState] = {}
        self._basis_hist_1h: dict[str, deque[float]] = {}
        self._oi_hist_1h: dict[str, deque[float]] = {}
        self._key_to_symbol: dict[str, str] = {}

    @property
    def timeframes_sec(self) -> tuple[int, ...]:
        return self._timeframes

    @staticmethod
    def _is_option_instrument(instrument_key: str) -> bool:
        sym = str(instrument_key or "").split(":", 1)[-1].upper().strip()
        return sym.startswith("C-") or sym.startswith("P-")

    def register_symbol(self, instrument_key: str, symbol: str) -> None:
        """Map an exchange instrument_key (e.g. DELTA_INDIA:OILUSD) to its canonical symbol (e.g. CRUDE).

        Option contracts (C-... / P-...) are isolated under their own instrument_key namespace so
        option ticks/books/bars never overwrite the underlying perpetual's microstructure or bar buffers.
        """
        if not instrument_key:
            return
        if self._is_option_instrument(instrument_key):
            self._key_to_symbol[instrument_key] = instrument_key.upper().strip()
            return
        if symbol:
            self._key_to_symbol[instrument_key] = symbol.upper().strip()

    def resolve_symbol(self, instrument_key: str, fallback: str = "") -> str:
        if self._is_option_instrument(instrument_key):
            return instrument_key.upper().strip()
        if instrument_key in self._key_to_symbol:
            return self._key_to_symbol[instrument_key]
        if fallback:
            return fallback.upper().strip()
        sym = instrument_key.split(":", 1)[-1].upper().strip()
        if sym == "OILUSD":
            return "CRUDE"
        if sym.endswith("USD") and len(sym) > 3:
            return sym[:-3]
        return sym

    def ingest_tick(self, tick: Tick, *, symbol: str = "") -> list[Candle]:
        """Update microstructure state and advance shared bar buckets, returning newly closed bars."""
        sym = self.resolve_symbol(tick.instrument_key, symbol)
        if symbol and not self._is_option_instrument(tick.instrument_key):
            self._key_to_symbol[tick.instrument_key] = sym
        st = self._micro.setdefault(sym, L2MicroState())
        if tick.ts_ms < st.tick_ts_ms:
            return []
        st.tick_ts_ms = tick.ts_ms
        if tick.ltp > 0.0:
            st.ltp = float(tick.ltp)
        if tick.funding_rate is not None:
            st.funding_rate = float(tick.funding_rate)
        if tick.oi > 0:
            st.oi = float(tick.oi)
        if tick.mark_price and tick.spot_price and tick.spot_price > 0.0:
            st.basis_bps = ((float(tick.mark_price) - float(tick.spot_price)) / float(tick.spot_price)) * 10_000.0
        if tick.bid > 0.0 and tick.ask > tick.bid:
            st.bid = float(tick.bid)
            st.ask = float(tick.ask)
            mid = 0.5 * (st.bid + st.ask)
            if mid > 0.0:
                st.spread_bps = ((st.ask - st.bid) / mid) * 10_000.0

        closed = self._bar_builder.on_tick(tick)
        for bar in closed:
            self.ingest_candle(bar, symbol=sym)
        return closed

    def ingest_book(self, book: BookSnapshot, *, symbol: str = "") -> L2MicroState:
        """Update L2 spread, top-of-book depth, and top-5 order-book imbalance."""
        sym = self.resolve_symbol(book.instrument_key, symbol)
        if symbol:
            self._key_to_symbol[book.instrument_key] = sym
        st = self._micro.setdefault(sym, L2MicroState())
        if book.ts_ms > 0 and book.ts_ms < st.book_ts_ms:
            return st
        st.book_ts_ms = book.ts_ms
        if book.bid_prices and book.ask_prices and book.ask_prices[0] > book.bid_prices[0] > 0.0:
            st.bid = float(book.bid_prices[0])
            st.ask = float(book.ask_prices[0])
            mid = 0.5 * (st.bid + st.ask)
            if mid > 0.0:
                st.spread_bps = ((st.ask - st.bid) / mid) * 10_000.0
        if book.bid_qtys and book.ask_qtys:
            st.top_bid_qty = int(book.bid_qtys[0])
            st.top_ask_qty = int(book.ask_qtys[0])
            st.top_book_qty = int(min(st.top_bid_qty, st.top_ask_qty))
            bid5 = sum(book.bid_qtys[:5])
            ask5 = sum(book.ask_qtys[:5])
            tot5 = bid5 + ask5
            if tot5 > 0:
                st.obi_top5 = (bid5 - ask5) / float(tot5)
        return st

    def ingest_candle(self, candle: Candle, *, symbol: str = "", historical: bool = False) -> None:
        """Append a strictly closed historical or live candle without duplicating timestamps."""
        sym = self.resolve_symbol(candle.instrument_key, symbol)
        if symbol:
            self._key_to_symbol[candle.instrument_key] = sym
        key = (sym, int(candle.timeframe_sec))
        buf = self._closed_bars.setdefault(key, deque(maxlen=self._max_bars))
        if buf and candle.ts_ms <= buf[-1].ts_ms:
            return
        buf.append(candle)
        if int(candle.timeframe_sec) == 3600:
            st = None if historical else self._micro.get(sym)
            if st is not None:
                self._basis_hist_1h.setdefault(sym, deque(maxlen=120)).append(float(st.basis_bps))
            cur_oi = float(candle.oi) if candle.oi > 0 else (float(st.oi) if st is not None else 0.0)
            if cur_oi > 0.0:
                self._oi_hist_1h.setdefault(sym, deque(maxlen=120)).append(cur_oi)

    def micro_state(self, symbol: str) -> L2MicroState:
        return self._micro.get(symbol.upper().strip(), L2MicroState())

    def closed_bars(
        self,
        symbol: str,
        timeframe_sec: int,
        *,
        as_of_ts_ms: int | None = None,
        limit: int = 128,
    ) -> list[Candle]:
        """Return strictly closed bars (optionally filtered to `bar.ts_ms < as_of_ts_ms` for causality)."""
        sym = symbol.upper().strip()
        buf = self._closed_bars.get((sym, int(timeframe_sec)))
        if not buf:
            return []
        if as_of_ts_ms is None:
            items = list(buf)
        else:
            cutoff = int(as_of_ts_ms)
            items = [b for b in buf if b.ts_ms < cutoff]
        if limit > 0 and len(items) > limit:
            return items[-limit:]
        return items

    @staticmethod
    def _calc_ema(values: list[float], period: int) -> float:
        if not values:
            return 0.0
        alpha = 2.0 / (max(1, period) + 1.0)
        val = values[0]
        for x in values[1:]:
            val = alpha * x + (1.0 - alpha) * val
        return val

    @staticmethod
    def _calc_atr_pct(bars: list[Candle], period: int = 14) -> float:
        if len(bars) < 2 or bars[-1].close <= 0.0:
            return 0.0
        trs: list[float] = []
        start = max(1, len(bars) - period)
        for i in range(start, len(bars)):
            cur = bars[i]
            prev_c = bars[i - 1].close
            tr = max(cur.high - cur.low, abs(cur.high - prev_c), abs(cur.low - prev_c))
            trs.append(tr)
        if not trs:
            return 0.0
        return (sum(trs) / float(len(trs))) / bars[-1].close

    @staticmethod
    def _calc_rsi_norm(closes: list[float], period: int = 14) -> float:
        if len(closes) < 3:
            return 0.0
        window = closes[-(period + 1) :]
        gains = 0.0
        losses = 0.0
        for i in range(1, len(window)):
            diff = window[i] - window[i - 1]
            if diff >= 0.0:
                gains += diff
            else:
                losses -= diff
        if gains + losses <= 1e-12:
            return 0.0
        rs = gains / max(losses, 1e-12)
        rsi = 100.0 - (100.0 / (1.0 + rs))
        return (rsi - 50.0) / 50.0

    def _compute_price_bar_metrics(
        self, bars_1h: list[Candle], closes_1h: list[float]
    ) -> tuple[float, float, float, float, float, float]:
        ret_1h = (closes_1h[-1] - closes_1h[-2]) / closes_1h[-2] if len(closes_1h) >= 2 else 0.0
        ret_4h = (closes_1h[-1] - closes_1h[-5]) / closes_1h[-5] if len(closes_1h) >= 5 else 0.0
        ret_24h = (closes_1h[-1] - closes_1h[-25]) / closes_1h[-25] if len(closes_1h) >= 25 else 0.0
        ema_gap_1h = 0.0
        if len(closes_1h) >= 10:
            ema_gap_1h = (self._calc_ema(closes_1h, 9) - self._calc_ema(closes_1h, 21)) / closes_1h[-1]
        vol_ratio_1h = 1.0
        clv_1h = 0.0
        if len(bars_1h) >= 6:
            vols = [b.volume for b in bars_1h[-21:-1] if b.volume > 0]
            if vols and bars_1h[-1].volume > 0:
                vol_ratio_1h = min(5.0, bars_1h[-1].volume / (sum(vols) / float(len(vols))))
            clvs = [
                (((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if b.high > b.low else 0.0
                for b in bars_1h[-4:]
            ]
            clv_1h = sum(clvs) / float(len(clvs))
        return ret_1h, ret_4h, ret_24h, ema_gap_1h, vol_ratio_1h, clv_1h

    def _compute_cross_asset_metrics(
        self, sym: str, st: L2MicroState, ret_1h: float, as_of_ts_ms: int
    ) -> tuple[float, float, float]:
        basis_z_72h = 0.0
        b_hist = self._basis_hist_1h.get(sym)
        if b_hist and len(b_hist) >= 12:
            b_win = list(b_hist)[-72:]
            b_mean = sum(b_win) / float(len(b_win))
            b_std = math.sqrt(sum((x - b_mean) ** 2 for x in b_win) / float(len(b_win)))
            if b_std > 1e-6:
                basis_z_72h = (float(st.basis_bps) - b_mean) / b_std

        oi_chg_4h = 0.0
        o_hist = self._oi_hist_1h.get(sym)
        if o_hist and len(o_hist) >= 5 and o_hist[-5] > 0.0:
            oi_chg_4h = (o_hist[-1] - o_hist[-5]) / o_hist[-5]

        btc_rel_ret_1h = 0.0
        if sym != "BTC":
            btc_bars = self.closed_bars("BTC", 3600, as_of_ts_ms=as_of_ts_ms, limit=3)
            if len(btc_bars) >= 2 and btc_bars[-2].close > 0.0:
                btc_rel_ret_1h = ret_1h - ((btc_bars[-1].close - btc_bars[-2].close) / btc_bars[-2].close)
        return basis_z_72h, oi_chg_4h, btc_rel_ret_1h

    def extract_features(
        self,
        symbol: str,
        *,
        side: str,
        as_of_ts_ms: int,
        spread_bps: float | None = None,
        top_book_qty: int | None = None,
        flow_snapshot: Any | None = None,
    ) -> dict[str, float]:
        """Build a strictly causal feature dictionary from closed bars (< as_of_ts_ms) + live L2 state."""
        sym = symbol.upper().strip()
        bars_1h = self.closed_bars(sym, 3600, as_of_ts_ms=as_of_ts_ms, limit=64)
        bars_4h = self.closed_bars(sym, 14400, as_of_ts_ms=as_of_ts_ms, limit=48)
        st = self.micro_state(sym)
        closes_1h = [b.close for b in bars_1h if b.close > 0.0]

        ret_1h, ret_4h, ret_24h, ema_gap_1h, vol_ratio_1h, clv_1h = self._compute_price_bar_metrics(
            bars_1h, closes_1h
        )
        basis_z_72h, oi_chg_4h, btc_rel_ret_1h = self._compute_cross_asset_metrics(sym, st, ret_1h, as_of_ts_ms)

        eff_spread = float(spread_bps) if spread_bps is not None else float(st.spread_bps)
        eff_depth = int(top_book_qty) if top_book_qty is not None else int(st.top_book_qty)
        side_sign = 1.0 if side.upper() == "BUY" else -1.0
        dt = datetime.fromtimestamp(max(0, as_of_ts_ms) / 1000.0, tz=UTC)
        hour_rad = (2.0 * math.pi * (dt.hour + dt.minute / 60.0)) / 24.0

        feats = {
            "side_sign": side_sign,
            "ret_1h": float(ret_1h),
            "ret_4h": float(ret_4h),
            "ret_24h": float(ret_24h),
            "dir_ret_1h": float(ret_1h * side_sign),
            "dir_ret_4h": float(ret_4h * side_sign),
            "ema_gap_1h": float(ema_gap_1h * side_sign),
            "atr_1h_pct": float(self._calc_atr_pct(bars_1h, 14)),
            "atr_4h_pct": float(self._calc_atr_pct(bars_4h, 14)),
            "rsi_1h": float(self._calc_rsi_norm(closes_1h, 14) * side_sign),
            "vol_ratio_1h": float(vol_ratio_1h),
            "clv_1h": float(clv_1h * side_sign),
            "spread_bps": float(eff_spread),
            "top_book_qty_log": math.log1p(max(0, eff_depth)),
            "obi_aligned": float(st.obi_top5 * side_sign),
            "funding_rate_bps": float(st.funding_rate * 10_000.0 * side_sign),
            "basis_bps": float(st.basis_bps * side_sign),
            "basis_z_72h": float(basis_z_72h * side_sign),
            "oi_chg_4h": float(oi_chg_4h),
            "btc_rel_ret_1h": float(btc_rel_ret_1h * side_sign),
            "hour_sin": math.sin(hour_rad),
            "hour_cos": math.cos(hour_rad),
            "dow": float(dt.weekday()) / 6.0,
            "is_saturday": 1.0 if dt.weekday() == 5 else 0.0,
            "is_weekend": 1.0 if dt.weekday() >= 5 else 0.0,
        }
        if flow_snapshot is not None:
            f_vr = float(getattr(flow_snapshot, "ratio", getattr(flow_snapshot, "volume_ratio", 0.0)) or 0.0)
            f_oi = float(getattr(flow_snapshot, "oi_change", getattr(flow_snapshot, "oi_pct", 0.0)) or 0.0)
            f_px = float(getattr(flow_snapshot, "move", getattr(flow_snapshot, "price_pct", 0.0)) or 0.0)
            f_imb = float(getattr(flow_snapshot, "imbalance", 0.0) or 0.0)
            feats["flow_ready"] = 1.0 if getattr(flow_snapshot, "ready", False) else 0.0
            feats["flow_vol_ratio"] = f_vr if math.isfinite(f_vr) else 0.0
            feats["flow_oi_pct"] = f_oi if math.isfinite(f_oi) else 0.0
            feats["flow_price_pct"] = (f_px * side_sign) if math.isfinite(f_px) else 0.0
            feats["flow_imbalance_aligned"] = (f_imb * side_sign) if math.isfinite(f_imb) else 0.0
        return feats
