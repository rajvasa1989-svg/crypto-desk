"""Layer 2: Streaming OHLCV Candle aggregator for arbitrary timeframe buckets."""

from __future__ import annotations

import math
from dataclasses import dataclass

from core.models import Candle, Tick


@dataclass(slots=True)
class _OpenBar:
    instrument_key: str
    timeframe_sec: int
    bucket_start_ms: int
    open: float
    high: float
    low: float
    close: float
    accum_volume: int
    last_volume: int
    oi: int


class BarBuilder:
    """Aggregates live Tick structs into closed OHLCV Candle structs per timeframe."""

    def __init__(self, timeframes_sec: tuple[int, ...] = (60,)) -> None:
        if not timeframes_sec or any(tf <= 0 for tf in timeframes_sec):
            raise ValueError("timeframes_sec must contain positive integers")
        self._timeframes: tuple[int, ...] = tuple(sorted(set(timeframes_sec)))
        self._open: dict[tuple[str, int], _OpenBar] = {}

    @property
    def timeframes_sec(self) -> tuple[int, ...]:
        return self._timeframes

    def set_timeframes(self, timeframes_sec: tuple[int, ...]) -> None:
        """Update active bar timeframes live without disturbing in-flight bars."""
        clean = tuple(sorted({int(tf) for tf in timeframes_sec if int(tf) > 0}))
        if not clean:
            raise ValueError("timeframes_sec must contain positive integers")
        self._timeframes = clean
        valid = set(clean)
        for key in [k for k in self._open if k[1] not in valid]:
            self._open.pop(key, None)

    def on_tick(self, tick: Tick) -> list[Candle]:
        """Ingest one Tick; returns any Candles closed by rolling into a new bucket."""
        if not math.isfinite(tick.ltp) or tick.ltp <= 0.0:
            return []
        closed: list[Candle] = []
        for tf in self._timeframes:
            tf_ms = tf * 1000
            bucket_start = (tick.ts_ms // tf_ms) * tf_ms
            key = (tick.instrument_key, tf)
            current = self._open.get(key)

            tick_vol = max(0, int(tick.volume))
            if current is None:
                self._open[key] = _OpenBar(
                    instrument_key=tick.instrument_key,
                    timeframe_sec=tf,
                    bucket_start_ms=bucket_start,
                    open=tick.ltp,
                    high=tick.ltp,
                    low=tick.ltp,
                    close=tick.ltp,
                    accum_volume=0,
                    last_volume=tick_vol,
                    oi=tick.oi,
                )
                continue

            # Compact ticker messages omit rolling volume. A missing sample must
            # neither reset the counter nor count the first REST total as a delta.
            tick_vol = tick_vol or current.last_volume
            delta = max(0, tick_vol - current.last_volume) if current.last_volume else 0
            if bucket_start < current.bucket_start_ms:
                continue

            if bucket_start > current.bucket_start_ms:
                closed.append(
                    Candle(
                        instrument_key=current.instrument_key,
                        timeframe_sec=current.timeframe_sec,
                        ts_ms=current.bucket_start_ms,
                        open=current.open,
                        high=current.high,
                        low=current.low,
                        close=current.close,
                        volume=current.accum_volume,
                        oi=current.oi,
                    )
                )
                # Track positive steps across 24h rolling volume decays as well as monotonic totals.
                opening_delta = delta
                self._open[key] = _OpenBar(
                    instrument_key=tick.instrument_key,
                    timeframe_sec=tf,
                    bucket_start_ms=bucket_start,
                    open=tick.ltp,
                    high=tick.ltp,
                    low=tick.ltp,
                    close=tick.ltp,
                    accum_volume=opening_delta,
                    last_volume=tick_vol,
                    oi=tick.oi,
                )
                continue

            if tick.ltp > current.high:
                current.high = tick.ltp
            if tick.ltp < current.low:
                current.low = tick.ltp
            current.close = tick.ltp
            current.accum_volume += delta
            current.last_volume = tick_vol
            current.oi = tick.oi

        return closed
