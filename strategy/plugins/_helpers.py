"""Layer 3 private helpers: rolling technical indicators for 24/7 Crypto & RWA strategies."""

from __future__ import annotations

import math
from collections.abc import Sequence

from core.models import Candle


def ema_series(values: list[float], period: int) -> float:
    if not values:
        return 0.0
    p = max(1, period)
    alpha = 2.0 / (p + 1.0)
    ema = values[0]
    for v in values[1:]:
        ema = alpha * v + (1.0 - alpha) * ema
    return ema


def atr_value(candles: Sequence[Candle], period: int = 14) -> float:
    if len(candles) < 2:
        return 0.0
    trs: list[float] = []
    items = list(candles)[-max(2, period + 1) :]
    for prev, cur in zip(items[:-1], items[1:], strict=False):
        tr = max(
            cur.high - cur.low,
            abs(cur.high - prev.close),
            abs(cur.low - prev.close),
        )
        trs.append(tr)
    return sum(trs) / len(trs) if trs else 0.0


def rsi_value(closes: Sequence[float], period: int = 14) -> float:
    """Compute Wilder-smoothed RSI over closes."""
    p = max(1, period)
    if len(closes) < p + 1:
        return 50.0
    deltas = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    avg_gain = sum(max(0.0, d) for d in deltas[:p]) / p
    avg_loss = sum(max(0.0, -d) for d in deltas[:p]) / p
    for d in deltas[p:]:
        gain = max(0.0, d)
        loss = max(0.0, -d)
        avg_gain = ((avg_gain * (p - 1)) + gain) / p
        avg_loss = ((avg_loss * (p - 1)) + loss) / p
    if avg_loss == 0.0:
        return 100.0 if avg_gain > 0.0 else 50.0
    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def vwap_and_std(candles: Sequence[Candle], lookback: int = 30) -> tuple[float, float]:
    """Compute rolling VWAP and matching weighted typical-price std dev (equal-weighted fallback if vol==0)."""
    items = list(candles)[-max(5, lookback) :]
    if not items:
        return 0.0, 0.0
    tps = [(c.high + c.low + c.close) / 3.0 for c in items]
    raw_vols = [max(0, c.volume) for c in items]
    total_vol = sum(raw_vols)
    if total_vol > 0:
        weights = [float(v) for v in raw_vols]
        denom = float(total_vol)
    else:
        weights = [1.0] * len(items)
        denom = float(len(items))
    vwap = sum(tp * w for tp, w in zip(tps, weights, strict=False)) / denom
    var = sum(w * ((tp - vwap) ** 2) for tp, w in zip(tps, weights, strict=False)) / denom
    return vwap, math.sqrt(max(0.0, var))


def donchian_channel(candles: Sequence[Candle], lookback: int = 20) -> tuple[float, float]:
    items = list(candles)[-max(2, lookback) :]
    if not items:
        return 0.0, 0.0
    return max(c.high for c in items), min(c.low for c in items)


def bollinger_bandwidth(closes: Sequence[float], period: int = 20) -> tuple[float, float, float]:
    if len(closes) < period:
        return 0.0, 0.0, 0.0
    window = closes[-period:]
    mid = sum(window) / period
    var = sum((x - mid) ** 2 for x in window) / period
    std = math.sqrt(max(0.0, var))
    bw = (4.0 * std / mid) if mid > 0 else 0.0
    return mid, std, bw
