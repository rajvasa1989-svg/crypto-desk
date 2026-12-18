"""Regime-adaptive market physics classifier and staged position lifecycle manager (Layer 3).

Ports the highest-impact trade-management upgrades:
- Real-time MarketRegimeSnapshot (Wilder ADX/+DI/-DI, Kaufman Efficiency Ratio,
  Volatility Expansion Ratio, Bollinger Z-Score/Bandwidth Quantile, RSI, Volume Thrust,
  Bar CLV, Swing Pivots, and Higher-Timeframe EMA9/21 bias).
- Multi-factor entry setup veto & conviction scoring (`score_and_filter_entry_signal`).
- Staged Position Lifecycle (`evaluate_staged_position_management`):
  1. Fee-covered regime-adaptive Breakeven Lock (0.62R chop .. 0.82R surging trend)
  2. Dynamic Partial TP1 Harvest (40-50% qty) + Uncapped 10R-12R Runner Promotion
  3. Early Structure Invalidation (`STRUCTURE_INVALIDATION`) for broken underwater losers
  4. Dynamic Chop-Decay Stop Tightening (caps SL at -0.55R in dead chop)
  5. Regime-aware profit-lock floor after +1R peak (40% expansion / 55% chop / 50% normal)
  6. Parabolic / Climax Exhaustion harvest + Adaptive Swing-Chandelier Runner Trail
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any


def strategy_archetype(strategy_id: str) -> str:
    """Remove instrument, variant and timeframe from a desk strategy ID."""
    key = strategy_id.lower().split("_sh_", 1)[0]
    if "_fut_" in key:
        key = key.split("_fut_", 1)[1]
    elif "_opt_" in key:
        key = "opt_" + key.split("_opt_", 1)[1]
    if key == "opt_iron_condor_24h":
        return key
    base, _, suffix = key.rpartition("_")
    return base if suffix.endswith(("h", "m")) and suffix[:-1].isdigit() else key


MEAN_REVERSION_ARCHETYPES = frozenset(
    {
        "vwap_reversion",
        "fakeout_trap",
        "opt_iron_condor_24h",
        "climax_spike_fade",
        "basis_snapback",
        "basis_clv",
        "basis_spot",
    }
)

_BREAKOUT_MOMENTUM_SET = frozenset(
    {
        "trend_breakout",
        "inside_bar",
        "oi_momentum",
        "oi_leverage_momentum",
        "cx_eth_btc_mom",
        "opt_trend_breakout",
        "opt_momentum",
        "monday_lowvol_trap",
    }
)

_SQUEEZE_SET = frozenset({"vol_squeeze", "opt_gamma_squeeze"})

_MEAN_REVERSION_VETO_SET = frozenset(
    {
        "vwap_reversion",
        "fakeout_trap",
        "funding_clv",
        "squeeze_funding_clv",
        "climax_spike_fade",
        "basis_snapback",
        "basis_clv",
        "basis_spot",
        "liq_flush_springboard",
    }
)


@dataclass(frozen=True)
class MarketRegimeSnapshot:
    regime: str  # TRENDING_EXPANSION | VOLATILITY_COMPRESSION | CHOP_MEAN_REVERTING | PARABOLIC_CLIMAX
    bias: str  # BULL | BEAR | NEUTRAL
    adx: float
    plus_di: float
    minus_di: float
    efficiency_ratio: float
    vol_expansion: float
    bb_zscore: float
    bb_quantile: float
    rsi: float
    volume_thrust: float
    bar_clv: float
    atr: float
    ema_fast: float
    ema_slow: float
    htf_bias: str
    swing_low: float
    swing_high: float
    tight_swing_low: float
    tight_swing_high: float
    climax_exhaustion: bool


@dataclass(frozen=True)
class DynamicSetupScore:
    approved: bool
    confidence: float
    veto_reason: str | None = None
    factors: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class StagedTradeConfig:
    breakeven_trigger_r: float
    breakeven_lock_r: float
    partial_tp1_r: float
    partial_close_fraction: float
    post_partial_lock_r: float
    runner_ceiling_r: float


@dataclass(frozen=True)
class PositionManagementDecision:
    action: str  # HOLD | EXIT | PARTIAL_EXIT | UPDATE_STOP
    exit_reason: str | None = None
    partial_qty: int = 0
    new_stop_price: float | None = None
    new_target_price: float | None = None
    runner_mode: bool = False
    trail_stage: str | None = None


def _bar_val(bar: Any, key: str, default: float = 0.0) -> float:
    if isinstance(bar, dict):
        v = bar.get(key, default)
    else:
        v = getattr(bar, key, default)
    try:
        fv = float(v)
        return fv if math.isfinite(fv) else default
    except (TypeError, ValueError):
        return default


def _ema_series(values: list[float], period: int) -> float | None:
    if len(values) < period or period <= 0:
        return None
    k = 2.0 / (period + 1.0)
    val = sum(values[:period]) / period
    for v in values[period:]:
        val = v * k + val * (1.0 - k)
    return val


def _calc_atr(bars: list[Any], period: int = 14) -> float | None:
    if len(bars) < period + 1:
        return None
    trs: list[float] = []
    for i in range(1, len(bars)):
        h = _bar_val(bars[i], "high")
        lo = _bar_val(bars[i], "low")
        pc = _bar_val(bars[i - 1], "close")
        trs.append(max(h - lo, abs(h - pc), abs(lo - pc)))
    if len(trs) < period:
        return None
    val = sum(trs[:period]) / period
    for tr in trs[period:]:
        val = (val * (period - 1) + tr) / period
    return val


def _calc_adx(bars: list[Any], period: int = 14) -> tuple[float, float, float] | None:
    if len(bars) < period * 2 + 1:
        return None
    trs: list[float] = []
    plus_dms: list[float] = []
    minus_dms: list[float] = []
    for i in range(1, len(bars)):
        h = _bar_val(bars[i], "high")
        lo = _bar_val(bars[i], "low")
        ph = _bar_val(bars[i - 1], "high")
        plo = _bar_val(bars[i - 1], "low")
        pc = _bar_val(bars[i - 1], "close")
        up = h - ph
        down = plo - lo
        plus_dms.append(up if (up > down and up > 0) else 0.0)
        minus_dms.append(down if (down > up and down > 0) else 0.0)
        trs.append(max(h - lo, abs(h - pc), abs(lo - pc)))

    sm_tr = sum(trs[:period])
    sm_plus = sum(plus_dms[:period])
    sm_minus = sum(minus_dms[:period])
    dxs: list[float] = []
    last_pdi = 0.0
    last_mdi = 0.0
    for i in range(period, len(trs)):
        sm_tr = sm_tr - (sm_tr / period) + trs[i]
        sm_plus = sm_plus - (sm_plus / period) + plus_dms[i]
        sm_minus = sm_minus - (sm_minus / period) + minus_dms[i]
        if sm_tr > 1e-12:
            last_pdi = 100.0 * sm_plus / sm_tr
            last_mdi = 100.0 * sm_minus / sm_tr
            denom = last_pdi + last_mdi
            dxs.append(100.0 * abs(last_pdi - last_mdi) / denom if denom > 1e-12 else 0.0)
    if len(dxs) < period:
        return None
    adx_val = sum(dxs[:period]) / period
    for dx in dxs[period:]:
        adx_val = (adx_val * (period - 1) + dx) / period
    return (round(adx_val, 2), round(last_pdi, 2), round(last_mdi, 2))


def _calc_efficiency_ratio(closes: list[float], period: int = 12) -> float:
    if len(closes) < period + 1:
        return 0.30
    window = closes[-(period + 1) :]
    net = abs(window[-1] - window[0])
    path = sum(abs(window[i] - window[i - 1]) for i in range(1, len(window)))
    if path <= 1e-12:
        return 0.0
    return round(min(1.0, max(0.0, net / path)), 4)


def _calc_rsi(closes: list[float], period: int = 14) -> float:
    if len(closes) < period + 1:
        return 50.0
    gains = 0.0
    losses = 0.0
    for i in range(1, period + 1):
        d = closes[i] - closes[i - 1]
        if d >= 0:
            gains += d
        else:
            losses -= d
    avg_g = gains / period
    avg_l = losses / period
    for i in range(period + 1, len(closes)):
        d = closes[i] - closes[i - 1]
        avg_g = (avg_g * (period - 1) + max(0.0, d)) / period
        avg_l = (avg_l * (period - 1) + max(0.0, -d)) / period
    if avg_l <= 1e-12:
        return 100.0 if avg_g > 0 else 50.0
    rs = avg_g / avg_l
    return round(100.0 - (100.0 / (1.0 + rs)), 2)


def _calc_bollinger(closes: list[float], period: int = 20) -> tuple[float, float]:
    """Return (z_score, bandwidth)."""
    if len(closes) < period:
        return (0.0, 0.0)
    win = closes[-period:]
    mean = sum(win) / period
    var = sum((x - mean) ** 2 for x in win) / period
    std = math.sqrt(max(0.0, var))
    z = (win[-1] - mean) / std if std > 1e-12 else 0.0
    bw = (4.0 * std) / max(abs(mean), 1e-12)
    return (round(z, 2), bw)


def _calc_htf_bias(htf_bars: list[Any] | None) -> str:
    if not htf_bars or len(htf_bars) < 22:
        return "NEUTRAL"
    closes = [_bar_val(b, "close") for b in htf_bars]
    e9 = _ema_series(closes, 9)
    e21 = _ema_series(closes, 21)
    if e9 is None or e21 is None or e21 <= 0:
        return "NEUTRAL"
    sep = (e9 - e21) / e21
    last = closes[-1]
    if e9 > e21 and last >= e21 and sep >= 0.0012:
        return "BULL"
    if e9 < e21 and last <= e21 and sep <= -0.0012:
        return "BEAR"
    return "NEUTRAL"


def analyze_market_regime(
    bars: list[Any],
    htf_bars: list[Any] | None = None,
) -> MarketRegimeSnapshot | None:
    """Classify live price physics into one of 4 institutional market regimes."""
    if len(bars) < 20:
        return None
    closes = [_bar_val(b, "close") for b in bars]
    latest = bars[-1]
    latest_h = _bar_val(latest, "high")
    latest_l = _bar_val(latest, "low")
    latest_c = closes[-1]

    atr_val = _calc_atr(bars, 14) or max(latest_h - latest_l, latest_c * 0.005)
    e_fast = _ema_series(closes, 9) or latest_c
    e_slow = _ema_series(closes, 21) or latest_c
    er_val = _calc_efficiency_ratio(closes, 12)
    adx_res = _calc_adx(bars, 14)
    if adx_res is not None:
        adx_val, plus_di, minus_di = adx_res
    else:
        adx_val = round(12.0 + er_val * 32.0, 2)
        plus_di = 26.0 if e_fast >= e_slow else 14.0
        minus_di = 14.0 if e_fast >= e_slow else 26.0

    # Volatility expansion: 5-bar avg range vs 20-bar avg range
    ranges = [max(1e-12, _bar_val(b, "high") - _bar_val(b, "low")) for b in bars[-20:]]
    vol_exp = round((sum(ranges[-5:]) / 5.0) / max(1e-12, sum(ranges) / len(ranges)), 3)

    bb_z, cur_bw = _calc_bollinger(closes, 20)
    bw_hist: list[float] = []
    for end in range(20, len(closes) + 1):
        _, bw_i = _calc_bollinger(closes[end - 20 : end], 20)
        bw_hist.append(bw_i)
    recent_bws = bw_hist[-20:] if bw_hist else [cur_bw]
    bb_quant = round(sum(1 for x in recent_bws if x <= cur_bw) / max(1, len(recent_bws)), 2)

    rsi_val = _calc_rsi(closes, 14)
    vols = [_bar_val(b, "volume") for b in bars[-20:]]
    avg_vol = sum(vols[:-1]) / max(1, len(vols) - 1) if len(vols) > 1 else 0.0
    vol_thrust = round(vols[-1] / avg_vol, 2) if avg_vol > 1e-12 else 1.0

    bar_range = latest_h - latest_l
    bar_clv = round(((latest_c - latest_l) - (latest_h - latest_c)) / bar_range, 3) if bar_range > 1e-12 else 0.0

    sw10 = bars[-10:]
    sw5 = bars[-5:]
    swing_low = min(_bar_val(b, "low") for b in sw10)
    swing_high = max(_bar_val(b, "high") for b in sw10)
    tight_low = min(_bar_val(b, "low") for b in sw5)
    tight_high = max(_bar_val(b, "high") for b in sw5)

    htf_bias = _calc_htf_bias(htf_bars)
    bias = "NEUTRAL"
    if e_fast > e_slow and plus_di >= minus_di:
        bias = "BULL"
    elif e_fast < e_slow and minus_di >= plus_di:
        bias = "BEAR"

    climax = (
        (abs(bb_z) >= 2.55 and vol_exp >= 1.55)
        or (rsi_val >= 80.0 and vol_exp >= 1.35)
        or (rsi_val <= 20.0 and vol_exp >= 1.35)
    )
    if climax:
        regime = "PARABOLIC_CLIMAX"
    elif bb_quant <= 0.26 and vol_exp <= 0.88 and adx_val < 22.0:
        regime = "VOLATILITY_COMPRESSION"
    elif adx_val >= 21.0 or (er_val >= 0.38 and vol_exp >= 1.02):
        regime = "TRENDING_EXPANSION"
    else:
        regime = "CHOP_MEAN_REVERTING"

    return MarketRegimeSnapshot(
        regime=regime,
        bias=bias,
        adx=adx_val,
        plus_di=plus_di,
        minus_di=minus_di,
        efficiency_ratio=er_val,
        vol_expansion=vol_exp,
        bb_zscore=bb_z,
        bb_quantile=bb_quant,
        rsi=rsi_val,
        volume_thrust=vol_thrust,
        bar_clv=bar_clv,
        atr=atr_val,
        ema_fast=e_fast,
        ema_slow=e_slow,
        htf_bias=htf_bias,
        swing_low=swing_low,
        swing_high=swing_high,
        tight_swing_low=tight_low,
        tight_swing_high=tight_high,
        climax_exhaustion=climax,
    )


def _check_entry_regime_veto(
    arch: str,
    side: str,
    opp: str,
    regime: MarketRegimeSnapshot,
) -> DynamicSetupScore | None:
    if arch in _BREAKOUT_MOMENTUM_SET:
        if (
            regime.regime == "CHOP_MEAN_REVERTING"
            and regime.adx < 16.0
            and regime.efficiency_ratio < 0.24
            and regime.volume_thrust < 1.25
        ):
            return DynamicSetupScore(
                approved=False,
                confidence=0.0,
                veto_reason=f"REGIME_VETO_DEAD_CHOP:ADX={regime.adx}:ER={regime.efficiency_ratio}",
            )
        if regime.regime == "PARABOLIC_CLIMAX" and (
            (side == "BUY" and regime.rsi >= 82.0 and regime.bb_zscore >= 2.7)
            or (side == "SELL" and regime.rsi <= 18.0 and regime.bb_zscore <= -2.7)
        ):
            return DynamicSetupScore(
                approved=False,
                confidence=0.0,
                veto_reason=f"REGIME_VETO_CLIMAX_EXHAUSTION:RSI={regime.rsi}:Z={regime.bb_zscore}",
            )
    if arch in _MEAN_REVERSION_VETO_SET and (
        regime.regime == "TRENDING_EXPANSION"
        and regime.adx >= 30.0
        and regime.efficiency_ratio >= 0.50
        and regime.bias == opp
    ):
        return DynamicSetupScore(
            approved=False,
            confidence=0.0,
            veto_reason=f"REGIME_VETO_FREIGHT_TRAIN:ADX={regime.adx}:ER={regime.efficiency_ratio}",
        )
    if "iron_condor" in arch:
        if regime.regime == "TRENDING_EXPANSION" and regime.adx >= 25.0:
            return DynamicSetupScore(
                approved=False,
                confidence=0.0,
                veto_reason=f"REGIME_VETO_SHORT_VOL_IN_TREND:ADX={regime.adx}",
            )
        if regime.regime == "PARABOLIC_CLIMAX":
            return DynamicSetupScore(
                approved=False,
                confidence=0.0,
                veto_reason="REGIME_VETO_SHORT_VOL_CLIMAX",
            )
    return None


def _score_archetype_regime_fit(
    arch: str,
    opp: str,
    regime: MarketRegimeSnapshot,
    factors: list[str],
) -> float:
    reg = regime.regime
    if arch in _BREAKOUT_MOMENTUM_SET:
        if reg == "TRENDING_EXPANSION":
            factors.append("TREND_EXPANSION")
            return 0.09
        if reg == "VOLATILITY_COMPRESSION" and regime.volume_thrust >= 1.2:
            factors.append("SQUEEZE_BREAK")
            return 0.07
        return -0.06 if reg == "CHOP_MEAN_REVERTING" else 0.0
    if arch in _SQUEEZE_SET:
        if reg == "VOLATILITY_COMPRESSION" or regime.vol_expansion >= 1.15:
            factors.append("VOL_SQUEEZE_SPRING")
            return 0.10
        return 0.0
    if arch in _MEAN_REVERSION_VETO_SET:
        if reg == "CHOP_MEAN_REVERTING":
            factors.append("MEAN_REV_REGIME")
            return 0.09
        if reg == "PARABOLIC_CLIMAX" and regime.bias == opp:
            factors.append("CLIMAX_SNAPBACK")
            return 0.08
        return 0.0
    if "iron_condor" in arch and reg in ("VOLATILITY_COMPRESSION", "CHOP_MEAN_REVERTING"):
        factors.append("LOW_ADX_RANGE")
        return 0.09
    return 0.0


def _score_btc_and_funding(
    arch: str,
    s: str,
    direction: str,
    opp: str,
    underlying: str,
    btc_bias: str,
    funding_rate: float,
    factors: list[str],
) -> float:
    delta = 0.0
    is_breakout = arch in _BREAKOUT_MOMENTUM_SET
    if underlying.upper() not in ("BTC", "XAUT", "SLVON", "CRUDE") and "iron_condor" not in arch:
        if btc_bias == direction:
            delta += 0.05
            factors.append("BTC_TAILWIND")
        elif btc_bias == opp and is_breakout:
            delta -= 0.07
            factors.append("BTC_HEADWIND")

    fund_bps = float(funding_rate) * 10_000.0
    if (s == "BUY" and fund_bps <= -1.0) or (s == "SELL" and fund_bps >= 2.0):
        delta += 0.04
        factors.append("FUNDING_TAILWIND")
    elif (s == "BUY" and fund_bps >= 3.5) or (s == "SELL" and fund_bps <= -3.0):
        delta -= 0.05
        factors.append("FUNDING_CROWDED")
    return delta


def _score_micro_and_context_factors(
    arch: str,
    s: str,
    direction: str,
    opp: str,
    underlying: str,
    regime: MarketRegimeSnapshot,
    btc_bias: str,
    funding_rate: float,
    factors: list[str],
) -> float:
    delta = 0.0
    is_breakout = arch in _BREAKOUT_MOMENTUM_SET
    if "iron_condor" not in arch:
        if regime.htf_bias == direction:
            delta += 0.07
            factors.append("HTF_ALIGNED")
        elif regime.htf_bias == opp and is_breakout:
            delta -= 0.08
            factors.append("HTF_COUNTER")

    if regime.volume_thrust >= 1.45:
        delta += 0.06
        factors.append(f"VOL_{regime.volume_thrust}x")
    elif regime.volume_thrust < 0.70 and is_breakout:
        delta -= 0.05

    dir_clv = regime.bar_clv if s == "BUY" else -regime.bar_clv
    if dir_clv >= 0.45:
        delta += 0.04
        factors.append("STRONG_CLV")
    elif dir_clv < -0.25 and is_breakout:
        delta -= 0.05

    return delta + _score_btc_and_funding(arch, s, direction, opp, underlying, btc_bias, funding_rate, factors)


def score_and_filter_entry_signal(
    archetype: str,
    side: str,
    underlying: str,
    regime: MarketRegimeSnapshot,
    btc_bias: str = "NEUTRAL",
    funding_rate: float = 0.0,
) -> DynamicSetupScore:
    """Apply hard counter-regime vetoes and output a calibrated dynamic confidence (0.54..0.96)."""
    arch = (archetype or "").strip().lower()
    s = side.upper()
    direction = "BULL" if s == "BUY" else "BEAR"
    opp = "BEAR" if s == "BUY" else "BULL"

    veto = _check_entry_regime_veto(arch, s, opp, regime)
    if veto is not None:
        return veto

    factors: list[str] = []
    score = 0.66 + _score_archetype_regime_fit(arch, opp, regime, factors)
    score += _score_micro_and_context_factors(
        arch, s, direction, opp, underlying, regime, btc_bias, funding_rate, factors
    )
    return DynamicSetupScore(
        approved=True,
        confidence=round(max(0.54, min(0.96, score)), 3),
        factors=factors,
    )


def is_runner_archetype(archetype: str) -> bool:
    return (archetype or "").strip().lower() not in MEAN_REVERSION_ARCHETYPES


def get_staged_trade_config(
    instrument_type: str,
    timeframe_sec: int = 900,
    regime: MarketRegimeSnapshot | None = None,
) -> StagedTradeConfig:
    """Compute regime-adaptive breakeven, partial-TP1, and runner parameters."""
    is_opt = instrument_type.upper() == "OPTIONS"
    is_swing = timeframe_sec >= 3600
    if is_opt:
        strong = bool(regime and regime.regime == "TRENDING_EXPANSION" and regime.adx >= 26.0)
        return StagedTradeConfig(
            breakeven_trigger_r=0.90 if strong else 0.78,
            breakeven_lock_r=0.10,
            partial_tp1_r=1.75 if strong else 1.50,
            partial_close_fraction=0.45 if strong else 0.50,
            post_partial_lock_r=0.55,
            runner_ceiling_r=8.0,
        )

    er = regime.efficiency_ratio if regime else 0.34
    adx_val = regime.adx if regime else 22.0
    is_surging = bool(regime and regime.regime == "TRENDING_EXPANSION" and adx_val >= 28.0 and er >= 0.45)
    is_choppy = bool(regime and (regime.regime == "CHOP_MEAN_REVERTING" or er < 0.22))

    return StagedTradeConfig(
        breakeven_trigger_r=0.82 if is_surging else (0.62 if is_choppy else 0.74),
        breakeven_lock_r=0.08,
        partial_tp1_r=1.65 if is_surging else (1.35 if is_choppy else (1.50 if is_swing else 1.45)),
        partial_close_fraction=0.40 if is_surging else 0.50,
        post_partial_lock_r=0.50,
        runner_ceiling_r=12.0 if is_swing else 10.0,
    )


def compute_regime_profit_retention_ratio(regime: MarketRegimeSnapshot | None) -> float:
    """Return peak-MFE retention ratio after +1R peak: 40% expansion, 55% chop, 50% normal."""
    if regime is not None:
        if regime.regime == "TRENDING_EXPANSION" and regime.adx >= 28.0 and regime.efficiency_ratio >= 0.45:
            return 0.40
        if regime.regime == "CHOP_MEAN_REVERTING":
            return 0.55
    return 0.50


def _round_tick(price: float, tick: float) -> float:
    if tick <= 0:
        return price
    return round(round(price / tick) * tick, 8)


def _ratchet_stop(
    candidate_raw: float,
    stage: str,
    *,
    is_buy: bool,
    current_price: float,
    stop_price: float,
    tick: float,
    runner_mode: bool,
    new_target: float | None = None,
    promote: bool = False,
) -> PositionManagementDecision | None:
    cand = max(tick, _round_tick(candidate_raw, tick))
    safe = (
        min(cand, max(tick, _round_tick(current_price - tick * 2.0, tick)))
        if is_buy
        else max(cand, _round_tick(current_price + tick * 2.0, tick))
    )
    improves = (safe > stop_price + tick * 0.5) if is_buy else (safe < stop_price - tick * 0.5)
    if improves or (promote and not runner_mode):
        return PositionManagementDecision(
            action="UPDATE_STOP",
            new_stop_price=safe if improves else stop_price,
            new_target_price=new_target,
            runner_mode=promote or runner_mode,
            trail_stage=stage,
        )
    return None


def _evaluate_partial_tp1(
    *,
    is_buy: bool,
    entry_price: float,
    current_price: float,
    executable: float,
    stop_price: float,
    target_price: float,
    init_risk: float,
    fee_buf: float,
    peak_floor: float,
    qty: int,
    tick: float,
    cfg: StagedTradeConfig,
) -> PositionManagementDecision | None:
    tp1_raw = entry_price + (1.0 if is_buy else -1.0) * init_risk * cfg.partial_tp1_r
    tp1_price = max(tick, _round_tick(tp1_raw, tick))
    if target_price > 0:
        tp1_price = min(tp1_price, target_price) if is_buy else max(tp1_price, target_price)
    hit_tp1 = (executable >= tp1_price) if is_buy else (executable <= tp1_price)
    if not hit_tp1:
        return None

    # Without an actual partial fill, retain the original hard target and normal trail.
    close_qty = math.floor(qty * cfg.partial_close_fraction)
    if not 0 < close_qty < qty:
        return None

    lock_off = max(fee_buf, init_risk * cfg.post_partial_lock_r, peak_floor)
    locked_sl = (
        max(stop_price, _round_tick(entry_price + lock_off, tick))
        if is_buy
        else min(stop_price, max(tick, _round_tick(entry_price - lock_off, tick)))
    )
    safe_sl = (
        min(locked_sl, max(tick, _round_tick(current_price - tick * 2.0, tick)))
        if is_buy
        else max(locked_sl, _round_tick(current_price + tick * 2.0, tick))
    )
    final_sl = max(stop_price, safe_sl) if is_buy else min(stop_price, safe_sl)
    lifted_tp = max(
        tick,
        _round_tick(entry_price + (1.0 if is_buy else -1.0) * init_risk * cfg.runner_ceiling_r, tick),
    )
    return PositionManagementDecision(
        action="PARTIAL_EXIT",
        exit_reason="PARTIAL_TP1",
        partial_qty=close_qty,
        new_stop_price=final_sl,
        new_target_price=lifted_tp,
        runner_mode=True,
        trail_stage="RUNNER_TRAIL",
    )


def _evaluate_pre_runner_invalidation(
    *,
    is_buy: bool,
    entry_price: float,
    current_price: float,
    stop_price: float,
    init_risk: float,
    current_r: float,
    peak_r: float,
    tick: float,
    regime: MarketRegimeSnapshot,
) -> PositionManagementDecision | None:
    opp_dir = "BEAR" if is_buy else "BULL"
    opp_di = (regime.minus_di > regime.plus_di + 4.0) if is_buy else (regime.plus_di > regime.minus_di + 4.0)
    opp_clv = (regime.bar_clv <= -0.35) if is_buy else (regime.bar_clv >= 0.35)
    ema_flip = (regime.ema_fast < regime.ema_slow) if is_buy else (regime.ema_fast > regime.ema_slow)

    if (
        current_r <= -0.35
        and peak_r < 0.45
        and regime.bias == opp_dir
        and ema_flip
        and opp_di
        and opp_clv
        and regime.adx >= 20.0
    ):
        return PositionManagementDecision(action="EXIT", exit_reason="STRUCTURE_INVALIDATION")

    if (
        current_r <= -0.15
        and peak_r < 0.35
        and regime.regime == "CHOP_MEAN_REVERTING"
        and regime.efficiency_ratio < 0.20
        and regime.adx < 17.0
    ):
        cap_sl = entry_price - init_risk * 0.55 if is_buy else entry_price + init_risk * 0.55
        struct_sl = (
            regime.tight_swing_low - regime.atr * 0.25
            if is_buy
            else regime.tight_swing_high + regime.atr * 0.25
        )
        tight = max(cap_sl, struct_sl) if is_buy else min(cap_sl, struct_sl)
        clamped = min(tight, current_price - tick * 3.0) if is_buy else max(tight, current_price + tick * 3.0)
        return _ratchet_stop(
            clamped,
            "INITIAL",
            is_buy=is_buy,
            current_price=current_price,
            stop_price=stop_price,
            tick=tick,
            runner_mode=False,
        )
    return None


def _evaluate_adaptive_trail(
    *,
    is_buy: bool,
    is_opt: bool,
    entry_price: float,
    current_price: float,
    stop_price: float,
    eff_peak: float,
    init_risk: float,
    fav_move: float,
    peak_move: float,
    current_r: float,
    peak_r: float,
    fee_buf: float,
    peak_floor: float,
    cushion: float,
    tick: float,
    runner_mode: bool,
    runner_eligible: bool,
    cfg: StagedTradeConfig,
    regime: MarketRegimeSnapshot | None,
) -> PositionManagementDecision | None:
    vol_unit = regime.atr if (not is_opt and regime and regime.atr > 0) else init_risk * 0.72
    fav_climax = bool(
        regime
        and (
            (is_buy and (regime.rsi >= 78.0 or (regime.bb_zscore >= 2.5 and regime.vol_expansion >= 1.5)))
            or (not is_buy and (regime.rsi <= 22.0 or (regime.bb_zscore <= -2.5 and regime.vol_expansion >= 1.5)))
        )
    )
    opp_wick = bool(
        regime
        and peak_r >= 2.5
        and (
            (is_buy and regime.bar_clv <= -0.55 and regime.vol_expansion >= 1.35)
            or (not is_buy and regime.bar_clv >= 0.55 and regime.vol_expansion >= 1.35)
        )
    )
    mom_decay = bool(regime and peak_r >= 2.0 and regime.efficiency_ratio < 0.24 and regime.adx < 20.0)
    strong_trend = bool(
        regime
        and regime.regime == "TRENDING_EXPANSION"
        and regime.adx >= 26.0
        and regime.efficiency_ratio >= 0.40
        and not fav_climax
        and not opp_wick
    )

    def _apply(cand: float, stage: str) -> PositionManagementDecision | None:
        return _ratchet_stop(
            cand,
            stage,
            is_buy=is_buy,
            current_price=current_price,
            stop_price=stop_price,
            tick=tick,
            runner_mode=runner_mode,
        )

    if peak_r >= 4.5 or (peak_r >= 2.8 and (fav_climax or opp_wick)):
        lock_pct = 0.84 if (fav_climax or opp_wick) else 0.78
        atr_mult = 0.75 if (fav_climax or opp_wick) else 0.95
        trail_dist = max(init_risk * 0.35, min(init_risk * 0.85, vol_unit * atr_mult))
        chand = (eff_peak - trail_dist) if is_buy else (eff_peak + trail_dist)
        mfe_floor = (entry_price + peak_move * lock_pct) if is_buy else (entry_price - peak_move * lock_pct)
        return _apply(max(chand, mfe_floor) if is_buy else min(chand, mfe_floor), "PARABOLIC_LOCK")
    if peak_r >= 2.8 or (runner_mode and mom_decay):
        lock_pct = 0.74 if mom_decay else (0.62 if strong_trend else 0.66)
        atr_mult = 1.05 if mom_decay else (1.40 if strong_trend else 1.25)
        trail_dist = max(init_risk * 0.55, min(init_risk * 1.20, vol_unit * atr_mult))
        chand = (eff_peak - trail_dist) if is_buy else (eff_peak + trail_dist)
        mfe_floor = (entry_price + peak_move * lock_pct) if is_buy else (entry_price - peak_move * lock_pct)
        return _apply(max(chand, mfe_floor) if is_buy else min(chand, mfe_floor), "MOMENTUM_LOCK")
    if runner_mode or (runner_eligible and current_r >= cfg.partial_tp1_r):
        atr_mult = 1.85 if strong_trend else 1.55
        trail_dist = max(init_risk * 0.85, min(init_risk * 1.50, vol_unit * atr_mult))
        chand = (eff_peak - trail_dist) if is_buy else (eff_peak + trail_dist)
        min_floor_off = max(fee_buf, init_risk * cfg.post_partial_lock_r, peak_floor)
        min_floor = (entry_price + min_floor_off) if is_buy else (entry_price - min_floor_off)
        return _apply(max(chand, min_floor) if is_buy else min(chand, min_floor), "RUNNER_TRAIL")
    if peak_floor > 0.0:
        off = min(fav_move - cushion, max(peak_floor, fee_buf + init_risk * cfg.breakeven_lock_r))
        if off >= fee_buf:
            return _apply((entry_price + off) if is_buy else (entry_price - off), "PEAK_LOCK")
    elif not runner_eligible and peak_r >= 1.10:
        lock_off = max(fee_buf, init_risk * 0.55)
        return _apply((entry_price + lock_off) if is_buy else (entry_price - lock_off), "RUNNER_TRAIL")
    elif (current_r if is_opt else peak_r) >= cfg.breakeven_trigger_r:
        desired = fee_buf + init_risk * cfg.breakeven_lock_r
        be_off = desired if is_opt else min(desired, fav_move - cushion)
        if be_off >= fee_buf:
            return _apply((entry_price + be_off) if is_buy else (entry_price - be_off), "BREAKEVEN")
    return None


def evaluate_staged_position_management(
    *,
    side: str,
    instrument_type: str,
    archetype: str,
    entry_price: float,
    current_price: float,
    stop_price: float,
    initial_stop_price: float,
    target_price: float,
    peak_price: float,
    qty: int,
    partial_taken: bool = False,
    runner_mode: bool = False,
    trail_stage: str = "INITIAL",
    tick_size: float = 0.1,
    bid: float = 0.0,
    ask: float = 0.0,
    taker_fee_rate: float = 0.0005,
    typical_spread_bps: float = 6.0,
    timeframe_sec: int = 900,
    regime: MarketRegimeSnapshot | None = None,
) -> PositionManagementDecision:
    """Evaluate staged trade lifecycle (BE, Partial TP1, Structure Invalidation, Runner Trail).

    Pure function (no I/O or DB mutation) so it can be unit-tested deterministically and
    invoked safely from PositionBook or replay engines.
    """
    if not math.isfinite(current_price) or current_price <= 0 or entry_price <= 0:
        return PositionManagementDecision(action="HOLD")

    is_buy = side.upper() == "BUY"
    is_opt = instrument_type.upper() == "OPTIONS"
    tick = max(tick_size, 1e-8)

    # 1. Hard / trailing stop check
    stop_in_profit = (stop_price >= entry_price) if is_buy else (stop_price <= entry_price)
    is_trailing = stop_in_profit or trail_stage in {
        "BREAKEVEN",
        "RUNNER_TRAIL",
        "MOMENTUM_LOCK",
        "PARABOLIC_LOCK",
        "PEAK_LOCK",
    }
    stop_hit = stop_price > 0 and (
        (is_buy and current_price <= stop_price) or (not is_buy and current_price >= stop_price)
    )
    if stop_hit:
        reason = "RUNNER_TRAIL_EXIT" if runner_mode else ("TRAIL_SL" if is_trailing else "STOP_LOSS")
        return PositionManagementDecision(action="EXIT", exit_reason=reason)

    raw_init_sl = initial_stop_price if initial_stop_price > 0 else stop_price
    init_risk = abs(entry_price - raw_init_sl)
    if init_risk <= tick:
        init_risk = max(tick * 2.0, entry_price * 0.012)

    fav_move = (current_price - entry_price) if is_buy else (entry_price - current_price)
    current_r = fav_move / init_risk
    prev_peak = peak_price if peak_price > 0 else entry_price
    eff_peak = max(prev_peak, current_price, entry_price) if is_buy else min(prev_peak, current_price, entry_price)
    peak_move = (eff_peak - entry_price) if is_buy else (entry_price - eff_peak)
    peak_r = max(0.0, peak_move / init_risk)

    cfg = get_staged_trade_config(instrument_type, timeframe_sec=timeframe_sec, regime=regime)
    runner_eligible = is_runner_archetype(archetype)
    fee_buf = (
        entry_price * 0.045
        if is_opt
        else entry_price * (taker_fee_rate * 2.0 * 1.18 + (max(2.0, typical_spread_bps) / 10_000.0) * 1.25)
    )
    executable = bid if (is_buy and bid > 0) else (ask if (not is_buy and ask > 0) else current_price)
    retain = compute_regime_profit_retention_ratio(regime)
    peak_floor = (peak_move * retain) if (not is_opt and runner_eligible and peak_r >= 1.0) else 0.0
    spread = max(0.0, ask - bid) if (bid > 0 and ask > 0) else 0.0
    cushion = max(2.0 * tick, init_risk * 0.15, 2.0 * spread)

    # 2. A gap through both TP1 and the final target closes the full position.
    if target_price > 0 and ((is_buy and executable >= target_price) or (not is_buy and executable <= target_price)):
        return PositionManagementDecision(action="EXIT", exit_reason="RUNNER_TARGET" if runner_mode else "TARGET")

    # 3. Partial TP1 Harvest & Uncapped Runner Promotion
    if runner_eligible and not partial_taken and not runner_mode:
        tp1_dec = _evaluate_partial_tp1(
            is_buy=is_buy,
            entry_price=entry_price,
            current_price=current_price,
            executable=executable,
            stop_price=stop_price,
            target_price=target_price,
            init_risk=init_risk,
            fee_buf=fee_buf,
            peak_floor=peak_floor,
            qty=qty,
            tick=tick,
            cfg=cfg,
        )
        if tp1_dec is not None:
            return tp1_dec

    # 4. Early Structure Invalidation & Chop-Decay Stop Tightening (Futures only, pre-runner)
    if regime is not None and not is_opt and not runner_mode and trail_stage == "INITIAL":
        inv_dec = _evaluate_pre_runner_invalidation(
            is_buy=is_buy,
            entry_price=entry_price,
            current_price=current_price,
            stop_price=stop_price,
            init_risk=init_risk,
            current_r=current_r,
            peak_r=peak_r,
            tick=tick,
            regime=regime,
        )
        if inv_dec is not None:
            return inv_dec

    # 5. Adaptive Chandelier + Parabolic Climax + Peak-Floor Trail
    trail_dec = _evaluate_adaptive_trail(
        is_buy=is_buy,
        is_opt=is_opt,
        entry_price=entry_price,
        current_price=current_price,
        stop_price=stop_price,
        eff_peak=eff_peak,
        init_risk=init_risk,
        fav_move=fav_move,
        peak_move=peak_move,
        current_r=current_r,
        peak_r=peak_r,
        fee_buf=fee_buf,
        peak_floor=peak_floor,
        cushion=cushion,
        tick=tick,
        runner_mode=runner_mode,
        runner_eligible=runner_eligible,
        cfg=cfg,
        regime=regime,
    )
    return trail_dec if trail_dec is not None else PositionManagementDecision(action="HOLD")
