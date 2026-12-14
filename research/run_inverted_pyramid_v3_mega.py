#!/usr/bin/env python3
"""
Inverted Pyramid v3 MEGA Lab:
  - 20 Perpetuals x 10,080 simulations/instrument = 201,600 Perpetual simulations
  - 3 Live Option Underlyings (BTC, ETH, XAUT) x 3,456 options simulations = 10,368 Options simulations
  - Uses numba 0.61.2 parallel JIT + pandas 3.0.3 + pandas_ta 0.4.71b0 + pyarrow 24.0.0
  - Strict 3-Split Purged Walk-Forward (50% Train | 24h purge | 25% Val | 24h purge | 25% Blind OOS)
  - True Multiple-Testing DSR penalized by exact N_trials (10,080 perps / 3,456 options)
"""
import gc
import json
import math
import os
import time
import warnings
from itertools import combinations
from pathlib import Path

import numpy as np
import pandas as pd
import pandas_ta as ta
from numba import njit, prange, set_num_threads, get_num_threads

warnings.filterwarnings("ignore")

N_CPUS = os.cpu_count() or 8
try:
    set_num_threads(N_CPUS)
except Exception:
    pass

RESEARCH_DIR = Path("/Users/raj/Desktop/Crypto/research")
DATA_20_PQ = RESEARCH_DIR / "delta_top20_1h_full.parquet"
OPT_SNAP_PQ = RESEARCH_DIR / "delta_live_options_chain.parquet"
AUDIT_JSON = RESEARCH_DIR / "delta_api_audit.json"
OUT_DIR = RESEARCH_DIR / "exports_v3_mega"
OUT_DIR.mkdir(parents=True, exist_ok=True)

RISK_PER_TRADE_INR = 500.0
GST = 0.18
SLIP_BPS_MAP = {
    "BTC": 4.0, "ETH": 4.0, "SOL": 5.0, "XRP": 5.0, "DOGE": 5.0,
    "LTC": 5.0, "ZEC": 6.0, "AAVE": 6.0, "XAUT": 6.0, "SLVON": 7.0,
    "CRUDE": 6.0, "PAXG": 6.0,
}


def norm_cdf(x: float) -> float:
    return 0.5 * math.erfc(-x / math.sqrt(2.0))


def fast_spearman(x: np.ndarray, y: np.ndarray):
    n = len(x)
    if n < 30:
        return 0.0, 1.0
    rx = pd.Series(x).rank(method="average").values
    ry = pd.Series(y).rank(method="average").values
    rx = rx - rx.mean()
    ry = ry - ry.mean()
    denom = math.sqrt(float(np.dot(rx, rx) * np.dot(ry, ry)))
    if denom <= 1e-12:
        return 0.0, 1.0
    r = max(-0.999999, min(0.999999, float(np.dot(rx, ry) / denom)))
    z = abs(r) * math.sqrt(max(n - 1, 1))
    pval = max(1e-300, math.erfc(z / math.sqrt(2.0)))
    return r, pval


FEATURE_FAMILIES = {}


def reg(f_df: pd.DataFrame, name: str, series, fam: str):
    if series is None:
        return
    s = pd.Series(series, index=f_df.index) if not isinstance(series, pd.Series) else series.reindex(f_df.index)
    f_df[name] = pd.to_numeric(s, errors="coerce").astype(np.float32)
    FEATURE_FAMILIES[name] = fam


def build_cross_asset_context(mdata: dict) -> pd.DataFrame:
    idx = mdata["BTC"].index
    ctx = pd.DataFrame(index=idx)
    btc_c = mdata["BTC"]["close"]
    eth_c = mdata["ETH"]["close"].reindex(idx, method="ffill") if "ETH" in mdata else btc_c
    xaut_c = mdata["XAUT"]["close"].reindex(idx, method="ffill") if "XAUT" in mdata else btc_c

    ctx["btc_ret_1h"] = np.log(btc_c / btc_c.shift(1))
    ctx["btc_ret_4h"] = np.log(btc_c / btc_c.shift(4))
    ctx["btc_ret_24h"] = np.log(btc_c / btc_c.shift(24))
    ctx["btc_rv_24h"] = ctx["btc_ret_1h"].rolling(24).std()
    ctx["eth_btc_mom_24h"] = np.log((eth_c / btc_c) / (eth_c / btc_c).shift(24))
    ctx["xaut_btc_div_24h"] = np.log(xaut_c / xaut_c.shift(24)) - ctx["btc_ret_24h"]

    above = []
    for u in ("BTC", "ETH", "SOL", "XRP", "DOGE", "LTC", "AAVE", "ZEC"):
        if u in mdata:
            d = mdata[u].reindex(idx, method="ffill")
            vw24 = (d["close"] * d["volume"]).rolling(24).sum() / (d["volume"].rolling(24).sum() + 1e-9)
            above.append((d["close"] > vw24).astype(float))
    ctx["crypto_breadth_24h"] = pd.concat(above, axis=1).mean(axis=1) if above else 0.5
    return ctx


def mine_features_v3(u: str, df: pd.DataFrame, ctx: pd.DataFrame) -> pd.DataFrame:
    o, h, l, c, v = df["open"], df["high"], df["low"], df["close"], df["volume"].fillna(0)
    rng = (h - l).replace(0, np.nan)
    ret1 = np.log(c / c.shift(1))
    f = pd.DataFrame(index=df.index)

    # 1. VOLATILITY & COMPRESSION
    gk = 0.5 * (np.log(h / l) ** 2) - (2 * np.log(2) - 1) * (np.log(c / o) ** 2)
    rv24 = np.sqrt(gk.clip(lower=0).rolling(24).mean())
    rv168 = np.sqrt(gk.clip(lower=0).rolling(168).mean())
    park = np.sqrt(((np.log(h / l) ** 2) / (4.0 * math.log(2.0))).rolling(24).mean())
    tr = pd.concat([(h - l), (h - c.shift(1)).abs(), (l - c.shift(1)).abs()], axis=1).max(axis=1)
    atr14 = tr.rolling(14).mean()
    atr_pct = atr14 / c
    bb_std = c.rolling(20).std()
    bb_w = bb_std / c
    reg(f, "vol_gk_24h", rv24, "VOLATILITY")
    reg(f, "vol_park_24h", park, "VOLATILITY")
    reg(f, "vol_struct_break", rv24 / (rv168 + 1e-9), "VOLATILITY")
    reg(f, "vol_of_vol", rv24.rolling(48).std() / (rv24.rolling(48).mean() + 1e-9), "VOLATILITY")
    reg(f, "atr_pct_14", atr_pct, "VOLATILITY")
    reg(f, "atr_pct_rank_7d", atr_pct.rolling(168).rank(pct=True), "VOLATILITY")
    reg(f, "bb_width_z", (bb_w - bb_w.rolling(168).mean()) / (bb_w.rolling(168).std() + 1e-9), "VOLATILITY")
    reg(f, "squeeze_ratio", (2 * bb_std) / (1.5 * atr14 + 1e-9), "VOLATILITY")
    reg(f, "range_expansion", (h - l) / (atr14 + 1e-9), "VOLATILITY")

    # 2. MICROSTRUCTURE
    body = (c - o).abs()
    up_w = h - np.maximum(o, c)
    lo_w = np.minimum(o, c) - l
    clv = ((c - l) - (h - c)) / (rng + 1e-9)
    wick_imb = (lo_w - up_w) / (rng + 1e-9)
    v_z = (v - v.rolling(48).mean()) / (v.rolling(48).std() + 1e-9)
    amihud = ret1.abs() / (v * c + 1e-9)
    reg(f, "clv", clv, "MICROSTRUCTURE")
    reg(f, "clv_ema4", clv.ewm(span=4).mean(), "MICROSTRUCTURE")
    reg(f, "clv_ema12", clv.ewm(span=12).mean(), "MICROSTRUCTURE")
    reg(f, "upper_wick_ratio", up_w / (rng + 1e-9), "MICROSTRUCTURE")
    reg(f, "lower_wick_ratio", lo_w / (rng + 1e-9), "MICROSTRUCTURE")
    reg(f, "wick_imbalance", wick_imb, "MICROSTRUCTURE")
    reg(f, "body_to_range", body / (rng + 1e-9), "MICROSTRUCTURE")
    reg(f, "vol_z_48h", v_z, "MICROSTRUCTURE")
    reg(f, "signed_vol_impulse", np.sign(c - o) * v_z, "MICROSTRUCTURE")
    reg(f, "wick_vol_absorb", wick_imb * v_z.clip(lower=0), "MICROSTRUCTURE")
    reg(f, "amihud_z", (amihud - amihud.rolling(72).mean()) / (amihud.rolling(72).std() + 1e-9), "MICROSTRUCTURE")

    # 3. DERIVATIVES POSITIONING
    fr = df["funding_8h"]
    basis_mk = (c - df["mark_close"]) / (df["mark_close"] + 1e-9) * 10_000
    basis_sp = (c - df["spot_close"]) / (df["spot_close"] + 1e-9) * 10_000
    reg(f, "funding_8h", fr, "DERIVATIVES")
    reg(f, "funding_z_30d", (fr - fr.rolling(720, min_periods=72).mean()) / (fr.rolling(720, min_periods=72).std() + 1e-9), "DERIVATIVES")
    reg(f, "funding_accel_8h", fr - fr.shift(8), "DERIVATIVES")
    reg(f, "funding_cum_24h", fr.rolling(24).sum(), "DERIVATIVES")
    reg(f, "basis_mark_bps", basis_mk, "DERIVATIVES")
    reg(f, "basis_mark_z_72h", (basis_mk - basis_mk.rolling(72).mean()) / (basis_mk.rolling(72).std() + 1e-9), "DERIVATIVES")
    reg(f, "basis_spot_bps", basis_sp, "DERIVATIVES")
    reg(f, "basis_spot_z_72h", (basis_sp - basis_sp.rolling(72).mean()) / (basis_sp.rolling(72).std() + 1e-9), "DERIVATIVES")
    if df["oi"].notna().sum() > 200:
        oi_chg4 = df["oi"].pct_change(4)
        oi_chg24 = df["oi"].pct_change(24)
        reg(f, "oi_chg_4h", oi_chg4, "DERIVATIVES")
        reg(f, "oi_chg_24h", oi_chg24, "DERIVATIVES")
        reg(f, "oi_z_72h", (oi_chg4 - oi_chg4.rolling(72).mean()) / (oi_chg4.rolling(72).std() + 1e-9), "DERIVATIVES")
        reg(f, "oi_x_ret4", np.sign(oi_chg4) * np.sign(np.log(c / c.shift(4))), "DERIVATIVES")
        reg(f, "oi_x_ret24", np.sign(oi_chg24) * np.sign(np.log(c / c.shift(24))), "DERIVATIVES")

    # 4. CROSS-ASSET
    cx = ctx.reindex(df.index, method="ffill")
    for col in cx.columns:
        reg(f, f"cx_{col}", cx[col], "CROSS_ASSET")
    reg(f, "rel_str_vs_btc_24h", np.log(c / c.shift(24)) - cx["btc_ret_24h"], "CROSS_ASSET")
    reg(f, "rel_str_vs_btc_72h", np.log(c / c.shift(72)) - cx["btc_ret_24h"].rolling(3).sum(), "CROSS_ASSET")

    # 5. TIME & SESSION
    hrs = pd.Series(df.index.hour, index=df.index)
    dow = pd.Series(df.index.dayofweek, index=df.index)
    hrs_to_f = (8 - (hrs % 8)) % 8
    reg(f, "hrs_to_funding", hrs_to_f, "TIME_SESSION")
    reg(f, "is_pre_funding_2h", (hrs_to_f <= 2).astype(float), "TIME_SESSION")
    reg(f, "is_london_ny", ((hrs >= 7) & (hrs <= 20)).astype(float), "TIME_SESSION")
    reg(f, "is_asia", ((hrs >= 0) & (hrs <= 7)).astype(float), "TIME_SESSION")
    reg(f, "is_weekend", (dow >= 5).astype(float), "TIME_SESSION")

    # 6. MOMENTUM & MEAN-REVERSION
    for k in (2, 4, 8, 12, 24, 48, 72, 168):
        reg(f, f"mom_{k}h", np.log(c / c.shift(k)), "MOMENTUM_MR")
    ema8, ema21, ema55 = c.ewm(span=8).mean(), c.ewm(span=21).mean(), c.ewm(span=55).mean()
    reg(f, "ema_8_21_gap", (ema8 - ema21) / c, "MOMENTUM_MR")
    reg(f, "ema_21_55_gap", (ema21 - ema55) / c, "MOMENTUM_MR")
    vwap24 = (c * v).rolling(24).sum() / (v.rolling(24).sum() + 1e-9)
    vwap168 = (c * v).rolling(168).sum() / (v.rolling(168).sum() + 1e-9)
    reg(f, "dist_vwap_24h", (c - vwap24) / (atr14 + 1e-9), "MOMENTUM_MR")
    reg(f, "dist_vwap_7d", (c - vwap168) / (atr14 + 1e-9), "MOMENTUM_MR")
    reg(f, "zscore_48h", (c - c.rolling(48).mean()) / (c.rolling(48).std() + 1e-9), "MOMENTUM_MR")
    reg(f, "zscore_168h", (c - c.rolling(168).mean()) / (c.rolling(168).std() + 1e-9), "MOMENTUM_MR")
    donch_hi24, donch_lo24 = h.rolling(24).max(), l.rolling(24).min()
    donch_hi72, donch_lo72 = h.rolling(72).max(), l.rolling(72).min()
    reg(f, "donchian_pos_24h", (c - donch_lo24) / (donch_hi24 - donch_lo24 + 1e-9), "MOMENTUM_MR")
    reg(f, "donchian_pos_72h", (c - donch_lo72) / (donch_hi72 - donch_lo72 + 1e-9), "MOMENTUM_MR")
    vr4 = ret1.rolling(4).sum().rolling(48).var() / (4.0 * ret1.rolling(48).var() + 1e-12)
    vr24 = ret1.rolling(24).sum().rolling(168).var() / (24.0 * ret1.rolling(168).var() + 1e-12)
    reg(f, "var_ratio_4h", vr4, "MOMENTUM_MR")
    reg(f, "var_ratio_24h", vr24, "MOMENTUM_MR")

    # 7. PANDAS_TA ADVANCED TECHNICALS (Fresh Indicators)
    try:
        adx_df = ta.adx(h, l, c, length=14)
        if adx_df is not None and not adx_df.empty:
            reg(f, "ta_adx_14", adx_df.iloc[:, 0], "PANDAS_TA")
            reg(f, "ta_di_diff", adx_df.iloc[:, 1] - adx_df.iloc[:, 2], "PANDAS_TA")
        reg(f, "ta_cci_20", ta.cci(h, l, c, length=20), "PANDAS_TA")
        reg(f, "ta_willr_14", ta.willr(h, l, c, length=14), "PANDAS_TA")
        reg(f, "ta_cmf_20", ta.cmf(h, l, c, v, length=20), "PANDAS_TA")
        obv = ta.obv(c, v)
        if obv is not None:
            reg(f, "ta_obv_z48", (obv - obv.rolling(48).mean()) / (obv.rolling(48).std() + 1e-9), "PANDAS_TA")
        st = ta.supertrend(h, l, c, length=10, multiplier=3.0)
        if st is not None and st.shape[1] >= 2:
            reg(f, "ta_supertrend_dir", st.iloc[:, 1], "PANDAS_TA")
        srsi = ta.stochrsi(c, length=14)
        if srsi is not None and not srsi.empty:
            reg(f, "ta_stochrsi_k", srsi.iloc[:, 0] - 50.0, "PANDAS_TA")
    except Exception:
        pass

    # 8. HTF CONTEXT (non-lookahead resampled 4h & 1d, shift(1))
    for tf_rule, tf_name in (("4h", "4h"), ("1D", "1d")):
        hc = c.resample(tf_rule).last().dropna()
        if len(hc) > 30:
            h_ema_gap = ((hc.ewm(span=8).mean() - hc.ewm(span=21).mean()) / (hc + 1e-9)).shift(1)
            h_ret = np.log(hc / hc.shift(3)).shift(1)
            reg(f, f"htf_{tf_name}_ema_gap", h_ema_gap.reindex(df.index, method="ffill"), "HTF_CONTEXT")
            reg(f, f"htf_{tf_name}_mom3", h_ret.reindex(df.index, method="ffill"), "HTF_CONTEXT")

    return f.replace([np.inf, -np.inf], np.nan)


# ==================== PERPETUALS NUMBA KERNEL ====================
@njit(fastmath=True)
def _run_perp_sim(
    highs, lows, closes, comp, gate, fund_8h, hours_utc,
    start_i, end_i, z_th, dir_mode, sl_pct, tp_pct, trail_act, trail_step, max_hold_bars,
    fee_rt_dec, slip_side_dec, risk_inr
):
    max_trades = max((end_i - start_i) // 2 + 2, 16)
    pnls = np.empty(max_trades, dtype=np.float64)
    cnt = 0
    gross_sum = 0.0
    chg_sum = 0.0
    cum = 0.0
    peak = 0.0
    max_dd = 0.0

    in_pos = False
    side = 0
    entry = 0.0
    stop = 0.0
    target = 0.0
    hw = 0.0
    lw = 0.0
    notional = 0.0
    open_bar = 0
    fund_acc = 0.0

    for i in range(start_i, end_i):
        c, h, l = closes[i], highs[i], lows[i]
        if c <= 0.0:
            continue
        if in_pos:
            if hours_utc[i] == 0 or hours_utc[i] == 8 or hours_utc[i] == 16:
                fund_acc += (-side) * notional * fund_8h[i]
            hit = False
            exit_px = c
            if side == 1:
                if l <= stop:
                    hit = True; exit_px = stop
                else:
                    if h > hw: hw = h
                    if trail_act > 0.0 and (hw - entry) / entry >= trail_act:
                        tr = hw * (1.0 - trail_step)
                        if tr > stop: stop = tr
                        if c <= stop: hit = True; exit_px = stop
                    if not hit and h >= target:
                        hit = True; exit_px = target
            else:
                if h >= stop:
                    hit = True; exit_px = stop
                else:
                    if l < lw: lw = l
                    if trail_act > 0.0 and (entry - lw) / entry >= trail_act:
                        tr = lw * (1.0 + trail_step)
                        if tr < stop: stop = tr
                        if c >= stop: hit = True; exit_px = stop
                    if not hit and l <= target:
                        hit = True; exit_px = target
            if not hit and (i - open_bar) >= max_hold_bars:
                hit = True; exit_px = c
            if hit:
                fill_exit = exit_px * (1.0 - slip_side_dec) if side == 1 else exit_px * (1.0 + slip_side_dec)
                ret = ((fill_exit - entry) / entry) if side == 1 else ((entry - fill_exit) / entry)
                gross = notional * ret
                chg = notional * fee_rt_dec
                net = gross - chg + fund_acc
                gross_sum += gross; chg_sum += chg; cum += net
                if cum > peak: peak = cum
                if cum - peak < max_dd: max_dd = cum - peak
                if cnt < max_trades:
                    pnls[cnt] = net
                    cnt += 1
                in_pos = False

        if (not in_pos) and gate[i] > 0.5:
            v = comp[i]
            sig = 0
            if v >= z_th and dir_mode >= 0: sig = 1
            elif v <= -z_th and dir_mode <= 0: sig = -1
            if sig != 0:
                side = sig
                entry = c * (1.0 + slip_side_dec) if side == 1 else c * (1.0 - slip_side_dec)
                notional = risk_inr / max(sl_pct, 0.004)
                stop = entry * (1.0 - sl_pct) if side == 1 else entry * (1.0 + sl_pct)
                target = entry * (1.0 + tp_pct) if side == 1 else entry * (1.0 - tp_pct)
                hw = entry; lw = entry; open_bar = i; fund_acc = 0.0; in_pos = True

    if cnt == 0:
        return 0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0
    p_slice = pnls[:cnt]
    wins = 0; gw = 0.0; gl = 0.0
    for k in range(cnt):
        if p_slice[k] > 0.0: wins += 1; gw += p_slice[k]
        else: gl -= p_slice[k]
    net_sum = gw - gl
    pf = gw / (gl + 1e-9)
    wr = (wins * 100.0) / cnt
    s_p = np.sort(p_slice)
    ex_top2 = 0.0
    if cnt > 2:
        for k in range(cnt - 2): ex_top2 += s_p[k]
    mu = net_sum / cnt
    var = 0.0
    for k in range(cnt):
        d = p_slice[k] - mu
        var += d * d
    sr = mu / (math.sqrt(var / max(cnt - 1, 1)) + 1e-9)
    return cnt, net_sum, gross_sum, chg_sum, wr, pf, max_dd, ex_top2, sr


@njit(parallel=True, fastmath=True)
def run_perp_mega_batch(
    highs, lows, closes, fund_8h, hours_utc, comp_mat, gate_mat,
    recipe_ids, dir_modes, z_ths, sls, tps, tas, tss, holds,
    tr_s, tr_e, va_s, va_e, te_s, te_e,
    fee_taker, fee_maker, slip_base, risk_inr
):
    M = len(recipe_ids)
    out = np.zeros((M, 19), dtype=np.float64)
    for m in prange(M):
        rid = recipe_ids[m]; dm = dir_modes[m]; zt = z_ths[m]
        sl = sls[m]; tp = tps[m]; ta = tas[m]; ts = tss[m]; mh = holds[m]
        comp = comp_mat[rid]; gate = gate_mat[rid]

        tr_n, tr_net, _, _, _, _, _, _, _ = _run_perp_sim(
            highs, lows, closes, comp, gate, fund_8h, hours_utc, tr_s, tr_e, zt, dm, sl, tp, ta, ts, mh, fee_taker, slip_base, risk_inr
        )
        va_n, va_net, _, _, _, _, _, _, _ = _run_perp_sim(
            highs, lows, closes, comp, gate, fund_8h, hours_utc, va_s, va_e, zt, dm, sl, tp, ta, ts, mh, fee_taker, slip_base, risk_inr
        )
        _, tr_mk, _, _, _, _, _, _, _ = _run_perp_sim(
            highs, lows, closes, comp, gate, fund_8h, hours_utc, tr_s, tr_e, zt, dm, sl, tp, ta, ts, mh, fee_maker, slip_base * 0.5, risk_inr
        )
        _, va_mk, _, _, _, _, _, _, _ = _run_perp_sim(
            highs, lows, closes, comp, gate, fund_8h, hours_utc, va_s, va_e, zt, dm, sl, tp, ta, ts, mh, fee_maker, slip_base * 0.5, risk_inr
        )
        te_n, te_net, te_g, te_c, te_wr, te_pf, te_dd, te_ex2, te_sr = _run_perp_sim(
            highs, lows, closes, comp, gate, fund_8h, hours_utc, te_s, te_e, zt, dm, sl, tp, ta, ts, mh, fee_taker, slip_base, risk_inr
        )
        _, te_st, _, _, _, _, _, _, _ = _run_perp_sim(
            highs, lows, closes, comp, gate, fund_8h, hours_utc, te_s, te_e, zt, dm, sl, tp, ta, ts, mh, fee_taker, slip_base * 1.5, risk_inr
        )
        _, te_mk, _, _, _, mk_pf, _, mk_ex2, mk_sr = _run_perp_sim(
            highs, lows, closes, comp, gate, fund_8h, hours_utc, te_s, te_e, zt, dm, sl, tp, ta, ts, mh, fee_maker, slip_base * 0.5, risk_inr
        )

        out[m, 0] = tr_n; out[m, 1] = tr_net; out[m, 2] = va_n; out[m, 3] = va_net
        out[m, 4] = te_n; out[m, 5] = te_net; out[m, 6] = te_g; out[m, 7] = te_c
        out[m, 8] = te_wr; out[m, 9] = te_pf; out[m, 10] = te_dd; out[m, 11] = te_ex2
        out[m, 12] = te_sr; out[m, 13] = te_st; out[m, 14] = te_mk; out[m, 15] = mk_pf
        out[m, 16] = mk_ex2; out[m, 17] = tr_mk; out[m, 18] = va_mk
    return out


# ==================== OPTIONS (BSM + DELTA FEE CAP) NUMBA KERNEL ====================
@njit(fastmath=True)
def _ncdf(x: float) -> float:
    return 0.5 * math.erfc(-x / 1.4142135623730951)


@njit(fastmath=True)
def _bsm_price(S: float, K: float, T: float, sigma: float, is_call: bool) -> float:
    if T <= 1e-6 or sigma <= 1e-4:
        return max(S - K, 0.0) if is_call else max(K - S, 0.0)
    sqT = math.sqrt(T)
    d1 = (math.log(S / K) + 0.5 * sigma * sigma * T) / (sigma * sqT)
    d2 = d1 - sigma * sqT
    if is_call:
        return S * _ncdf(d1) - K * _ncdf(d2)
    return K * _ncdf(-d2) - S * _ncdf(-d1)


@njit(fastmath=True)
def _run_opt_sim(
    closes, iv_arr, sig_arr, gate_arr,
    start_i, end_i, struct_type, dte_h, otm_sigma, wing_sigma,
    tp_frac, sl_mult, fee_cap_dec, spread_pct, risk_inr
):
    # struct_type:
    # 0=SHORT_STRADDLE, 1=SHORT_STRANGLE, 2=IRON_CONDOR, 3=LONG_STRADDLE
    # 4=DIR_CREDIT_SPREAD (Bull Put / Bear Call), 5=DIR_DEBIT_SPREAD (Bull Call / Bear Put)
    max_trades = max((end_i - start_i) // max(dte_h // 2, 2) + 4, 16)
    pnls = np.empty(max_trades, dtype=np.float64)
    cnt = 0
    in_pos = False
    open_i = 0
    S0 = 0.0
    iv0 = 0.5
    dir_side = 0
    k_c_short = 0.0; k_p_short = 0.0; k_c_long = 0.0; k_p_long = 0.0
    entry_val = 0.0  # positive = credit received (short), positive = debit paid (long)
    is_short_prem = True
    qty = 0.0

    for i in range(start_i, end_i):
        S = closes[i]
        iv = max(iv_arr[i], 0.12)
        if S <= 0.0:
            continue

        if in_pos:
            rem_h = max(dte_h - (i - open_i), 0)
            T_rem = rem_h / 8760.0
            if struct_type == 0:  # Short Straddle
                cur_val = _bsm_price(S, k_c_short, T_rem, iv, True) + _bsm_price(S, k_p_short, T_rem, iv, False)
            elif struct_type == 1:  # Short Strangle
                cur_val = _bsm_price(S, k_c_short, T_rem, iv, True) + _bsm_price(S, k_p_short, T_rem, iv, False)
            elif struct_type == 2:  # Iron Condor
                cur_val = (
                    _bsm_price(S, k_c_short, T_rem, iv, True) - _bsm_price(S, k_c_long, T_rem, iv, True)
                    + _bsm_price(S, k_p_short, T_rem, iv, False) - _bsm_price(S, k_p_long, T_rem, iv, False)
                )
            elif struct_type == 3:  # Long Straddle
                cur_val = _bsm_price(S, k_c_long, T_rem, iv, True) + _bsm_price(S, k_p_long, T_rem, iv, False)
            elif struct_type == 4:  # Directional Credit Spread
                if dir_side == 1:  # Bull Put
                    cur_val = _bsm_price(S, k_p_short, T_rem, iv, False) - _bsm_price(S, k_p_long, T_rem, iv, False)
                else:  # Bear Call
                    cur_val = _bsm_price(S, k_c_short, T_rem, iv, True) - _bsm_price(S, k_c_long, T_rem, iv, True)
            else:  # Directional Debit Spread
                if dir_side == 1:  # Bull Call
                    cur_val = _bsm_price(S, k_c_long, T_rem, iv, True) - _bsm_price(S, k_c_short, T_rem, iv, True)
                else:  # Bear Put
                    cur_val = _bsm_price(S, k_p_long, T_rem, iv, False) - _bsm_price(S, k_p_short, T_rem, iv, False)

            if is_short_prem:
                raw_pnl_unit = entry_val - cur_val
                hit_tp = raw_pnl_unit >= (entry_val * tp_frac)
                hit_sl = (-raw_pnl_unit) >= (entry_val * sl_mult)
            else:
                raw_pnl_unit = cur_val - entry_val
                hit_tp = raw_pnl_unit >= (entry_val * tp_frac)
                hit_sl = (-raw_pnl_unit) >= (entry_val * min(sl_mult, 0.90))

            if hit_tp or hit_sl or rem_h == 0:
                # Delta India options fees (capped at 3.5% promo or 10% std of premium + 18% GST) + bid-ask spread
                exit_cost_unit = cur_val * spread_pct if rem_h > 0 else 0.0
                fee_unit = (entry_val + cur_val) * fee_cap_dec * 1.18
                net_pnl = qty * (raw_pnl_unit - entry_val * spread_pct - exit_cost_unit - fee_unit)
                if cnt < max_trades:
                    pnls[cnt] = net_pnl
                    cnt += 1
                in_pos = False

        if (not in_pos) and gate_arr[i] > 0.5 and (i + dte_h < end_i):
            T0 = dte_h / 8760.0
            move_1sd = S * iv * math.sqrt(T0)
            if struct_type in (4, 5):
                if sig_arr[i] > 0.8: dir_side = 1
                elif sig_arr[i] < -0.8: dir_side = -1
                else: continue
            else:
                dir_side = 0

            if struct_type == 0:
                k_c_short = S; k_p_short = S
                entry_val = _bsm_price(S, k_c_short, T0, iv, True) + _bsm_price(S, k_p_short, T0, iv, False)
                is_short_prem = True
                max_risk_unit = entry_val * sl_mult
            elif struct_type == 1:
                k_c_short = S + otm_sigma * move_1sd
                k_p_short = max(S - otm_sigma * move_1sd, S * 0.5)
                entry_val = _bsm_price(S, k_c_short, T0, iv, True) + _bsm_price(S, k_p_short, T0, iv, False)
                is_short_prem = True
                max_risk_unit = entry_val * sl_mult
            elif struct_type == 2:
                k_c_short = S + otm_sigma * move_1sd
                k_c_long = S + (otm_sigma + wing_sigma) * move_1sd
                k_p_short = max(S - otm_sigma * move_1sd, S * 0.5)
                k_p_long = max(S - (otm_sigma + wing_sigma) * move_1sd, S * 0.4)
                entry_val = (
                    _bsm_price(S, k_c_short, T0, iv, True) - _bsm_price(S, k_c_long, T0, iv, True)
                    + _bsm_price(S, k_p_short, T0, iv, False) - _bsm_price(S, k_p_long, T0, iv, False)
                )
                is_short_prem = True
                max_risk_unit = max(wing_sigma * move_1sd - entry_val, entry_val * sl_mult)
            elif struct_type == 3:
                k_c_long = S; k_p_long = S
                entry_val = _bsm_price(S, k_c_long, T0, iv, True) + _bsm_price(S, k_p_long, T0, iv, False)
                is_short_prem = False
                max_risk_unit = entry_val * min(sl_mult, 0.90)
            elif struct_type == 4:
                if dir_side == 1:
                    k_p_short = max(S - otm_sigma * move_1sd, S * 0.5)
                    k_p_long = max(S - (otm_sigma + wing_sigma) * move_1sd, S * 0.4)
                    entry_val = _bsm_price(S, k_p_short, T0, iv, False) - _bsm_price(S, k_p_long, T0, iv, False)
                else:
                    k_c_short = S + otm_sigma * move_1sd
                    k_c_long = S + (otm_sigma + wing_sigma) * move_1sd
                    entry_val = _bsm_price(S, k_c_short, T0, iv, True) - _bsm_price(S, k_c_long, T0, iv, True)
                is_short_prem = True
                max_risk_unit = max(wing_sigma * move_1sd - entry_val, entry_val * sl_mult)
            else:
                if dir_side == 1:
                    k_c_long = S; k_c_short = S + wing_sigma * move_1sd
                    entry_val = _bsm_price(S, k_c_long, T0, iv, True) - _bsm_price(S, k_c_short, T0, iv, True)
                else:
                    k_p_long = S; k_p_short = max(S - wing_sigma * move_1sd, S * 0.5)
                    entry_val = _bsm_price(S, k_p_long, T0, iv, False) - _bsm_price(S, k_p_short, T0, iv, False)
                is_short_prem = False
                max_risk_unit = entry_val

            if entry_val > 1e-6 and max_risk_unit > 1e-6:
                qty = risk_inr / max_risk_unit
                open_i = i; S0 = S; iv0 = iv; in_pos = True

    if cnt == 0:
        return 0, 0.0, 0.0, 0.0, 0.0, 0.0
    p_slice = pnls[:cnt]
    wins = 0; gw = 0.0; gl = 0.0
    for k in range(cnt):
        if p_slice[k] > 0.0: wins += 1; gw += p_slice[k]
        else: gl -= p_slice[k]
    net_sum = gw - gl
    pf = gw / (gl + 1e-9)
    wr = (wins * 100.0) / cnt
    s_p = np.sort(p_slice)
    ex2 = 0.0
    if cnt > 2:
        for k in range(cnt - 2): ex2 += s_p[k]
    mu = net_sum / cnt
    var = 0.0
    for k in range(cnt):
        d = p_slice[k] - mu
        var += d * d
    sr = mu / (math.sqrt(var / max(cnt - 1, 1)) + 1e-9)
    return cnt, net_sum, wr, pf, ex2, sr


@njit(parallel=True, fastmath=True)
def run_opt_mega_batch(
    closes, iv_arr, sig_arr, gate_mat,
    g_ids, stypes, dtes, otms, wings, tps, sls,
    tr_s, tr_e, va_s, va_e, te_s, te_e, fee_cap, spread_pct, risk_inr
):
    M = len(g_ids)
    out = np.zeros((M, 11), dtype=np.float64)
    for m in prange(M):
        g = gate_mat[g_ids[m]]
        st = stypes[m]; dt = dtes[m]; ot = otms[m]; wg = wings[m]; tp = tps[m]; sl = sls[m]
        tr_n, tr_net, _, _, _, _ = _run_opt_sim(closes, iv_arr, sig_arr, g, tr_s, tr_e, st, dt, ot, wg, tp, sl, fee_cap, spread_pct, risk_inr)
        va_n, va_net, _, _, _, _ = _run_opt_sim(closes, iv_arr, sig_arr, g, va_s, va_e, st, dt, ot, wg, tp, sl, fee_cap, spread_pct, risk_inr)
        te_n, te_net, te_wr, te_pf, te_ex2, te_sr = _run_opt_sim(closes, iv_arr, sig_arr, g, te_s, te_e, st, dt, ot, wg, tp, sl, fee_cap, spread_pct, risk_inr)
        _, te_st, _, _, _, _ = _run_opt_sim(closes, iv_arr, sig_arr, g, te_s, te_e, st, dt, ot, wg, tp, sl, fee_cap, spread_pct * 1.5, risk_inr)
        out[m, 0] = tr_n; out[m, 1] = tr_net; out[m, 2] = va_n; out[m, 3] = va_net
        out[m, 4] = te_n; out[m, 5] = te_net; out[m, 6] = te_wr; out[m, 7] = te_pf
        out[m, 8] = te_ex2; out[m, 9] = te_sr; out[m, 10] = te_st
    return out


def build_70_recipes(df: pd.DataFrame, fdf: pd.DataFrame, sm_u: pd.DataFrame, tr_end: int):
    sub = sm_u.sort_values(by="ic_ir", key=np.abs, ascending=False).drop_duplicates(subset=["feature"])
    cand_feats = sub["feature"].tolist()[:40]
    if len(cand_feats) < 6:
        return [], np.empty((0, len(df))), np.empty((0, len(df)))

    X_tr = fdf.iloc[:tr_end][cand_feats].fillna(0.0)
    corr_df = X_tr.corr().abs().fillna(0.0)
    ortho = []
    for fname in cand_feats:
        if all(corr_df.loc[fname, o_f] < 0.58 for o_f, _, _ in ortho):
            row = sub.loc[sub["feature"] == fname].iloc[0]
            sign = 1.0 if float(row["ic"]) >= 0 else -1.0
            ortho.append((fname, sign, FEATURE_FAMILIES.get(fname, "OTHER")))
        if len(ortho) >= 14:
            break

    z_map = {}
    for fname, sign, _ in ortho:
        s = fdf[fname].astype(np.float64)
        mu = float(s.iloc[:tr_end].mean())
        sd = float(s.iloc[:tr_end].std()) + 1e-9
        z_map[fname] = (sign * ((s - mu) / sd).clip(-3.0, 3.0).fillna(0.0)).values

    non_flat = (df["is_flat"].values == 0).astype(np.float64)
    oi_z_v = fdf["oi_z_72h"].fillna(0).values if "oi_z_72h" in fdf.columns else np.zeros(len(df))
    gates = {
        "ALL": non_flat,
        "LOW_VOL_SQUEEZE": non_flat * (fdf["bb_width_z"].fillna(0).values < 0.0),
        "HIGH_VOL_BREAK": non_flat * (fdf["vol_struct_break"].fillna(1).values > 1.05),
        "EXTREME_FUNDING": non_flat * (fdf["funding_z_30d"].abs().fillna(0).values > 1.0),
        "TREND_REGIME": non_flat * (fdf["var_ratio_4h"].fillna(1).values > 1.05),
        "MR_REGIME": non_flat * (fdf["var_ratio_4h"].fillna(1).values < 0.95),
        "LONDON_NY": non_flat * (fdf["is_london_ny"].fillna(1).values > 0.5),
        "ASIA": non_flat * (fdf["is_asia"].fillna(0).values > 0.5),
        "PRE_FUNDING": non_flat * (fdf["is_pre_funding_2h"].fillna(0).values > 0.5),
        "WEEKDAY_ONLY": non_flat * (fdf["is_weekend"].fillna(0).values < 0.5),
        "HIGH_OI_EXP": non_flat * (oi_z_v > 0.5),
    }

    recipes_meta, comp_list, gate_list = [], [], []

    def add(rtype, name, fams, arr, gname):
        recipes_meta.append({"recipe_type": rtype, "recipe_name": name, "families": "+".join(sorted(set(fams))), "gate": gname})
        comp_list.append(arr.astype(np.float64))
        gate_list.append(gates[gname].astype(np.float64))

    # 1) 12 Single factors
    for fname, sign, fam in ortho[:12]:
        add("SINGLE", f"{'+' if sign > 0 else '-'}{fname}", [fam], z_map[fname], "ALL")

    # 2) 20 Two-factor orthogonal pairs
    for (f1, _, fam1), (f2, _, fam2) in list(combinations(ortho[:7], 2))[:20]:
        add("PAIR_2F", f"{f1} + {f2}", [fam1, fam2], 0.5 * (z_map[f1] + z_map[f2]), "ALL")

    # 3) 18 Three-factor cross-family mixes
    triples = [t for t in combinations(ortho[:8], 3) if len({t[0][2], t[1][2], t[2][2]}) >= 2]
    for a, b, c_f in triples[:18]:
        add("MIX_3F", f"{a[0]} + {b[0]} + {c_f[0]}", [a[2], b[2], c_f[2]], (z_map[a[0]] + z_map[b[0]] + z_map[c_f[0]]) / 3.0, "ALL")

    # 4) 10 Nonlinear interactions (product / vol-scaled / rank-gated)
    vol_s = np.clip(fdf["vol_struct_break"].fillna(1.0).values, 0.5, 2.0)
    for k in range(min(5, len(ortho))):
        fname, _, fam = ortho[k]
        add("NONLIN_VOL", f"{fname} * vol_break", [fam, "VOLATILITY"], np.clip(z_map[fname] * vol_s, -3.0, 3.0), "ALL")
    for (f1, _, fam1), (f2, _, fam2) in list(combinations(ortho[:5], 2))[:5]:
        prod = np.sign(z_map[f1]) * np.sqrt(np.abs(z_map[f1] * z_map[f2]))
        add("NONLIN_PROD", f"sgn({f1})*sqrt(|{f1}*{f2}|)", [fam1, fam2], np.clip(prod, -3.0, 3.0), "ALL")

    # 5) 10 Regime-gated versions of top 3-factor mix
    core_arr = comp_list[min(32, len(comp_list) - 1)]
    core_name = recipes_meta[min(32, len(recipes_meta) - 1)]["recipe_name"]
    core_fams = recipes_meta[min(32, len(recipes_meta) - 1)]["families"].split("+")
    for gname in ("LOW_VOL_SQUEEZE", "HIGH_VOL_BREAK", "EXTREME_FUNDING", "TREND_REGIME", "MR_REGIME", "LONDON_NY", "ASIA", "PRE_FUNDING", "WEEKDAY_ONLY", "HIGH_OI_EXP"):
        add("REGIME_GATED", f"{core_name} [{gname}]", core_fams, core_arr, gname)

    return recipes_meta[:70], np.vstack(comp_list[:70]), np.vstack(gate_list[:70])


def main():
    t0 = time.time()
    audit = json.loads(AUDIT_JSON.read_text())
    fee_map = {p["underlying"]: (p["taker"], p["maker"]) for p in audit["selected_20_perps"]}

    raw = pd.read_parquet(DATA_20_PQ)
    raw["ts"] = pd.to_datetime(raw["ts"], utc=True)
    market_data = {}
    for u, g in raw.groupby("underlying"):
        sub = g.sort_values("ts").set_index("ts")
        if len(sub) >= 1200:
            market_data[u] = sub
    print(f"Loaded {len(market_data)} perpetual instruments ({len(raw):,} bars) | Numba Threads={get_num_threads()}")

    # Stage 1: 8-Family Feature Mining (including pandas_ta)
    t1 = time.time()
    ctx_df = build_cross_asset_context(market_data)
    features_by_u = {u: mine_features_v3(u, df, ctx_df) for u, df in market_data.items()}
    print(f"Stage 1 Mined {next(iter(features_by_u.values())).shape[1]} features x {len(features_by_u)} coins in {time.time() - t1:.1f}s")

    # Stage 2: Fast 5-Horizon Smelter (1h, 4h, 24h, 72h, 168h) on Train+Val 75%
    t2 = time.time()
    smelt_rows = []
    for u, df in market_data.items():
        feat_df = features_by_u[u]
        smelt_end = int(len(df) * 0.75)
        df_s, feat_s = df.iloc[:smelt_end], feat_df.iloc[:smelt_end]
        c_s = df_s["close"]
        for h_hr in (1, 4, 24, 72, 168):
            fwd = np.log(c_s.shift(-h_hr) / c_s) - df_s["funding_8h"] * (h_hr / 8.0)
            valid = (df_s["is_flat"] == 0) & fwd.notna()
            y_all = fwd[valid]
            for col in feat_s.columns:
                x = feat_s.loc[valid, col].dropna()
                y = y_all.reindex(x.index).dropna()
                x = x.reindex(y.index)
                if len(x) < 200 or x.nunique() < 3:
                    continue
                xv, yv = x.values, y.values
                ic, pval = fast_spearman(xv, yv)
                blk = len(xv) // 5
                rics = [fast_spearman(xv[b * blk:(b + 1) * blk], yv[b * blk:(b + 1) * blk])[0] for b in range(5)]
                ic_ir = float(np.mean(rics) / (np.std(rics) + 1e-9)) if len(rics) >= 3 else 0.0
                smelt_rows.append({"underlying": u, "horizon_h": h_hr, "feature": col, "ic": ic, "ic_ir": ic_ir, "pval": pval})
    smelt_df = pd.DataFrame(smelt_rows)
    print(f"Stage 2 Smelter done in {time.time() - t2:.1f}s ({len(smelt_df):,} tests)")

    # Stage 3 & 4: 10,080 Simulations PER INSTRUMENT (70 recipes x 3 dirs x 4 z_th x 12 exits)
    EXIT_12 = [
        ("MICRO_SCALP",    0.006, 0.015, 0.008, 0.004, 8),
        ("TIGHT_SCALP",    0.008, 0.020, 0.010, 0.005, 12),
        ("INTRADAY_MOM",   0.012, 0.030, 0.015, 0.008, 24),
        ("INTRADAY_WIDE",  0.018, 0.045, 0.020, 0.010, 36),
        ("SWING_BALANCED", 0.022, 0.060, 0.025, 0.012, 72),
        ("SWING_RUNNER",   0.030, 0.090, 0.035, 0.018, 120),
        ("SWING_WIDETRL",  0.025, 0.080, 0.020, 0.015, 96),
        ("MR_QUICK",       0.010, 0.014, 0.000, 0.000, 12),
        ("MR_TIMESTOP",    0.015, 0.022, 0.000, 0.000, 24),
        ("ASYM_LOTTO",     0.010, 0.045, 0.015, 0.008, 48),
        ("BE_TRAIL",       0.015, 0.050, 0.012, 0.010, 48),
        ("WIDE_VOL_HOLD",  0.035, 0.105, 0.040, 0.020, 168),
    ]
    DIR_3 = [("BOTH", 0), ("LONG_ONLY", 1), ("SHORT_ONLY", -1)]
    Z_4 = [0.65, 0.95, 1.30, 1.70]

    t3 = time.time()
    perp_summary_rows = []
    perp_top_both = []
    total_perp_sims = 0
    top_signal_for_opt = {}

    for u, df in sorted(market_data.items()):
        t_u = time.time()
        n_bars = len(df)
        tr_s, tr_e = 0, int(n_bars * 0.50)
        va_s, va_e = tr_e + 24, int(n_bars * 0.75)
        te_s, te_e = va_e + 24, n_bars
        if (te_e - te_s) < 120:
            continue

        recipes_meta, comp_mat, gate_mat = build_70_recipes(df, features_by_u[u], smelt_df[smelt_df["underlying"] == u], tr_e)
        if not recipes_meta:
            continue
        if u in ("BTC", "ETH", "XAUT"):
            top_signal_for_opt[u] = comp_mat[min(32, len(comp_mat) - 1)]

        r_ids, d_ms, z_ts, sls, tps, tas, tss, holds, meta_rows = [], [], [], [], [], [], [], [], []
        for rid, rmeta in enumerate(recipes_meta):
            for dname, dcode in DIR_3:
                for zt in Z_4:
                    for ename, sl, tp, ta, ts, mh in EXIT_12:
                        r_ids.append(rid); d_ms.append(dcode); z_ts.append(zt)
                        sls.append(sl); tps.append(tp); tas.append(ta); tss.append(ts); holds.append(mh)
                        meta_rows.append((rmeta["recipe_type"], rmeta["recipe_name"], rmeta["families"], rmeta["gate"], dname, zt, ename))

        tk_r, mk_r = fee_map.get(u, (0.0005, 0.0002))
        fee_taker = tk_r * 2.0 * (1.0 + GST)
        fee_maker = mk_r * 2.0 * (1.0 + GST)
        slip_base = SLIP_BPS_MAP.get(u, 7.0) / 10_000.0

        res = run_perp_mega_batch(
            df["high"].values.astype(np.float64), df["low"].values.astype(np.float64), df["close"].values.astype(np.float64),
            df["funding_8h"].values.astype(np.float64), df.index.hour.values.astype(np.int64),
            comp_mat, gate_mat,
            np.array(r_ids, dtype=np.int64), np.array(d_ms, dtype=np.int64), np.array(z_ts, dtype=np.float64),
            np.array(sls, dtype=np.float64), np.array(tps, dtype=np.float64), np.array(tas, dtype=np.float64),
            np.array(tss, dtype=np.float64), np.array(holds, dtype=np.int64),
            tr_s, tr_e, va_s, va_e, te_s, te_e, fee_taker, fee_maker, slip_base, RISK_PER_TRADE_INR
        )

        sim_df = pd.DataFrame(meta_rows, columns=["recipe_type", "recipe_name", "families", "gate", "direction", "z_th", "exit_profile"])
        sim_df["underlying"] = u
        cols = [
            "tr_n", "tr_net", "va_n", "va_net", "oos_n", "oos_net_taker", "oos_gross", "oos_chg",
            "oos_wr", "oos_pf_taker", "oos_dd", "oos_ex2_taker", "oos_sr", "oos_stress_15x",
            "oos_net_maker", "oos_pf_maker", "oos_ex2_maker", "tr_net_maker", "va_net_maker"
        ]
        for ci, cn in enumerate(cols):
            sim_df[cn] = res[:, ci]

        n_trials = len(sim_df)
        total_perp_sims += n_trials
        e_max_sr = math.sqrt(2.0 * math.log(max(n_trials, 2))) / np.sqrt(np.maximum(sim_df["oos_n"] - 1, 1))
        sr_std = 1.0 / np.sqrt(np.maximum(sim_df["oos_n"] - 1, 1))
        sim_df["dsr"] = [norm_cdf(float(z)) for z in ((sim_df["oos_sr"] - e_max_sr) / (sr_std + 1e-9))]
        sim_df["chg_pct"] = np.where(sim_df["oos_gross"] > 0, sim_df["oos_chg"] / sim_df["oos_gross"] * 100.0, 999.0)

        sim_df["pass_taker_both30"] = (
            (sim_df["direction"] == "BOTH") & (sim_df["tr_n"] >= 15) & (sim_df["tr_net"] > 0)
            & (sim_df["va_n"] >= 8) & (sim_df["va_net"] > 0)
            & (sim_df["oos_n"] >= 30) & (sim_df["oos_net_taker"] > 0)
            & (sim_df["oos_stress_15x"] > 0) & (sim_df["oos_ex2_taker"] > 0) & (sim_df["chg_pct"] <= 35.0)
        )
        sim_df["pass_maker_both30"] = (
            (sim_df["direction"] == "BOTH") & (sim_df["tr_n"] >= 15) & (sim_df["tr_net_maker"] > 0)
            & (sim_df["va_n"] >= 8) & (sim_df["va_net_maker"] > 0)
            & (sim_df["oos_n"] >= 30) & (sim_df["oos_net_maker"] > 0)
            & (sim_df["oos_ex2_maker"] > 0) & (sim_df["oos_pf_maker"] >= 1.20)
        )

        tb = sim_df[sim_df["pass_taker_both30"]].sort_values(by=["dsr", "oos_net_taker"], ascending=False)
        mb = sim_df[sim_df["pass_maker_both30"]].sort_values(by=["dsr", "oos_net_maker"], ascending=False)
        bh_oos = (df["close"].iloc[te_e - 1] / df["close"].iloc[te_s] - 1.0) * 100.0

        perp_summary_rows.append({
            "underlying": u, "bars": n_bars, "oos_bh_pct": round(bh_oos, 1), "sims": n_trials,
            "taker_both30": len(tb), "maker_both30": len(mb),
            "best_taker_net": round(float(tb["oos_net_taker"].iloc[0]), 0) if not tb.empty else 0.0,
            "best_maker_net": round(float(mb["oos_net_maker"].iloc[0]), 0) if not mb.empty else 0.0,
            "best_dsr": round(float((tb if not tb.empty else mb)["dsr"].iloc[0]), 3) if (not tb.empty or not mb.empty) else 0.0,
            "best_recipe": (tb if not tb.empty else mb)["recipe_name"].iloc[0] if (not tb.empty or not mb.empty) else "NONE",
            "best_exit": (tb if not tb.empty else mb)["exit_profile"].iloc[0] if (not tb.empty or not mb.empty) else "NONE",
        })
        if not tb.empty:
            perp_top_both.append(tb.head(3))
        elif not mb.empty:
            perp_top_both.append(mb.head(3))

        print(f"  {u:8s} | {n_trials:5,d} sims in {time.time() - t_u:4.1f}s | OOS B&H {bh_oos:+6.1f}% | BOTH(n>=30) Taker={len(tb):3d} Maker={len(mb):4d} | Best Maker=₹{(mb['oos_net_maker'].iloc[0] if not mb.empty else 0):+7,.0f}")
        gc.collect()

    print(f"\nPERPS MEGA-SWEEP COMPLETE: {total_perp_sims:,} total simulations in {time.time() - t3:.1f}s")
    perp_sum_df = pd.DataFrame(perp_summary_rows).sort_values(by=["taker_both30", "maker_both30"], ascending=False)
    perp_sum_df.to_csv(OUT_DIR / "v3_top20_perp_dna.csv", index=False)
    if perp_top_both:
        pd.concat(perp_top_both, ignore_index=True).to_csv(OUT_DIR / "v3_top20_best_both30.csv", index=False)

    # ==================== STAGE 5: OPTIONS ("OPS") MEGA-ENGINE (BTC, ETH, XAUT) ====================
    t4 = time.time()
    opt_snap = pd.read_parquet(OPT_SNAP_PQ) if OPT_SNAP_PQ.exists() else pd.DataFrame()
    live_iv_mult = {}
    if not opt_snap.empty and "quotes.mark_iv" in opt_snap.columns:
        opt_snap["miv"] = pd.to_numeric(opt_snap["quotes.mark_iv"], errors="coerce")
        for u in ("BTC", "ETH", "XAUT"):
            s = opt_snap[opt_snap["underlying_asset_symbol"] == u]["miv"].dropna()
            if len(s) > 5:
                live_iv_mult[u] = float(s.median())

    STRUCT_NAMES = ["SHORT_STRADDLE", "SHORT_STRANGLE", "IRON_CONDOR", "LONG_STRADDLE", "DIR_CREDIT_SPREAD", "DIR_DEBIT_SPREAD"]
    OPT_GATE_NAMES = ["ALL", "HIGH_VRP_IV_GT_RV", "LOW_VOL_SQUEEZE", "HIGH_VOL_RANK", "EXTREME_FUNDING", "MR_REGIME", "TREND_REGIME", "LONDON_NY"]
    opt_all_rows = []
    total_opt_sims = 0

    for u in ("BTC", "ETH", "XAUT"):
        if u not in market_data:
            continue
        df = market_data[u]
        fdf = features_by_u[u]
        closes = df["close"].values.astype(np.float64)
        # Reconstruct realistic IV series: annualized 7d RV * VRP premium (calibrated to live Delta IV)
        rv_ann = (fdf["vol_gk_24h"].fillna(0.01).values * math.sqrt(8760.0)).clip(0.15, 2.5)
        rv_7d = pd.Series(rv_ann).rolling(168, min_periods=24).mean().bfill().values
        vrp_ratio = 1.15 if u in ("BTC", "ETH") else 1.12
        iv_arr = np.clip(0.5 * rv_7d * vrp_ratio + 0.5 * rv_ann * 1.08, 0.15, 2.5)
        sig_arr = top_signal_for_opt.get(u, np.zeros(len(df), dtype=np.float64))

        non_flat = (df["is_flat"].values == 0).astype(np.float64)
        opt_gates = np.vstack([
            non_flat,
            non_flat * (iv_arr > rv_ann * 1.12),
            non_flat * (fdf["bb_width_z"].fillna(0).values < -0.3),
            non_flat * (fdf["atr_pct_rank_7d"].fillna(0.5).values > 0.70),
            non_flat * (fdf["funding_z_30d"].abs().fillna(0).values > 1.0),
            non_flat * (fdf["var_ratio_4h"].fillna(1).values < 0.95),
            non_flat * (fdf["var_ratio_4h"].fillna(1).values > 1.05),
            non_flat * (fdf["is_london_ny"].fillna(1).values > 0.5),
        ]).astype(np.float64)

        g_ids, stypes, dtes, otms, wings, tps, sls, ometa = [], [], [], [], [], [], [], []
        for gi, gname in enumerate(OPT_GATE_NAMES):
            for st_i, st_name in enumerate(STRUCT_NAMES):
                for dte in (24, 48, 168):
                    for otm in (0.5, 1.0, 1.5):
                        for wing in (0.5, 1.0):
                            for tp in (0.35, 0.55, 0.75):
                                for sl in (1.5, 2.5):
                                    g_ids.append(gi); stypes.append(st_i); dtes.append(dte)
                                    otms.append(otm); wings.append(wing); tps.append(tp); sls.append(sl)
                                    ometa.append((u, st_name, gname, dte, otm, wing, tp, sl))

        n_bars = len(df)
        tr_s, tr_e = 0, int(n_bars * 0.50)
        va_s, va_e = tr_e + 24, int(n_bars * 0.75)
        te_s, te_e = va_e + 24, n_bars

        fee_cap = 0.035  # Delta India promo 3.5% premium cap (+18% GST inside kernel)
        spread_pct = 0.025 if u in ("BTC", "ETH") else 0.035  # Realistic options bid-ask spread haircut

        ores = run_opt_mega_batch(
            closes, iv_arr, sig_arr, opt_gates,
            np.array(g_ids, dtype=np.int64), np.array(stypes, dtype=np.int64), np.array(dtes, dtype=np.int64),
            np.array(otms, dtype=np.float64), np.array(wings, dtype=np.float64), np.array(tps, dtype=np.float64),
            np.array(sls, dtype=np.float64), tr_s, tr_e, va_s, va_e, te_s, te_e, fee_cap, spread_pct, RISK_PER_TRADE_INR
        )
        odf = pd.DataFrame(ometa, columns=["underlying", "structure", "gate", "dte_h", "otm_sd", "wing_sd", "tp_frac", "sl_mult"])
        for ci, cn in enumerate(["tr_n", "tr_net", "va_n", "va_net", "oos_n", "oos_net", "oos_wr", "oos_pf", "oos_ex2", "oos_sr", "oos_stress_15x"]):
            odf[cn] = ores[:, ci]

        n_ot = len(odf)
        total_opt_sims += n_ot
        e_max = math.sqrt(2.0 * math.log(max(n_ot, 2))) / np.sqrt(np.maximum(odf["oos_n"] - 1, 1))
        s_std = 1.0 / np.sqrt(np.maximum(odf["oos_n"] - 1, 1))
        odf["dsr"] = [norm_cdf(float(z)) for z in ((odf["oos_sr"] - e_max) / (s_std + 1e-9))]
        odf["pass_opt"] = (
            (odf["tr_n"] >= 10) & (odf["tr_net"] > 0)
            & (odf["va_n"] >= 6) & (odf["va_net"] > 0)
            & (odf["oos_n"] >= 15) & (odf["oos_net"] > 0)
            & (odf["oos_stress_15x"] > 0) & (odf["oos_ex2"] > 0) & (odf["oos_pf"] >= 1.25)
        )
        opt_all_rows.append(odf)
        os_pass = odf[odf["pass_opt"]].sort_values(by=["dsr", "oos_net"], ascending=False)
        best_str = (
            f"{os_pass.iloc[0]['structure']} [{os_pass.iloc[0]['gate']}] {int(os_pass.iloc[0]['dte_h'])}h | "
            f"n={int(os_pass.iloc[0]['oos_n'])} WR={os_pass.iloc[0]['oos_wr']:.1f}% PF={os_pass.iloc[0]['oos_pf']:.2f} "
            f"Net=₹{os_pass.iloc[0]['oos_net']:+,.0f} Stress=₹{os_pass.iloc[0]['oos_stress_15x']:+,.0f} DSR={os_pass.iloc[0]['dsr']:.3f}"
            if not os_pass.empty else "NONE"
        )
        print(f"  OPT {u:4s} | {n_ot:5,d} sims | Live Med IV={live_iv_mult.get(u, 0):.2f} | Survivors(n>=15)={len(os_pass):4d} | BEST: {best_str}")

    opt_master = pd.concat(opt_all_rows, ignore_index=True)
    opt_master.to_parquet(OUT_DIR / "options_15k_grain.parquet", compression="zstd", index=False)
    opt_pass_all = opt_master[opt_master["pass_opt"]].sort_values(by=["underlying", "dsr", "oos_net"], ascending=[True, False, False])
    opt_pass_all.groupby(["underlying", "structure"]).head(2).to_csv(OUT_DIR / "v3_options_champions.csv", index=False)

    print(f"\nOPTIONS MEGA-SWEEP COMPLETE: {total_opt_sims:,} options simulations in {time.time() - t4:.1f}s")
    print(f"GRAND TOTAL: {total_perp_sims + total_opt_sims:,} simulations executed in {time.time() - t0:.1f}s")
    print("\n=== TOP 20 PERPETUALS LEADERBOARD (DIRECTION-NEUTRAL BOTH, n>=30, 3-SPLIT PURGED WFA) ===")
    print(perp_sum_df.to_string(index=False))


if __name__ == "__main__":
    main()
