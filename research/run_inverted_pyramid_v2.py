#!/usr/bin/env python3
"""
Inverted Pyramid Alpha Miner v2 — Local Multicore Numba Runner (~1,836 sims/instrument, ~20k total).
Reads full-history Parquet lake (delta_all11_1h_full.parquet), executes 7-family Ore Mine,
7-horizon Smelter (1h->168h), 3-Split Purged Walk-Forward (50/25/25 with 24h purge),
and saves smallest-grain exports to research/exports_v2/.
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
from numba import njit, prange, set_num_threads, get_num_threads

warnings.filterwarnings("ignore")

N_CPUS = os.cpu_count() or 4
try:
    set_num_threads(N_CPUS)
except Exception:
    pass

RESEARCH_DIR = Path("/Users/raj/Desktop/Crypto/research")
DATASET_PQ = RESEARCH_DIR / "delta_all11_1h_full.parquet"
OUT_DIR = RESEARCH_DIR / "exports_v2"
OUT_DIR.mkdir(parents=True, exist_ok=True)

UNIVERSE = {
    "BTC":   {"symbol": "BTCUSD",   "sleeve": "CRYPTO_CORE", "slip_bps": 4.0, "taker": 0.0005, "maker": 0.0002},
    "ETH":   {"symbol": "ETHUSD",   "sleeve": "CRYPTO_CORE", "slip_bps": 4.0, "taker": 0.0005, "maker": 0.0002},
    "SOL":   {"symbol": "SOLUSD",   "sleeve": "CRYPTO_BETA", "slip_bps": 5.0, "taker": 0.0005, "maker": 0.0002},
    "XRP":   {"symbol": "XRPUSD",   "sleeve": "CRYPTO_BETA", "slip_bps": 5.0, "taker": 0.0005, "maker": 0.0002},
    "DOGE":  {"symbol": "DOGEUSD",  "sleeve": "CRYPTO_BETA", "slip_bps": 5.0, "taker": 0.0005, "maker": 0.0002},
    "ZEC":   {"symbol": "ZECUSD",   "sleeve": "CRYPTO_BETA", "slip_bps": 6.0, "taker": 0.0005, "maker": 0.0002},
    "LTC":   {"symbol": "LTCUSD",   "sleeve": "CRYPTO_BETA", "slip_bps": 5.0, "taker": 0.0005, "maker": 0.0002},
    "AAVE":  {"symbol": "AAVEUSD",  "sleeve": "CRYPTO_BETA", "slip_bps": 6.0, "taker": 0.0005, "maker": 0.0002},
    "XAUT":  {"symbol": "XAUTUSD",  "sleeve": "RWA_METALS",  "slip_bps": 6.0, "taker": 0.0001, "maker": 0.0001},
    "SLVON": {"symbol": "SLVONUSD", "sleeve": "RWA_METALS",  "slip_bps": 7.0, "taker": 0.0001, "maker": 0.0001},
    "CRUDE": {"symbol": "OILUSD",   "sleeve": "RWA_ENERGY",  "slip_bps": 6.0, "taker": 0.0002, "maker": 0.0002},
}

CAPITAL_POOL_INR = 50_000.0
MAX_OPEN_RISK_INR = 3_000.0
RISK_PER_TRADE_INR = 500.0
GST = 0.18
TOP_ORTHO_SIGNALS = 10


def rt_fee_bps(u: str, is_maker: bool = False) -> float:
    rate = UNIVERSE[u]["maker"] if is_maker else UNIVERSE[u]["taker"]
    return rate * 2.0 * (1.0 + GST) * 10_000.0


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
    # Normal approximation for large-n Spearman p-value
    z = abs(r) * math.sqrt(max(n - 1, 1))
    pval = max(1e-300, math.erfc(z / math.sqrt(2.0)))
    return r, pval


def benjamini_hochberg(pvals: np.ndarray) -> np.ndarray:
    n = len(pvals)
    order = np.argsort(pvals)
    ranked = pvals[order]
    q = ranked * n / (np.arange(1, n + 1))
    q = np.minimum.accumulate(q[::-1])[::-1]
    out = np.empty(n)
    out[order] = np.clip(q, 0.0, 1.0)
    return out


FEATURE_FAMILIES = {}


def reg(f_df: pd.DataFrame, name: str, series: pd.Series, fam: str):
    f_df[name] = series.astype(np.float32)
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
    for u, meta in UNIVERSE.items():
        if meta["sleeve"].startswith("CRYPTO") and u in mdata:
            d = mdata[u].reindex(idx, method="ffill")
            vwap24 = (d["close"] * d["volume"]).rolling(24).sum() / (d["volume"].rolling(24).sum() + 1e-9)
            above.append((d["close"] > vwap24).astype(float))
    ctx["crypto_breadth_24h"] = pd.concat(above, axis=1).mean(axis=1) if above else 0.5
    return ctx


def mine_features(u: str, df: pd.DataFrame, ctx: pd.DataFrame) -> pd.DataFrame:
    o, h, l, c, v = df["open"], df["high"], df["low"], df["close"], df["volume"].fillna(0)
    rng = (h - l).replace(0, np.nan)
    ret1 = np.log(c / c.shift(1))
    f = pd.DataFrame(index=df.index)

    # 1. VOLATILITY & COMPRESSION
    gk = 0.5 * (np.log(h / l) ** 2) - (2 * np.log(2) - 1) * (np.log(c / o) ** 2)
    rv24 = np.sqrt(gk.clip(lower=0).rolling(24).mean())
    rv168 = np.sqrt(gk.clip(lower=0).rolling(168).mean())
    tr = pd.concat([(h - l), (h - c.shift(1)).abs(), (l - c.shift(1)).abs()], axis=1).max(axis=1)
    atr14 = tr.rolling(14).mean()
    atr_pct = atr14 / c
    bb_std = c.rolling(20).std()
    bb_w = bb_std / c
    reg(f, "vol_gk_24h", rv24, "VOLATILITY")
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
    reg(f, "is_us_open", ((hrs >= 13) & (hrs <= 17)).astype(float), "TIME_SESSION")
    reg(f, "is_asia", ((hrs >= 0) & (hrs <= 7)).astype(float), "TIME_SESSION")
    reg(f, "is_weekend", (dow >= 5).astype(float), "TIME_SESSION")

    # 6. MOMENTUM / MEAN-REVERSION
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
    delta = c.diff()
    up_g = delta.clip(lower=0).ewm(alpha=1 / 14).mean()
    dn_g = (-delta.clip(upper=0)).ewm(alpha=1 / 14).mean()
    rsi14 = 100.0 - (100.0 / (1.0 + up_g / (dn_g + 1e-9)))
    reg(f, "rsi_14_centered", (rsi14 - 50.0) / 50.0, "MOMENTUM_MR")
    vr4 = ret1.rolling(4).sum().rolling(48).var() / (4.0 * ret1.rolling(48).var() + 1e-12)
    vr24 = ret1.rolling(24).sum().rolling(168).var() / (24.0 * ret1.rolling(168).var() + 1e-12)
    reg(f, "var_ratio_4h", vr4, "MOMENTUM_MR")
    reg(f, "var_ratio_24h", vr24, "MOMENTUM_MR")

    # 7. HTF CONTEXT (non-lookahead resampled 4h & 1d, shift(1))
    for tf_rule, tf_name in (("4h", "4h"), ("1D", "1d")):
        hc = c.resample(tf_rule).last().dropna()
        if len(hc) > 30:
            h_ema_gap = ((hc.ewm(span=8).mean() - hc.ewm(span=21).mean()) / (hc + 1e-9)).shift(1)
            h_ret = np.log(hc / hc.shift(3)).shift(1)
            reg(f, f"htf_{tf_name}_ema_gap", h_ema_gap.reindex(df.index, method="ffill"), "HTF_CONTEXT")
            reg(f, f"htf_{tf_name}_mom3", h_ret.reindex(df.index, method="ffill"), "HTF_CONTEXT")

    return f.replace([np.inf, -np.inf], np.nan)


@njit(fastmath=True)
def _run_one_sim(
    highs, lows, closes, comp, gate, fund_8h, hours_utc,
    start_i, end_i, z_th, dir_mode, sl_pct, tp_pct, trail_act, trail_step, max_hold_bars,
    fee_rt_dec, slip_side_dec, risk_inr
):
    max_trades = max((end_i - start_i) // 2 + 2, 16)
    pnls = np.empty(max_trades, dtype=np.float64)
    mfe_arr = np.empty(max_trades, dtype=np.float64)
    mae_arr = np.empty(max_trades, dtype=np.float64)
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
        c = closes[i]
        h = highs[i]
        l = lows[i]
        if c <= 0.0:
            continue

        if in_pos:
            if hours_utc[i] == 0 or hours_utc[i] == 8 or hours_utc[i] == 16:
                fund_acc += (-side) * notional * fund_8h[i]

            hit = False
            exit_px = c
            if side == 1:
                if l < lw:
                    lw = l
                if l <= stop:
                    hit = True
                    exit_px = stop
                else:
                    if h > hw:
                        hw = h
                    mfe = (hw - entry) / entry
                    if trail_act > 0.0 and mfe >= trail_act:
                        tr = hw * (1.0 - trail_step)
                        if tr > stop:
                            stop = tr
                        if c <= stop:
                            hit = True
                            exit_px = stop
                    if not hit and h >= target:
                        hit = True
                        exit_px = target
            else:
                if h > hw:
                    hw = h
                if h >= stop:
                    hit = True
                    exit_px = stop
                else:
                    if l < lw:
                        lw = l
                    mfe = (entry - lw) / entry
                    if trail_act > 0.0 and mfe >= trail_act:
                        tr = lw * (1.0 + trail_step)
                        if tr < stop:
                            stop = tr
                        if c >= stop:
                            hit = True
                            exit_px = stop
                    if not hit and l <= target:
                        hit = True
                        exit_px = target

            if not hit and (i - open_bar) >= max_hold_bars:
                hit = True
                exit_px = c

            if hit:
                fill_exit = exit_px * (1.0 - slip_side_dec) if side == 1 else exit_px * (1.0 + slip_side_dec)
                ret = ((fill_exit - entry) / entry) if side == 1 else ((entry - fill_exit) / entry)
                gross = notional * ret
                chg = notional * fee_rt_dec
                net = gross - chg + fund_acc
                gross_sum += gross
                chg_sum += chg
                cum += net
                if cum > peak:
                    peak = cum
                dd = cum - peak
                if dd < max_dd:
                    max_dd = dd
                if cnt < max_trades:
                    pnls[cnt] = net
                    mfe_arr[cnt] = ((hw - entry) / entry) if side == 1 else ((entry - lw) / entry)
                    mae_arr[cnt] = ((entry - lw) / entry) if side == 1 else ((hw - entry) / entry)
                    cnt += 1
                in_pos = False

        if (not in_pos) and gate[i] > 0.5:
            v = comp[i]
            sig = 0
            if v >= z_th and dir_mode >= 0:
                sig = 1
            elif v <= -z_th and dir_mode <= 0:
                sig = -1
            if sig != 0:
                side = sig
                entry = c * (1.0 + slip_side_dec) if side == 1 else c * (1.0 - slip_side_dec)
                notional = risk_inr / max(sl_pct, 0.004)
                stop = entry * (1.0 - sl_pct) if side == 1 else entry * (1.0 + sl_pct)
                target = entry * (1.0 + tp_pct) if side == 1 else entry * (1.0 - tp_pct)
                hw = entry
                lw = entry
                open_bar = i
                fund_acc = 0.0
                in_pos = True

    if cnt == 0:
        return 0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0

    p_slice = pnls[:cnt]
    wins = 0
    gw = 0.0
    gl = 0.0
    for k in range(cnt):
        if p_slice[k] > 0.0:
            wins += 1
            gw += p_slice[k]
        else:
            gl -= p_slice[k]
    pf = gw / (gl + 1e-9)
    wr = (wins * 100.0) / cnt
    net_sum = gw - gl

    s_p = np.sort(p_slice)
    ex_top2 = 0.0
    if cnt > 2:
        for k in range(cnt - 2):
            ex_top2 += s_p[k]
    mu = net_sum / cnt
    var = 0.0
    for k in range(cnt):
        d = p_slice[k] - mu
        var += d * d
    sd = math.sqrt(var / max(cnt - 1, 1))
    sr = mu / (sd + 1e-9)

    win_mfe = 0.0
    win_mae = 0.0
    if wins > 0:
        wm = np.empty(wins, dtype=np.float64)
        wa = np.empty(wins, dtype=np.float64)
        wi = 0
        for k in range(cnt):
            if p_slice[k] > 0.0:
                wm[wi] = mfe_arr[k]
                wa[wi] = mae_arr[k]
                wi += 1
        wm = np.sort(wm)
        wa = np.sort(wa)
        win_mfe = wm[wins // 2] * 100.0
        win_mae = wa[min(int(wins * 0.75), wins - 1)] * 100.0

    return cnt, net_sum, gross_sum, chg_sum, wr, pf, max_dd, ex_top2, sr, win_mfe, win_mae


@njit(parallel=True, fastmath=True)
def run_combinatorial_batch(
    highs, lows, closes, fund_8h, hours_utc,
    comp_mat, gate_mat,
    recipe_ids, dir_modes, z_ths, sls, tps, tas, tss, holds,
    tr_s, tr_e, va_s, va_e, te_s, te_e,
    fee_taker, fee_maker, slip_base, risk_inr
):
    M = len(recipe_ids)
    out = np.zeros((M, 21), dtype=np.float64)
    for m in prange(M):
        rid = recipe_ids[m]
        dm = dir_modes[m]
        zt = z_ths[m]
        sl = sls[m]
        tp = tps[m]
        ta = tas[m]
        ts = tss[m]
        mh = holds[m]
        comp = comp_mat[rid]
        gate = gate_mat[rid]

        tr_n, tr_net, _, _, _, _, _, _, _, _, _ = _run_one_sim(
            highs, lows, closes, comp, gate, fund_8h, hours_utc,
            tr_s, tr_e, zt, dm, sl, tp, ta, ts, mh, fee_taker, slip_base, risk_inr
        )
        va_n, va_net, _, _, _, _, _, _, _, _, _ = _run_one_sim(
            highs, lows, closes, comp, gate, fund_8h, hours_utc,
            va_s, va_e, zt, dm, sl, tp, ta, ts, mh, fee_taker, slip_base, risk_inr
        )
        # Also evaluate maker on Train+Val so maker-only strategies pass 3-split WFA cleanly!
        _, tr_mk, _, _, _, _, _, _, _, _, _ = _run_one_sim(
            highs, lows, closes, comp, gate, fund_8h, hours_utc,
            tr_s, tr_e, zt, dm, sl, tp, ta, ts, mh, fee_maker, slip_base * 0.5, risk_inr
        )
        _, va_mk, _, _, _, _, _, _, _, _, _ = _run_one_sim(
            highs, lows, closes, comp, gate, fund_8h, hours_utc,
            va_s, va_e, zt, dm, sl, tp, ta, ts, mh, fee_maker, slip_base * 0.5, risk_inr
        )
        te_n, te_net, te_g, te_c, te_wr, te_pf, te_dd, te_ex2, te_sr, te_mfe, te_mae = _run_one_sim(
            highs, lows, closes, comp, gate, fund_8h, hours_utc,
            te_s, te_e, zt, dm, sl, tp, ta, ts, mh, fee_taker, slip_base, risk_inr
        )
        _, te_st, _, _, _, _, _, _, _, _, _ = _run_one_sim(
            highs, lows, closes, comp, gate, fund_8h, hours_utc,
            te_s, te_e, zt, dm, sl, tp, ta, ts, mh, fee_taker, slip_base * 1.5, risk_inr
        )
        _, te_mk, _, _, _, mk_pf, _, mk_ex2, _, _, _ = _run_one_sim(
            highs, lows, closes, comp, gate, fund_8h, hours_utc,
            te_s, te_e, zt, dm, sl, tp, ta, ts, mh, fee_maker, slip_base * 0.5, risk_inr
        )

        out[m, 0] = tr_n
        out[m, 1] = tr_net
        out[m, 2] = va_n
        out[m, 3] = va_net
        out[m, 4] = te_n
        out[m, 5] = te_net
        out[m, 6] = te_g
        out[m, 7] = te_c
        out[m, 8] = te_wr
        out[m, 9] = te_pf
        out[m, 10] = te_dd
        out[m, 11] = te_ex2
        out[m, 12] = te_sr
        out[m, 13] = te_mfe
        out[m, 14] = te_mae
        out[m, 15] = te_st
        out[m, 16] = te_mk
        out[m, 17] = mk_pf
        out[m, 18] = mk_ex2
        out[m, 19] = tr_mk
        out[m, 20] = va_mk
    return out


def build_recipes(u: str, df: pd.DataFrame, fdf: pd.DataFrame, sm_u: pd.DataFrame, tr_end: int):
    sub = sm_u.sort_values(by="ic_ir", key=np.abs, ascending=False).drop_duplicates(subset=["feature"])
    cand_feats = sub["feature"].tolist()[:30]
    if len(cand_feats) < 4:
        return [], np.empty((0, len(df))), np.empty((0, len(df)))

    # Greedy correlation orthogonalization (|corr| < 0.55) strictly on Train split
    X_tr = fdf.iloc[:tr_end][cand_feats].fillna(0.0)
    corr_df = X_tr.corr().abs().fillna(0.0)
    ortho = []
    for fname in cand_feats:
        if all(corr_df.loc[fname, o_f] < 0.55 for o_f, _, _ in ortho):
            row = sub.loc[sub["feature"] == fname].iloc[0]
            sign = 1.0 if float(row["ic"]) >= 0 else -1.0
            ortho.append((fname, sign, FEATURE_FAMILIES.get(fname, "OTHER")))
        if len(ortho) >= TOP_ORTHO_SIGNALS:
            break

    z_map = {}
    for fname, sign, _ in ortho:
        s = fdf[fname].astype(np.float64)
        mu = float(s.iloc[:tr_end].mean())
        sd = float(s.iloc[:tr_end].std()) + 1e-9
        z_map[fname] = (sign * ((s - mu) / sd).clip(-3.0, 3.0).fillna(0.0)).values

    non_flat = (df["is_flat"].values == 0).astype(np.float64)
    gates = {
        "ALL": non_flat,
        "LOW_VOL_SQUEEZE": non_flat * (fdf["bb_width_z"].fillna(0).values < 0.0),
        "HIGH_VOL_BREAK": non_flat * (fdf["vol_struct_break"].fillna(1).values > 1.05),
        "EXTREME_FUNDING": non_flat * (fdf["funding_z_30d"].abs().fillna(0).values > 1.0),
        "TREND_REGIME": non_flat * (fdf["var_ratio_4h"].fillna(1).values > 1.05),
        "MR_REGIME": non_flat * (fdf["var_ratio_4h"].fillna(1).values < 0.95),
        "LONDON_NY": non_flat * (fdf["is_london_ny"].fillna(1).values > 0.5),
    }

    recipes_meta, comp_list, gate_list = [], [], []

    def add_recipe(rtype, name, fams, arr, gname):
        recipes_meta.append({"recipe_type": rtype, "recipe_name": name, "families": "+".join(sorted(set(fams))), "gate": gname})
        comp_list.append(arr.astype(np.float64))
        gate_list.append(gates[gname].astype(np.float64))

    for fname, sign, fam in ortho[:8]:
        s_lbl = "+" if sign > 0 else "-"
        add_recipe("SINGLE", f"{s_lbl}{fname}", [fam], z_map[fname], "ALL")

    for (f1, s1, fam1), (f2, s2, fam2) in list(combinations(ortho[:6], 2))[:12]:
        add_recipe("PAIR_2F", f"{f1} + {f2}", [fam1, fam2], 0.5 * (z_map[f1] + z_map[f2]), "ALL")

    triples = [t for t in combinations(ortho[:7], 3) if len({t[0][2], t[1][2], t[2][2]}) >= 2]
    for a, b, c_f in triples[:8]:
        add_recipe("MIX_3F", f"{a[0]} + {b[0]} + {c_f[0]}", [a[2], b[2], c_f[2]], (z_map[a[0]] + z_map[b[0]] + z_map[c_f[0]]) / 3.0, "ALL")

    core_arr = comp_list[-1]
    core_name = recipes_meta[-1]["recipe_name"]
    core_fams = recipes_meta[-1]["families"].split("+")
    for gname in ("LOW_VOL_SQUEEZE", "HIGH_VOL_BREAK", "EXTREME_FUNDING", "TREND_REGIME", "MR_REGIME", "LONDON_NY"):
        add_recipe("REGIME_GATED", f"{core_name} [{gname}]", core_fams, core_arr, gname)

    return recipes_meta, np.vstack(comp_list), np.vstack(gate_list)


def main():
    t0 = time.time()
    print(f"Starting Inverted Pyramid v2 Local Runner | Numba Threads={get_num_threads()} (CPUs={N_CPUS})")
    raw = pd.read_parquet(DATASET_PQ)
    raw["ts"] = pd.to_datetime(raw["ts"], utc=True)

    market_data = {}
    for u in UNIVERSE:
        sub = raw[raw["underlying"] == u].sort_values("ts").set_index("ts")
        if not sub.empty:
            market_data[u] = sub
    print(f"Loaded {len(market_data)} instruments ({len(raw):,} total 1h bars) in {time.time() - t0:.1f}s")

    # Stage 1: 7-Family Feature Mining
    t1 = time.time()
    ctx_df = build_cross_asset_context(market_data)
    features_by_u = {u: mine_features(u, df, ctx_df) for u, df in market_data.items()}
    print(f"Stage 1 Mined {next(iter(features_by_u.values())).shape[1]} features x {len(features_by_u)} coins in {time.time() - t1:.1f}s")

    # Stage 2: 7-Horizon Smelter (strictly on first 75% Train+Val)
    t2 = time.time()
    HORIZONS_H = [1, 4, 8, 24, 48, 72, 168]
    smelt_rows = []
    for u, df in market_data.items():
        feat_df = features_by_u[u]
        meta = UNIVERSE[u]
        taker_rt = rt_fee_bps(u, False) + 2.0 * meta["slip_bps"]
        maker_rt = rt_fee_bps(u, True) + 1.0 * meta["slip_bps"]
        smelt_end = int(len(df) * 0.75)
        df_s, feat_s = df.iloc[:smelt_end], feat_df.iloc[:smelt_end]
        c_s = df_s["close"]

        for h_hr in HORIZONS_H:
            fwd_ret = np.log(c_s.shift(-h_hr) / c_s) - df_s["funding_8h"] * (h_hr / 8.0)
            valid = (df_s["is_flat"] == 0) & fwd_ret.notna()
            y_all = fwd_ret[valid]
            for col in feat_s.columns:
                x = feat_s.loc[valid, col].dropna()
                y = y_all.reindex(x.index).dropna()
                x = x.reindex(y.index)
                if len(x) < 250 or x.nunique() < 3:
                    continue
                xv, yv = x.values, y.values
                ic, pval = fast_spearman(xv, yv)
                blk_sz = len(xv) // 6
                rics = [fast_spearman(xv[b * blk_sz:(b + 1) * blk_sz], yv[b * blk_sz:(b + 1) * blk_sz])[0] for b in range(6)]
                ic_ir = float(np.mean(rics) / (np.std(rics) + 1e-9)) if len(rics) >= 3 else 0.0
                q20, q80 = np.percentile(xv, [20, 80])
                q5_q1_bps = float((yv[xv >= q80].mean() - yv[xv <= q20].mean()) * 10_000.0) if q80 > q20 else 0.0
                smelt_rows.append({
                    "underlying": u, "horizon_h": h_hr, "feature": col, "family": FEATURE_FAMILIES.get(col, "OTHER"),
                    "n": len(x), "ic": round(ic, 4), "ic_ir": round(ic_ir, 2), "q5_q1_bps": round(q5_q1_bps, 1),
                    "maker_rt_bps": round(maker_rt, 1), "taker_rt_bps": round(taker_rt, 1), "pval": pval,
                })

    smelt_df = pd.DataFrame(smelt_rows)
    smelt_df["fdr_q"] = benjamini_hochberg(smelt_df["pval"].values)
    smelt_df["passes_maker"] = (smelt_df["fdr_q"] < 0.05) & (smelt_df["q5_q1_bps"].abs() >= 2.0 * smelt_df["maker_rt_bps"]) & (smelt_df["ic_ir"].abs() >= 0.30)
    smelt_df["passes_taker"] = (smelt_df["fdr_q"] < 0.05) & (smelt_df["q5_q1_bps"].abs() >= 2.5 * smelt_df["taker_rt_bps"]) & (smelt_df["ic_ir"].abs() >= 0.35)
    smelt_df.to_csv(OUT_DIR / "stage2_smelted_ic_v2.csv", index=False)
    print(f"Stage 2 Smelter done in {time.time() - t2:.1f}s | {len(smelt_df):,} tests | Maker pass: {int(smelt_df['passes_maker'].sum())} | Taker pass: {int(smelt_df['passes_taker'].sum())}")

    # Stage 3 & 4: Massive Parallel Combinatorial Sweep
    EXIT_PROFILES = [
        ("TIGHT_SCALP",    0.008, 0.020, 0.010, 0.005, 12),
        ("INTRADAY_MOM",   0.012, 0.030, 0.015, 0.008, 24),
        ("INTRADAY_WIDE",  0.018, 0.045, 0.020, 0.010, 36),
        ("SWING_BALANCED", 0.022, 0.060, 0.025, 0.012, 72),
        ("SWING_RUNNER",   0.030, 0.090, 0.035, 0.018, 120),
        ("MR_TIMESTOP",    0.015, 0.022, 0.000, 0.000, 24),
    ]
    DIR_MODES = [("BOTH", 0), ("LONG_ONLY", 1), ("SHORT_ONLY", -1)]
    Z_GRID = [0.75, 1.10, 1.50]

    t3 = time.time()
    all_sim_dfs = []
    purge_bars = 24
    for u, df in market_data.items():
        t_u = time.time()
        n_bars = len(df)
        tr_s, tr_e = 0, int(n_bars * 0.50)
        va_s, va_e = tr_e + purge_bars, int(n_bars * 0.75)
        te_s, te_e = va_e + purge_bars, n_bars
        if (te_e - te_s) < 100:
            continue

        sm_u = smelt_df[smelt_df["underlying"] == u]
        recipes_meta, comp_mat, gate_mat = build_recipes(u, df, features_by_u[u], sm_u, tr_e)
        if not recipes_meta:
            continue

        r_ids, d_ms, z_ts, sls, tps, tas, tss, holds, meta_rows = [], [], [], [], [], [], [], [], []
        for rid, rmeta in enumerate(recipes_meta):
            for dname, dcode in DIR_MODES:
                for zt in Z_GRID:
                    for ename, sl, tp, ta, ts, mh in EXIT_PROFILES:
                        r_ids.append(rid); d_ms.append(dcode); z_ts.append(zt)
                        sls.append(sl); tps.append(tp); tas.append(ta); tss.append(ts); holds.append(mh)
                        meta_rows.append({
                            "underlying": u, "sleeve": UNIVERSE[u]["sleeve"],
                            "recipe_type": rmeta["recipe_type"], "recipe_name": rmeta["recipe_name"],
                            "families": rmeta["families"], "gate": rmeta["gate"],
                            "direction": dname, "z_th": zt, "exit_profile": ename,
                            "sl_pct": sl, "tp_pct": tp, "trail_act": ta, "trail_step": ts, "max_hold_bars": mh,
                        })

        res = run_combinatorial_batch(
            df["high"].values.astype(np.float64), df["low"].values.astype(np.float64), df["close"].values.astype(np.float64),
            df["funding_8h"].values.astype(np.float64), df.index.hour.values.astype(np.int64),
            comp_mat, gate_mat,
            np.array(r_ids, dtype=np.int64), np.array(d_ms, dtype=np.int64), np.array(z_ts, dtype=np.float64),
            np.array(sls, dtype=np.float64), np.array(tps, dtype=np.float64), np.array(tas, dtype=np.float64),
            np.array(tss, dtype=np.float64), np.array(holds, dtype=np.int64),
            tr_s, tr_e, va_s, va_e, te_s, te_e,
            rt_fee_bps(u, False) / 10_000.0, rt_fee_bps(u, True) / 10_000.0, UNIVERSE[u]["slip_bps"] / 10_000.0, RISK_PER_TRADE_INR
        )

        sim_df = pd.DataFrame(meta_rows)
        cols = [
            "tr_n", "tr_net", "va_n", "va_net", "oos_n", "oos_net_taker", "oos_gross", "oos_chg",
            "oos_wr_pct", "oos_pf_taker", "oos_max_dd", "oos_ex_top2_taker", "oos_sr", "win_mfe_p50", "win_mae_p75",
            "oos_stress_1_5x", "oos_net_maker", "oos_pf_maker", "oos_ex_top2_maker", "tr_net_maker", "va_net_maker"
        ]
        for ci, cname in enumerate(cols):
            sim_df[cname] = res[:, ci]

        n_trials = len(sim_df)
        e_max_sr = math.sqrt(2.0 * math.log(max(n_trials, 2))) / np.sqrt(np.maximum(sim_df["oos_n"] - 1, 1))
        sr_std = 1.0 / np.sqrt(np.maximum(sim_df["oos_n"] - 1, 1))
        sim_df["dsr"] = [norm_cdf(float(z)) for z in ((sim_df["oos_sr"] - e_max_sr) / (sr_std + 1e-9))]
        sim_df["chg_pct_of_gross"] = np.where(sim_df["oos_gross"] > 0, sim_df["oos_chg"] / sim_df["oos_gross"] * 100.0, 999.0)

        # Strict 3-split Purged Walk-Forward gates (Train>0 & Val>0 & Blind OOS>0 + Stress + Ex-Top2)
        sim_df["pass_taker"] = (
            (sim_df["tr_n"] >= 12) & (sim_df["tr_net"] > 0)
            & (sim_df["va_n"] >= 6) & (sim_df["va_net"] > 0)
            & (sim_df["oos_n"] >= 8) & (sim_df["oos_net_taker"] > 0)
            & (sim_df["oos_stress_1_5x"] > 0) & (sim_df["oos_ex_top2_taker"] > 0)
            & (sim_df["chg_pct_of_gross"] <= 35.0)
        )
        sim_df["pass_maker"] = (
            (sim_df["tr_n"] >= 12) & (sim_df["tr_net_maker"] > 0)
            & (sim_df["va_n"] >= 6) & (sim_df["va_net_maker"] > 0)
            & (sim_df["oos_n"] >= 8) & (sim_df["oos_net_maker"] > 0)
            & (sim_df["oos_ex_top2_maker"] > 0) & (sim_df["oos_pf_maker"] >= 1.20)
        )
        all_sim_dfs.append(sim_df)
        print(f"  {u:6s} | {n_trials:,} sims in {time.time() - t_u:4.1f}s | Taker Pass: {int(sim_df['pass_taker'].sum()):3d} | Maker Pass: {int(sim_df['pass_maker'].sum()):3d} | Best Taker OOS: ₹{sim_df['oos_net_taker'].max():+,.0f} | Best Maker OOS: ₹{sim_df['oos_net_maker'].max():+,.0f}")
        gc.collect()

    master = pd.concat(all_sim_dfs, ignore_index=True)
    master.to_parquet(OUT_DIR / "all_simulations_grain.parquet", compression="zstd", index=False)
    print(f"\nCOMPLETED {len(master):,} TOTAL SIMULATIONS in {time.time() - t3:.1f}s")

    # Stage 5: Smallest-Grain DNA & Top Survivors
    dna_rows, top_list, diamonds, graveyard = [], [], [], []
    for u, grp in master.groupby("underlying"):
        n_tot = len(grp)
        t_s = grp[grp["pass_taker"]].sort_values(by=["oos_pf_taker", "oos_net_taker"], ascending=False)
        m_s = grp[grp["pass_maker"]].sort_values(by=["oos_pf_maker", "oos_net_maker"], ascending=False)
        use_df = t_s if len(t_s) >= 3 else (m_s if len(m_s) >= 3 else grp[grp["oos_n"] >= 8])
        mcol = "oos_net_taker" if len(t_s) >= 3 else "oos_net_maker"
        dna_rows.append({
            "underlying": u, "sleeve": UNIVERSE[u]["sleeve"], "total_sims": n_tot,
            "taker_pass": len(t_s), "maker_pass": len(m_s),
            "robust_pct": round(max(len(t_s), len(m_s)) / max(n_tot, 1) * 100.0, 2),
            "exec_verdict": "TAKER_VIABLE" if len(t_s) > 0 else ("MAKER_ONLY" if len(m_s) > 0 else "NO_EDGE"),
            "best_dir": use_df.groupby("direction")[mcol].mean().idxmax() if not use_df.empty else "NONE",
            "best_exit": use_df.groupby("exit_profile")[mcol].mean().idxmax() if not use_df.empty else "NONE",
            "best_rtype": use_df.groupby("recipe_type")[mcol].mean().idxmax() if not use_df.empty else "NONE",
            "best_fam": use_df.groupby("families")[mcol].mean().idxmax() if not use_df.empty else "NONE",
            "best_gate": use_df.groupby("gate")[mcol].mean().idxmax() if not use_df.empty else "NONE",
            "med_maker_bonus_inr": round(float((grp["oos_net_maker"] - grp["oos_net_taker"]).median()), 1),
        })
        pool = t_s if len(t_s) > 0 else m_s
        if not pool.empty:
            top5 = pool.drop_duplicates(subset=["recipe_name", "direction"]).head(5).copy()
            top5["selected_exec"] = "TAKER" if len(t_s) > 0 else "MAKER"
            top_list.append(top5)
            diamonds.append(top5.iloc[0].to_dict())
        else:
            graveyard.append(grp.sort_values(by="oos_net_maker", ascending=False).iloc[0].to_dict())

    dna_df = pd.DataFrame(dna_rows)
    dna_df.to_csv(OUT_DIR / "per_instrument_dna.csv", index=False)
    (OUT_DIR / "grain_attribution_summary.json").write_text(json.dumps(dna_rows, indent=2))
    if top_list:
        pd.concat(top_list, ignore_index=True).to_csv(OUT_DIR / "per_instrument_best_recipes.csv", index=False)
    (OUT_DIR / "diamonds_v2_export.json").write_text(json.dumps(diamonds, indent=2, default=str))
    (OUT_DIR / "graveyard_v2_export.json").write_text(json.dumps(graveyard, indent=2, default=str))

    print("\n=== PER-INSTRUMENT SMALLEST-GRAIN DNA ===")
    print(dna_df.to_string(index=False))
    print("\n=== TOP CHAMPION PER SURVIVING INSTRUMENT ===")
    for d in diamonds:
        print(
            f"  {d['underlying']:6s} [{d['selected_exec']:5s}] | {d['direction']:10s} | {d['exit_profile']:14s} | "
            f"OOS n={int(d['oos_n']):3d} WR={d['oos_wr_pct']:4.1f}% | "
            f"Taker=₹{d['oos_net_taker']:+7,.0f} (PF {d['oos_pf_taker']:.2f}, 1.5x=₹{d['oos_stress_1_5x']:+7,.0f}) | "
            f"Maker=₹{d['oos_net_maker']:+7,.0f} (PF {d['oos_pf_maker']:.2f}) | DSR={d['dsr']:.3f} | {d['recipe_name']}"
        )
    print(f"\nTOTAL WALL TIME: {time.time() - t0:.1f}s")


if __name__ == "__main__":
    main()
