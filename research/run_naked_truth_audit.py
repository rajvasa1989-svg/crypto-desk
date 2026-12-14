#!/usr/bin/env python3
"""
THE NAKED TRUTH AUDIT — Multi-Timeframe, Multi-Archetype, Walk-Forward OOS Stress Test
on Delta Exchange India (Perpetuals + Options).
"""
import json
import math
import time
from pathlib import Path
import numpy as np
import pandas as pd
from numba import njit

OUT_DIR = Path("/Users/raj/Desktop/Crypto/research/exports_naked_truth")
OUT_DIR.mkdir(parents=True, exist_ok=True)
RES_DIR = Path("/Users/raj/Desktop/Crypto/research")

CORE8 = ["BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD", "DOGEUSD", "LTCUSD", "ZECUSD", "AAVEUSD"]


# =============================================================================
# NUMBA BACKTEST ENGINE (EXACT OHLC BAR EXECUTION, NO LOOKAHEAD)
# =============================================================================
@njit(cache=True)
def backtest_signals(
    open_p, high_p, low_p, close_p, atr_p,
    sig_long, sig_short,
    sl_mult, tp_mult, max_hold, fee_rt,
    direction_mode,  # 0=BOTH, 1=LONG_ONLY, -1=SHORT_ONLY
    start_idx, end_idx
):
    """
    Signal at bar i -> enter at open[i+1].
    Conservative intrabar ordering: SL checked before TP.
    Returns: n_trades, win_rate, pf, total_ret, max_dd, sharpe, pf_ex_top3
    """
    n = end_idx - start_idx
    if n < 30:
        return 0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0

    pnls = np.empty(n, dtype=np.float64)
    n_trades = 0

    pos = 0
    entry = 0.0
    sl = 0.0
    tp = 0.0
    hold = 0

    i = start_idx
    while i < end_idx - 1:
        if pos == 0:
            enter_dir = 0
            if direction_mode >= 0 and sig_long[i] == 1:
                enter_dir = 1
            elif direction_mode <= 0 and sig_short[i] == 1:
                enter_dir = -1

            if enter_dir != 0 and atr_p[i] > 0.0 and open_p[i + 1] > 0.0:
                pos = enter_dir
                entry = open_p[i + 1]
                a = atr_p[i]
                if pos == 1:
                    sl = entry - sl_mult * a
                    tp = entry + tp_mult * a
                else:
                    sl = entry + sl_mult * a
                    tp = entry - tp_mult * a
                hold = 0
                i += 1
                continue
            i += 1
        else:
            hold += 1
            exited = False
            exit_p = close_p[i]
            if pos == 1:
                if low_p[i] <= sl:
                    exit_p = sl
                    exited = True
                elif high_p[i] >= tp:
                    exit_p = tp
                    exited = True
                elif hold >= max_hold:
                    exit_p = close_p[i]
                    exited = True
            else:
                if high_p[i] >= sl:
                    exit_p = sl
                    exited = True
                elif low_p[i] <= tp:
                    exit_p = tp
                    exited = True
                elif hold >= max_hold:
                    exit_p = close_p[i]
                    exited = True

            if exited:
                raw_ret = (exit_p - entry) / entry if pos == 1 else (entry - exit_p) / entry
                net_ret = raw_ret - fee_rt
                pnls[n_trades] = net_ret
                n_trades += 1
                pos = 0
            i += 1

    if n_trades < 5:
        return n_trades, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0

    arr = pnls[:n_trades]
    wins = 0
    gross_win = 0.0
    gross_loss = 0.0
    eq = 0.0
    peak = 0.0
    max_dd = 0.0
    for k in range(n_trades):
        r = arr[k]
        if r > 0.0:
            wins += 1
            gross_win += r
        else:
            gross_loss += -r
        eq += r
        if eq > peak:
            peak = eq
        dd = peak - eq
        if dd > max_dd:
            max_dd = dd

    wr = wins / n_trades
    pf = gross_win / gross_loss if gross_loss > 1e-12 else (99.0 if gross_win > 0 else 0.0)
    mean_r = eq / n_trades
    var = 0.0
    for k in range(n_trades):
        d = arr[k] - mean_r
        var += d * d
    std_r = math.sqrt(var / max(1, n_trades - 1))
    sharpe = (mean_r / std_r) * math.sqrt(n_trades) if std_r > 1e-12 else 0.0

    # Outlier check: drop top 3 trades
    s_arr = np.sort(arr)
    drop_k = min(3, n_trades - 1)
    gw2 = 0.0
    gl2 = 0.0
    for k in range(n_trades - drop_k):
        r = s_arr[k]
        if r > 0.0:
            gw2 += r
        else:
            gl2 += -r
    pf_ex3 = gw2 / gl2 if gl2 > 1e-12 else (99.0 if gw2 > 0 else 0.0)

    return n_trades, wr, pf, eq, max_dd, sharpe, pf_ex3


def compute_atr(df: pd.DataFrame, period: int = 14) -> np.ndarray:
    h = df["high"].values
    l = df["low"].values
    c = df["close"].values
    prev_c = np.roll(c, 1)
    prev_c[0] = c[0]
    tr = np.maximum(h - l, np.maximum(np.abs(h - prev_c), np.abs(l - prev_c)))
    return pd.Series(tr).ewm(alpha=1.0 / period, adjust=False).mean().values


def resample_ohlcv(df_1h: pd.DataFrame, rule: str) -> pd.DataFrame:
    out = []
    for sym, g in df_1h.groupby("symbol"):
        g = g.sort_values("ts").copy()
        g["dt"] = pd.to_datetime(g["ts"], unit="s", utc=True)
        g = g.set_index("dt")
        agg = {
            "ts": "first",
            "open": "first",
            "high": "max",
            "low": "min",
            "close": "last",
            "volume": "sum",
        }
        for col in ("oi", "funding_8h", "mark_close", "spot_close"):
            if col in g.columns:
                agg[col] = "last"
        r = g.resample(rule).agg(agg).dropna(subset=["open", "close"]).reset_index(drop=True)
        r["symbol"] = sym
        out.append(r)
    return pd.concat(out, ignore_index=True)


# =============================================================================
# PART A: MULTI-TIMEFRAME MICROSTRUCTURE GROUND REALITY
# =============================================================================
def run_part_a(tf_data: dict):
    rows = []
    for tf_name, df in tf_data.items():
        for sym in CORE8:
            g = df[df["symbol"] == sym].sort_values("ts")
            if len(g) < 100:
                continue
            c = g["close"].values
            ret = np.diff(np.log(c))
            med_range_pct = np.median((g["high"].values - g["low"].values) / c) * 100.0
            atr_pct = np.median(compute_atr(g, 14) / c) * 100.0
            taker_to_atr = 0.10 / atr_pct if atr_pct > 0 else 999.0
            maker_to_atr = 0.04 / atr_pct if atr_pct > 0 else 999.0
            rho1 = float(pd.Series(ret).autocorr(lag=1))
            # Lo-MacKinlay Variance Ratio VR(4)
            ret4 = np.log(c[4:] / c[:-4])
            vr4 = float(np.var(ret4) / (4.0 * np.var(ret))) if np.var(ret) > 0 else 1.0
            rows.append({
                "tf": tf_name,
                "symbol": sym,
                "bars": len(g),
                "med_bar_range_pct": round(med_range_pct, 4),
                "med_atr14_pct": round(atr_pct, 4),
                "taker_fee_pct_of_atr": round(taker_to_atr * 100.0, 1),
                "maker_fee_pct_of_atr": round(maker_to_atr * 100.0, 1),
                "lag1_autocorr": round(rho1, 4),
                "vr4": round(vr4, 3),
                "regime": "MEAN_REV" if vr4 < 0.92 else ("TRENDING" if vr4 > 1.08 else "RANDOM_WALK"),
            })
    res = pd.DataFrame(rows)
    res.to_csv(OUT_DIR / "part_a_timeframe_microstructure.csv", index=False)
    return res


# =============================================================================
# PART B: MULTI-TIMEFRAME, MULTI-ARCHETYPE WALK-FORWARD OOS SWEEP
# =============================================================================
def build_signals_for_coin(g: pd.DataFrame, tf_name: str):
    c = pd.Series(g["close"].values)
    h = pd.Series(g["high"].values)
    l = pd.Series(g["low"].values)
    v = pd.Series(g["volume"].values)
    ret1 = c.pct_change()

    signals = {}

    # 1. Mean Reversion (Z-Score)
    for win in (20, 48):
        ma = c.rolling(win).mean()
        sd = c.rolling(win).std().replace(0, np.nan)
        z = (c - ma) / sd
        for thr in (1.8, 2.3):
            signals[f"MR_Z{win}_{thr}"] = (
                (z < -thr).astype(np.int8).values,
                (z > thr).astype(np.int8).values,
            )

    # 2. Trend Breakout (Donchian)
    for win in (20, 50):
        hi = h.rolling(win).max().shift(1)
        lo = l.rolling(win).min().shift(1)
        signals[f"TREND_DON{win}"] = (
            (c > hi).astype(np.int8).values,
            (c < lo).astype(np.int8).values,
        )

    # 3. EMA Trend Pullback
    ema_f = c.ewm(span=20, adjust=False).mean()
    ema_s = c.ewm(span=50, adjust=False).mean()
    ema_200 = c.ewm(span=200, adjust=False).mean()
    signals["TREND_EMA_PULLBACK"] = (
        ((ema_f > ema_s) & (ema_s > ema_200) & (l <= ema_f) & (c > ema_f)).astype(np.int8).values,
        ((ema_f < ema_s) & (ema_s < ema_200) & (h >= ema_f) & (c < ema_f)).astype(np.int8).values,
    )

    # 4. Volatility Squeeze Breakout (BB width bottom 20% -> break)
    bb_ma = c.rolling(20).mean()
    bb_sd = c.rolling(20).std()
    bb_w = (2 * bb_sd) / bb_ma
    sq = bb_w < bb_w.rolling(100).quantile(0.20)
    signals["VOL_SQUEEZE_BRK"] = (
        (sq.shift(1).fillna(False) & (c > bb_ma + 1.5 * bb_sd)).astype(np.int8).values,
        (sq.shift(1).fillna(False) & (c < bb_ma - 1.5 * bb_sd)).astype(np.int8).values,
    )

    # 5. Perp OI-Unwind / Squeeze (Manish Short-Covering mechanic on real OI!)
    if "oi" in g.columns and g["oi"].notna().sum() > 200 and (g["oi"] > 0).sum() > 200:
        oi = pd.Series(g["oi"].values).replace(0, np.nan).ffill()
        oi_chg = oi.pct_change(4)
        p_chg = c.pct_change(4)
        # Short covering: price up > 1% while OI drops > 2% (shorts trapped & unwinding)
        # Long unwinding: price down > 1% while OI drops > 2% (longs liquidated)
        signals["OI_UNWIND_SQUEEZE"] = (
            ((p_chg > 0.01) & (oi_chg < -0.02)).astype(np.int8).values,
            ((p_chg < -0.01) & (oi_chg < -0.02)).astype(np.int8).values,
        )
        # Fresh momentum buildup: price up & OI surging > 3%
        signals["OI_MOMENTUM_BUILD"] = (
            ((p_chg > 0.01) & (oi_chg > 0.03)).astype(np.int8).values,
            ((p_chg < -0.01) & (oi_chg > 0.03)).astype(np.int8).values,
        )

    # 6. Funding + Basis Contrarian (crowded positioning fade)
    if "funding_8h" in g.columns and g["funding_8h"].notna().sum() > 200:
        fund = pd.Series(g["funding_8h"].values).fillna(0.0)
        f_z = (fund - fund.rolling(72).mean()) / fund.rolling(72).std().replace(0, np.nan)
        signals["FUNDING_CROWD_FADE"] = (
            (f_z < -2.0).astype(np.int8).values,
            (f_z > 2.0).astype(np.int8).values,
        )

    if "mark_close" in g.columns and "spot_close" in g.columns:
        basis = (pd.Series(g["mark_close"].values) - pd.Series(g["spot_close"].values)) / pd.Series(g["spot_close"].values).replace(0, np.nan)
        b_z = (basis - basis.rolling(72).mean()) / basis.rolling(72).std().replace(0, np.nan)
        signals["BASIS_EXTREME_FADE"] = (
            (b_z < -2.2).astype(np.int8).values,
            (b_z > 2.2).astype(np.int8).values,
        )

    return signals


def run_part_b(tf_data: dict):
    rows = []
    sl_tp_grid = [
        (1.5, 2.0, 12),
        (1.5, 3.0, 24),
        (2.0, 3.0, 24),
        (2.0, 4.0, 48),
        (2.5, 5.0, 72),
    ]
    dir_modes = [(0, "BOTH"), (1, "LONG"), (-1, "SHORT")]
    fee_modes = [(0.0010, "TAKER_10bps"), (0.0004, "MAKER_4bps")]

    for tf_name in ("15m", "1h", "4h", "1d"):
        df = tf_data[tf_name]
        for sym in CORE8:
            g = df[df["symbol"] == sym].sort_values("ts").reset_index(drop=True)
            n = len(g)
            if n < 250:
                continue
            split = int(n * 0.60)
            open_p = g["open"].values.astype(np.float64)
            high_p = g["high"].values.astype(np.float64)
            low_p = g["low"].values.astype(np.float64)
            close_p = g["close"].values.astype(np.float64)
            atr_p = compute_atr(g, 14).astype(np.float64)

            sig_dict = build_signals_for_coin(g, tf_name)
            for sig_name, (sl_arr, ss_arr) in sig_dict.items():
                for sl_m, tp_m, mh in sl_tp_grid:
                    for dm, dm_name in dir_modes:
                        for fee_rt, fee_name in fee_modes:
                            is_n, is_wr, is_pf, is_ret, is_dd, is_sh, is_pf3 = backtest_signals(
                                open_p, high_p, low_p, close_p, atr_p,
                                sl_arr, ss_arr, sl_m, tp_m, mh, fee_rt, dm, 60, split
                            )
                            if is_n < 15 or is_pf < 1.15:
                                continue
                            oos_n, oos_wr, oos_pf, oos_ret, oos_dd, oos_sh, oos_pf3 = backtest_signals(
                                open_p, high_p, low_p, close_p, atr_p,
                                sl_arr, ss_arr, sl_m, tp_m, mh, fee_rt, dm, split, n
                            )
                            # Stress test at 1.5x fees on OOS
                            _, _, oos_pf_stress, oos_ret_stress, _, _, _ = backtest_signals(
                                open_p, high_p, low_p, close_p, atr_p,
                                sl_arr, ss_arr, sl_m, tp_m, mh, fee_rt * 1.5, dm, split, n
                            )
                            rows.append({
                                "tf": tf_name,
                                "symbol": sym,
                                "signal": sig_name,
                                "dir": dm_name,
                                "fee_mode": fee_name,
                                "sl_tp_mh": f"{sl_m}/{tp_m}/{mh}",
                                "is_n": is_n,
                                "is_pf": round(is_pf, 3),
                                "is_ret_pct": round(is_ret * 100, 1),
                                "oos_n": oos_n,
                                "oos_wr_pct": round(oos_wr * 100, 1),
                                "oos_pf": round(oos_pf, 3),
                                "oos_pf_ex3": round(oos_pf3, 3),
                                "oos_pf_15x_fee": round(oos_pf_stress, 3),
                                "oos_ret_pct": round(oos_ret * 100, 1),
                                "oos_dd_pct": round(oos_dd * 100, 1),
                                "oos_sharpe": round(oos_sh, 2),
                            })

    res = pd.DataFrame(rows)
    res.to_csv(OUT_DIR / "part_b_multitf_walkforward_all.csv", index=False)
    return res


# =============================================================================
# PART C: OPTIONS BATTLE ROYALE (MANISH ROLLING STRADDLE vs STATIC vs IRON CONDOR)
# =============================================================================
def bs_straddle_price(S, K, T, sigma):
    """Black-Scholes ATM/near-ATM call + put price (r=0)."""
    if T <= 1e-6 or sigma <= 1e-6:
        return abs(S - K)
    st = sigma * math.sqrt(T)
    d1 = (math.log(S / K) + 0.5 * sigma * sigma * T) / st
    d2 = d1 - st
    nd1 = 0.5 * (1.0 + math.erf(d1 / math.sqrt(2.0)))
    nd2 = 0.5 * (1.0 + math.erf(d2 / math.sqrt(2.0)))
    call = S * nd1 - K * nd2
    put = K * (1.0 - nd2) - S * (1.0 - nd1)
    return call, put


def run_part_c_options(df_1h: pd.DataFrame):
    """
    Compare on 1,000+ daily 24h cycles of BTC & ETH with LIVE Delta L2 spread drag + 3.5% promo fee+GST:
    1. Static ATM Straddle (no SL & 1.5x SL)
    2. Manish 0.5x Combined-Premium Symmetric Rolling Straddle (roll both legs when |S - K| >= 0.5 * P0)
    3. Untested-Leg Roll (Straddle -> Strangle)
    4. Defined-Risk Iron Condor (Unfiltered vs VRP-Filtered IV > 24h RV & 7d RV < 65% vs Vol-Squeeze)
    """
    # Calibrated from our LIVE Delta L2 Orderbook Audit:
    # BTC L2 spread drag = 4.0%, ETH L2 spread drag = 13.0%
    # Delta promo fee + 18% GST = 4.13% of option premium
    l2_drag_map = {"BTCUSD": 0.040, "ETHUSD": 0.130}
    fee_prem_pct = 0.0413
    iv_vrp_mult = 1.15  # conservative implied-to-realized vol pricing

    summary_rows = []
    for sym in ("BTCUSD", "ETHUSD"):
        g = df_1h[df_1h["symbol"] == sym].sort_values("ts").reset_index(drop=True)
        g["dt"] = pd.to_datetime(g["ts"], unit="s", utc=True)
        g["date"] = g["dt"].dt.date
        g["ret"] = np.log(g["close"] / g["close"].shift(1))
        g["rv24"] = g["ret"].rolling(24).std() * math.sqrt(8760)
        g["rv7d"] = g["ret"].rolling(168).std() * math.sqrt(8760)
        g["rv30d"] = g["ret"].rolling(720).std() * math.sqrt(8760)

        l2_drag = l2_drag_map[sym]
        days = [d for d, grp in g.groupby("date") if len(grp) == 24 and pd.notna(grp["rv30d"].iloc[0])]
        split_idx = int(len(days) * 0.60)
        day_groups = {d: grp.reset_index(drop=True) for d, grp in g.groupby("date") if d in set(days)}

        # Strategies to evaluate
        strats = {
            "STATIC_STRADDLE_NO_SL": [],
            "STATIC_STRADDLE_SL150": [],
            "MANISH_05X_ROLL_STRADDLE": [],
            "UNTESTED_LEG_ROLL": [],
            "IC_125SIG_UNFILTERED": [],
            "IC_125SIG_VRP_FILTER": [],
            "IC_125SIG_SQUEEZE_FILTER": [],
        }

        for idx_d, d in enumerate(days):
            grp = day_groups[d]
            S0 = float(grp["open"].iloc[0])
            rv24 = max(0.15, float(grp["rv24"].iloc[0]))
            rv7d = max(0.15, float(grp["rv7d"].iloc[0]))
            rv30d = max(0.15, float(grp["rv30d"].iloc[0]))
            # Market IV tracks blend of 7d/30d RV with modest VRP
            iv = max(0.25, 0.5 * rv7d + 0.5 * rv30d) * iv_vrp_mult
            T0 = 1.0 / 365.0

            c0, p0 = bs_straddle_price(S0, S0, T0, iv)
            P0 = c0 + p0
            # Friction on entry (L2 spread + fee+GST)
            entry_fric = P0 * (l2_drag + fee_prem_pct)
            S_end = float(grp["close"].iloc[-1])

            # 1. Static Straddle (no SL)
            payoff_end = abs(S_end - S0)
            pnl_static = (P0 - payoff_end - entry_fric) / S0 * 100.0
            strats["STATIC_STRADDLE_NO_SL"].append((idx_d, pnl_static))

            # 2. Static Straddle (1.5x combined premium SL)
            sl_hit = False
            pnl_sl = pnl_static
            for hr in range(24):
                Sh = float(grp["close"].iloc[hr])
                T_rem = max(1e-5, (23 - hr) / 8760.0)
                ch, ph = bs_straddle_price(Sh, S0, T_rem, iv)
                cur_val = ch + ph
                if cur_val >= 1.5 * P0:
                    exit_fric = cur_val * (l2_drag + fee_prem_pct)
                    pnl_sl = (P0 - cur_val - entry_fric - exit_fric) / S0 * 100.0
                    sl_hit = True
                    break
            strats["STATIC_STRADDLE_SL150"].append((idx_d, pnl_sl))

            # 3. Manish 0.5x Combined-Premium Symmetric Rolling Straddle (cap 4 rolls/day)
            K_cur = S0
            P_ref = P0
            realized_usd = P0 - entry_fric
            rolls = 0
            for hr in range(23):
                Sh = float(grp["close"].iloc[hr])
                if abs(Sh - K_cur) >= 0.5 * P_ref and rolls < 4:
                    T_rem = max(1e-5, (23 - hr) / 8760.0)
                    # Close old straddle at Sh (pay spread + fee)
                    c_old, p_old = bs_straddle_price(Sh, K_cur, T_rem, iv)
                    old_val = c_old + p_old
                    realized_usd -= old_val * (1.0 + l2_drag + fee_prem_pct)
                    # Open new ATM straddle at Sh (pay spread + fee)
                    c_new, p_new = bs_straddle_price(Sh, Sh, T_rem, iv)
                    new_val = c_new + p_new
                    realized_usd += new_val * (1.0 - l2_drag - fee_prem_pct)
                    K_cur = Sh
                    P_ref = new_val
                    rolls += 1
            # Expiry settlement of final straddle
            realized_usd -= abs(S_end - K_cur)
            strats["MANISH_05X_ROLL_STRADDLE"].append((idx_d, realized_usd / S0 * 100.0))

            # 4. Untested-Leg Roll (roll only winning leg closer to spot when spot moves >= 0.5 * P0, max 2 rolls)
            Kc, Kp = S0, S0
            realized_u = P0 - entry_fric
            u_rolls = 0
            for hr in range(23):
                Sh = float(grp["close"].iloc[hr])
                if abs(Sh - S0) >= 0.5 * P0 and u_rolls < 2:
                    T_rem = max(1e-5, (23 - hr) / 8760.0)
                    if Sh > Kc:
                        # Spot rallied -> put is untested, roll put up to Sh
                        _, p_old = bs_straddle_price(Sh, Kp, T_rem, iv)
                        _, p_new = bs_straddle_price(Sh, Sh, T_rem, iv)
                        realized_u -= p_old * (1.0 + l2_drag + fee_prem_pct)
                        realized_u += p_new * (1.0 - l2_drag - fee_prem_pct)
                        Kp = Sh
                        u_rolls += 1
                    elif Sh < Kp:
                        # Spot dropped -> call is untested, roll call down to Sh
                        c_old, _ = bs_straddle_price(Sh, Kc, T_rem, iv)
                        c_new, _ = bs_straddle_price(Sh, Sh, T_rem, iv)
                        realized_u -= c_old * (1.0 + l2_drag + fee_prem_pct)
                        realized_u += c_new * (1.0 - l2_drag - fee_prem_pct)
                        Kc = Sh
                        u_rolls += 1
            realized_u -= max(0.0, S_end - Kc) + max(0.0, Kp - S_end)
            strats["UNTESTED_LEG_ROLL"].append((idx_d, realized_u / S0 * 100.0))

            # 5. Defined-Risk Iron Condor (1.25 sigma short, 2.5 sigma wing)
            sig1d = iv / math.sqrt(365.0)
            Kc_s = S0 * (1.0 + 1.25 * sig1d)
            Kp_s = S0 * (1.0 - 1.25 * sig1d)
            Kc_b = S0 * (1.0 + 2.50 * sig1d)
            Kp_b = S0 * (1.0 - 2.50 * sig1d)
            cs, _ = bs_straddle_price(S0, Kc_s, T0, iv)
            _, ps = bs_straddle_price(S0, Kp_s, T0, iv)
            cb, _ = bs_straddle_price(S0, Kc_b, T0, iv)
            _, pb = bs_straddle_price(S0, Kp_b, T0, iv)
            ic_credit = (cs + ps) - (cb + pb)
            ic_fric = (cs + ps + cb + pb) * (l2_drag + fee_prem_pct)
            ic_payoff = (
                max(0.0, S_end - Kc_s) - max(0.0, S_end - Kc_b)
                + max(0.0, Kp_s - S_end) - max(0.0, Kp_b - S_end)
            )
            # Return on Risk (Max Loss = wing_width - net_credit)
            wing_w = Kc_b - Kc_s
            max_risk = max(1e-6, wing_w - max(0.0, ic_credit - ic_fric))
            ic_ror = (ic_credit - ic_fric - ic_payoff) / max_risk * 100.0
            strats["IC_125SIG_UNFILTERED"].append((idx_d, ic_ror))

            # VRP filter: IV > 1.25 * 24h RV AND 7d RV < 65%
            if iv > 1.25 * rv24 and rv7d < 0.65:
                strats["IC_125SIG_VRP_FILTER"].append((idx_d, ic_ror))
            # Vol Squeeze filter: 24h RV < 0.75 * 30d RV AND 7d RV < 65%
            if rv24 < 0.75 * rv30d and rv7d < 0.65:
                strats["IC_125SIG_SQUEEZE_FILTER"].append((idx_d, ic_ror))

        for st_name, pairs in strats.items():
            oos_vals = np.array([v for i, v in pairs if i >= split_idx], dtype=np.float64)
            all_vals = np.array([v for _, v in pairs], dtype=np.float64)
            if len(oos_vals) < 10:
                continue
            wr = float((oos_vals > 0).mean() * 100.0)
            gw = float(oos_vals[oos_vals > 0].sum())
            gl = float(abs(oos_vals[oos_vals < 0].sum()))
            pf = gw / gl if gl > 1e-9 else 99.0
            eq = np.cumsum(oos_vals)
            dd = float(np.max(np.maximum.accumulate(eq) - eq))
            worst = float(oos_vals.min())
            summary_rows.append({
                "symbol": sym,
                "strategy": st_name,
                "oos_days": len(oos_vals),
                "oos_wr_pct": round(wr, 1),
                "oos_pf": round(pf, 2),
                "oos_sum_pct": round(float(oos_vals.sum()), 1),
                "oos_max_dd_pct": round(dd, 1),
                "oos_worst_day_pct": round(worst, 2),
                "all_pf": round(float(all_vals[all_vals > 0].sum() / max(1e-9, abs(all_vals[all_vals < 0].sum()))), 2),
            })

    res = pd.DataFrame(summary_rows)
    res.to_csv(OUT_DIR / "part_c_options_battle_royale.csv", index=False)
    return res


def main():
    t0 = time.time()
    df_5m = pd.read_parquet(RES_DIR / "delta_core8_5m.parquet")
    df_15m = pd.read_parquet(RES_DIR / "delta_core8_15m.parquet")
    df_1h = pd.read_parquet(RES_DIR / "delta_top20_1h_full.parquet")
    df_1h = df_1h[df_1h["symbol"].isin(CORE8)].copy()
    df_4h = resample_ohlcv(df_1h, "4h")
    df_1d = resample_ohlcv(df_1h, "1D")

    tf_data = {"5m": df_5m, "15m": df_15m, "1h": df_1h, "4h": df_4h, "1d": df_1d}

    print("=== PART A: MULTI-TIMEFRAME MICROSTRUCTURE GROUND REALITY ===")
    res_a = run_part_a(tf_data)
    agg_a = res_a.groupby("tf")[["med_atr14_pct", "taker_fee_pct_of_atr", "maker_fee_pct_of_atr", "vr4"]].mean()
    print(agg_a.loc[["5m", "15m", "1h", "4h", "1d"]].to_string())

    print("\n=== PART B: MULTI-TIMEFRAME WALK-FORWARD OOS PERPS ===")
    res_b = run_part_b(tf_data)
    print(f"Total IS-passing configs tested on OOS: {len(res_b):,}")
    if len(res_b) > 0:
        # Strict Naked Truth Gate: OOS n>=15, OOS PF >= 1.25, PF_ex3 >= 1.10, 1.5x_fee PF >= 1.15
        truth = res_b[
            (res_b["oos_n"] >= 15)
            & (res_b["oos_pf"] >= 1.25)
            & (res_b["oos_pf_ex3"] >= 1.10)
            & (res_b["oos_pf_15x_fee"] >= 1.15)
        ].sort_values(["fee_mode", "oos_sharpe"], ascending=[False, False])
        truth.to_csv(OUT_DIR / "part_b_naked_truth_survivors.csv", index=False)
        print(f"STRICT NAKED-TRUTH OOS SURVIVORS: {len(truth)}")
        print("\nSurvivors by Timeframe & Fee Mode:")
        if len(truth) > 0:
            print(truth.groupby(["tf", "fee_mode"]).size().to_string())
            print("\nTop 15 Taker-Surviving OOS Perp Edges:")
            t_sub = truth[truth["fee_mode"] == "TAKER_10bps"].head(15)
            print(t_sub[["tf", "symbol", "signal", "dir", "oos_n", "oos_wr_pct", "oos_pf", "oos_pf_ex3", "oos_pf_15x_fee", "oos_ret_pct", "oos_dd_pct"]].to_string(index=False))
            print("\nTop 10 Maker-Surviving OOS Perp Edges:")
            m_sub = truth[truth["fee_mode"] == "MAKER_4bps"].head(10)
            print(m_sub[["tf", "symbol", "signal", "dir", "oos_n", "oos_wr_pct", "oos_pf", "oos_pf_ex3", "oos_pf_15x_fee", "oos_ret_pct", "oos_dd_pct"]].to_string(index=False))

    print("\n=== PART C: OPTIONS BATTLE ROYALE (OOS WITH LIVE L2 SPREAD DRAG) ===")
    res_c = run_part_c_options(df_1h)
    print(res_c.to_string(index=False))

    print(f"\nCompleted full Naked Truth Audit in {time.time() - t0:.1f}s")


if __name__ == "__main__":
    main()
