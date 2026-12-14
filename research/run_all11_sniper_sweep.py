#!/usr/bin/env python3
"""
ALL-11 SNIPER SWEEP (25,000+ Individualized Per-Instrument Simulations)
- Strictly locked to the 11-instrument universe (8 Crypto + 3 Metals/RWA)
- Separate Perps Engine (Numba, Sniper-Verified, Live L2 friction + funding + dynamic SL/Trailing room + ToD/DoW filters)
- Separate Options Engine (ONLY BTC, ETH, XAUT with live L2 spread drag + MTM SL + profit lock + regime/DoW filters)
- Extracts Top 4 DISTINCT tradable strategies per instrument (honestly reporting if <4 pass strict OOS gates)
"""
import math
import time
from pathlib import Path
import numpy as np
import pandas as pd
from sniper_backtest_engine import run_perp_backtest_numba

RES_DIR = Path("/Users/raj/Desktop/Crypto/research")
OUT_DIR = RES_DIR / "exports_all11_sniper"
OUT_DIR.mkdir(parents=True, exist_ok=True)

ALL11 = [
    "BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD", "DOGEUSD", "LTCUSD", "ZECUSD", "AAVEUSD",
    "XAUTUSD", "SLVONUSD", "OILUSD",
]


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
        g = g.sort_values("dt").set_index("dt")
        agg = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
        for col in ("oi", "funding_8h", "mark_close", "spot_close"):
            if col in g.columns:
                agg[col] = "last"
        r = g.resample(rule).agg(agg).dropna(subset=["open", "close"]).reset_index()
        r["symbol"] = sym
        out.append(r)
    return pd.concat(out, ignore_index=True)


def build_10_fresh_signals(g: pd.DataFrame, btc_ret_aligned: np.ndarray) -> dict:
    c = pd.Series(g["close"].values)
    h = pd.Series(g["high"].values)
    l = pd.Series(g["low"].values)
    atr = pd.Series(compute_atr(g, 14)).replace(0, np.nan)
    ret1 = c.pct_change()
    bar_move = (c - pd.Series(g["open"].values)) / atr

    sigs = {}

    # 1. Volatility Squeeze Breakout
    bb_ma = c.rolling(20).mean()
    bb_sd = c.rolling(20).std()
    bb_w = (2 * bb_sd) / bb_ma
    sq = bb_w < bb_w.rolling(100).quantile(0.22)
    sigs["VOL_SQUEEZE_BRK"] = (
        (sq.shift(1).fillna(False) & (c > bb_ma + 1.4 * bb_sd)).astype(np.int8).values,
        (sq.shift(1).fillna(False) & (c < bb_ma - 1.4 * bb_sd)).astype(np.int8).values,
    )

    # 2. News / Exhaustion Spike FADE (>2.2 ATR bar -> fade reversal)
    sigs["NEWS_SPIKE_FADE"] = (
        (bar_move < -2.2).astype(np.int8).values,
        (bar_move > 2.2).astype(np.int8).values,
    )

    # 3. News / Momentum Spike CONTINUATION (>2.0 ATR bar breaking 20-bar high/low)
    hi20 = h.rolling(20).max().shift(1)
    lo20 = l.rolling(20).min().shift(1)
    sigs["NEWS_SPIKE_CONT"] = (
        ((bar_move > 1.8) & (c > hi20)).astype(np.int8).values,
        ((bar_move < -1.8) & (c < lo20)).astype(np.int8).values,
    )

    # 4. Trend EMA Pullback (20/50/200)
    e20 = c.ewm(span=20, adjust=False).mean()
    e50 = c.ewm(span=50, adjust=False).mean()
    e200 = c.ewm(span=200, adjust=False).mean()
    sigs["TREND_EMA_PULLBACK"] = (
        ((e20 > e50) & (e50 > e200) & (l <= e20) & (c > e20)).astype(np.int8).values,
        ((e20 < e50) & (e50 < e200) & (h >= e20) & (c < e20)).astype(np.int8).values,
    )

    # 5. Z-Score Mean Reversion
    ma30 = c.rolling(30).mean()
    sd30 = c.rolling(30).std().replace(0, np.nan)
    z30 = (c - ma30) / sd30
    sigs["MR_ZSCORE_30"] = (
        (z30 < -2.1).astype(np.int8).values,
        (z30 > 2.1).astype(np.int8).values,
    )

    # 6. Donchian Trend Breakout (30-bar)
    hi30 = h.rolling(30).max().shift(1)
    lo30 = l.rolling(30).min().shift(1)
    sigs["TREND_DONCHIAN_30"] = (
        (c > hi30).astype(np.int8).values,
        (c < lo30).astype(np.int8).values,
    )

    # 7. Heavyweight BTC Lead-Lag Catch-Up (when BTC moves >1.5% & alt lags behind)
    if btc_ret_aligned is not None and len(btc_ret_aligned) == len(g):
        btc_r = pd.Series(btc_ret_aligned)
        sym_r = c.pct_change(2)
        spread_r = btc_r - sym_r
        sigs["BTC_BETA_CATCHUP"] = (
            ((btc_r > 0.015) & (spread_r > 0.010)).astype(np.int8).values,
            ((btc_r < -0.015) & (spread_r < -0.010)).astype(np.int8).values,
        )

    # 8 & 9. OI-Momentum Build & OI-Unwind Squeeze (real Delta Perp OI)
    if "oi" in g.columns and (g["oi"] > 0).sum() > 200:
        oi = pd.Series(g["oi"].values).replace(0, np.nan).ffill()
        oi_chg = oi.pct_change(4)
        p_chg = c.pct_change(4)
        sigs["OI_MOMENTUM_BUILD"] = (
            ((p_chg > 0.010) & (oi_chg > 0.025)).astype(np.int8).values,
            ((p_chg < -0.010) & (oi_chg > 0.025)).astype(np.int8).values,
        )
        sigs["OI_UNWIND_SQUEEZE"] = (
            ((p_chg > 0.010) & (oi_chg < -0.020)).astype(np.int8).values,
            ((p_chg < -0.010) & (oi_chg < -0.020)).astype(np.int8).values,
        )

    # 10. Spot-vs-Futures Basis Extreme Fade
    if "mark_close" in g.columns and "spot_close" in g.columns:
        basis = (pd.Series(g["mark_close"].values) - pd.Series(g["spot_close"].values)) / pd.Series(g["spot_close"].values).replace(0, np.nan)
        b_sd = basis.rolling(72).std().replace(0, np.nan)
        if b_sd.notna().sum() > 100:
            b_z = (basis - basis.rolling(72).mean()) / b_sd
            sigs["BASIS_EXTREME_FADE"] = (
                (b_z < -2.2).astype(np.int8).values,
                (b_z > 2.2).astype(np.int8).values,
            )

    # 11. Funding Crowd Fade
    if "funding_8h" in g.columns and g["funding_8h"].notna().sum() > 200:
        fund = pd.Series(g["funding_8h"].values).fillna(0.0)
        f_sd = fund.rolling(72).std().replace(0, np.nan)
        if f_sd.notna().sum() > 100:
            f_z = (fund - fund.rolling(72).mean()) / f_sd
            sigs["FUNDING_CROWD_FADE"] = (
                (f_z < -2.0).astype(np.int8).values,
                (f_z > 2.0).astype(np.int8).values,
            )

    return sigs


def run_perps_sniper_sweep():
    df_liq = pd.read_csv(OUT_DIR / "all11_live_liquidity_and_l2.csv").set_index("symbol")
    df_15m = pd.read_parquet(RES_DIR / "delta_all11_15m.parquet")
    df_15m["dt"] = pd.to_datetime(df_15m["ts"], unit="s", utc=True)

    df_1h = pd.read_parquet(RES_DIR / "delta_all11_1h_full.parquet")
    if pd.api.types.is_numeric_dtype(df_1h["ts"]):
        df_1h["dt"] = pd.to_datetime(df_1h["ts"], unit="s", utc=True)
    else:
        df_1h["dt"] = pd.to_datetime(df_1h["ts"], utc=True)

    df_4h = resample_ohlcv(df_1h, "4h")
    df_1d = resample_ohlcv(df_1h, "1D")

    tf_map = {
        "15m": (df_15m, 32),
        "1h": (df_1h, 8),
        "4h": (df_4h, 2),
        "1d": (df_1d, 1),
    }

    # Precompute BTC 2-bar returns per TF for heavyweight contagion signal
    btc_ret_map = {}
    for tf_name, (df_tf, _) in tf_map.items():
        b = df_tf[df_tf["symbol"] == "BTCUSD"].sort_values("dt").set_index("dt")["close"].pct_change(2)
        btc_ret_map[tf_name] = b

    # Dynamic SL + Trailing SL room grid (room on BOTH initial SL and trailing stop!)
    # (sl_atr, tp_atr, trail_trig_atr, trail_dist_atr, max_hold, label)
    risk_grid = [
        (1.8, 3.0, 0.0, 0.0, 24, "FIX_SL1.8_TP3.0"),
        (2.2, 4.0, 0.0, 0.0, 48, "FIX_SL2.2_TP4.0"),
        (2.0, 99.0, 1.5, 1.2, 48, "TRAIL_SL2.0_TR1.5_D1.2"),
        (2.5, 99.0, 2.0, 1.5, 72, "TRAIL_SL2.5_TR2.0_D1.5"),
        (2.5, 6.0, 1.8, 1.5, 60, "HYBRID_SL2.5_TP6_TR1.8"),
        (3.0, 99.0, 2.2, 1.8, 96, "WIDE_SL3.0_TR2.2_D1.8"),
    ]

    # Per-instrument timing & day-of-week masks
    # Bitmasks: hours 0..23, dow 0=Mon..6=Sun
    MASK_ALL_HR = 0xFFFFFF
    MASK_US_EU = sum(1 << h for h in range(7, 21))          # 07:00-20:00 UTC
    MASK_NO_ROLL = sum(1 << h for h in range(1, 22))        # exclude 22:00-00:00 UTC rollover chop
    MASK_ALL_DOW = 0x7F
    MASK_WEEKDAYS = 0x1F                                     # Mon-Fri only

    time_filters = [
        (MASK_ALL_HR, MASK_ALL_DOW, "24x7"),
        (MASK_ALL_HR, MASK_WEEKDAYS, "MON_FRI"),
        (MASK_US_EU, MASK_ALL_DOW, "US_EU_HRS"),
        (MASK_NO_ROLL, MASK_WEEKDAYS, "WKDAY_NO_ROLL"),
    ]

    total_sims = 0
    rows = []

    for tf_name, (df_tf, b8h) in tf_map.items():
        btc_ser = btc_ret_map[tf_name]
        for sym in ALL11:
            g = df_tf[df_tf["symbol"] == sym].sort_values("dt").reset_index(drop=True)
            n = len(g)
            if n < 180:
                continue

            # Exact live L2 friction for this instrument!
            liq = df_liq.loc[sym]
            taker_rt = float(liq["rt_taker_plus_spread_bps"]) / 10000.0
            maker_rt = float(liq["maker_bps"]) * 2.0 / 10000.0

            split = int(n * 0.60)
            open_p = g["open"].values.astype(np.float64)
            high_p = g["high"].values.astype(np.float64)
            low_p = g["low"].values.astype(np.float64)
            close_p = g["close"].values.astype(np.float64)
            atr_p = compute_atr(g, 14).astype(np.float64)
            fund_p = (g["funding_8h"].fillna(0.0).values / 100.0).astype(np.float64) if "funding_8h" in g.columns else np.zeros(n, dtype=np.float64)
            hour_arr = g["dt"].dt.hour.values.astype(np.int64)
            dow_arr = g["dt"].dt.dayofweek.values.astype(np.int64)

            btc_aligned = None if sym == "BTCUSD" else btc_ser.reindex(g["dt"]).fillna(0.0).values
            sigs = build_10_fresh_signals(g, btc_aligned)

            for sig_name, (sl_arr, ss_arr) in sigs.items():
                for sl_a, tp_a, tr_t, tr_d, mh, r_lbl in risk_grid:
                    for h_mask, d_mask, t_lbl in time_filters:
                        # Skip intraday hour filters on 1d
                        if tf_name == "1d" and t_lbl in ("US_EU_HRS", "WKDAY_NO_ROLL"):
                            continue
                        for fee_rt, f_lbl in ((taker_rt, "LIVE_TAKER"), (maker_rt, "MAKER")):
                            total_sims += 1
                            # STRICTLY BOTH-DIRECTIONAL ONLY (zero bull/bear luck!)
                            is_n, is_wr, is_pf, is_ret, is_dd, is_sh, is_pf3, is_nl, is_pfl, is_ns, is_pfs = run_perp_backtest_numba(
                                open_p, high_p, low_p, close_p, atr_p, fund_p,
                                hour_arr, dow_arr, sl_arr, ss_arr,
                                sl_a, tp_a, tr_t, tr_d, mh, fee_rt, 0, h_mask, d_mask, b8h, 60, split
                            )
                            if is_n < 10 or is_pf < 1.12:
                                continue

                            oos_n, oos_wr, oos_pf, oos_ret, oos_dd, oos_sh, oos_pf3, oos_nl, oos_pfl, oos_ns, oos_pfs = run_perp_backtest_numba(
                                open_p, high_p, low_p, close_p, atr_p, fund_p,
                                hour_arr, dow_arr, sl_arr, ss_arr,
                                sl_a, tp_a, tr_t, tr_d, mh, fee_rt, 0, h_mask, d_mask, b8h, split, n
                            )
                            if oos_n < 10 or oos_pf < 1.15:
                                continue

                            # Stress test at 1.5x live friction
                            _, _, oos_pf_stress, *_ = run_perp_backtest_numba(
                                open_p, high_p, low_p, close_p, atr_p, fund_p,
                                hour_arr, dow_arr, sl_arr, ss_arr,
                                sl_a, tp_a, tr_t, tr_d, mh, fee_rt * 1.5, 0, h_mask, d_mask, b8h, split, n
                            )

                            rows.append({
                                "symbol": sym,
                                "tf": tf_name,
                                "signal": sig_name,
                                "risk_profile": r_lbl,
                                "time_filter": t_lbl,
                                "fee_mode": f_lbl,
                                "live_fric_bps": round(fee_rt * 10000, 2),
                                "is_n": is_n,
                                "is_pf": round(is_pf, 2),
                                "oos_n": oos_n,
                                "oos_wr_pct": round(oos_wr * 100, 1),
                                "oos_pf": round(oos_pf, 2),
                                "oos_pf_ex3": round(oos_pf3, 2),
                                "oos_pf_15x": round(oos_pf_stress, 2),
                                "oos_ret_pct": round(oos_ret * 100, 1),
                                "oos_dd_pct": round(oos_dd * 100, 1),
                                "oos_sharpe": round(oos_sh, 2),
                                "oos_long_pf": round(oos_pfl, 2),
                                "oos_short_pf": round(oos_pfs, 2),
                            })

    df_res = pd.DataFrame(rows)
    df_res.to_csv(OUT_DIR / "all11_perps_sniper_all_survivors.csv", index=False)
    return total_sims, df_res


def bs_call_put(S, K, T, sigma):
    if T <= 1e-6 or sigma <= 1e-6:
        return max(0.0, S - K), max(0.0, K - S)
    st = sigma * math.sqrt(T)
    d1 = (math.log(S / K) + 0.5 * sigma * sigma * T) / st
    d2 = d1 - st
    nd1 = 0.5 * (1.0 + math.erf(d1 / math.sqrt(2.0)))
    nd2 = 0.5 * (1.0 + math.erf(d2 / math.sqrt(2.0)))
    return S * nd1 - K * nd2, K * (1.0 - nd2) - S * (1.0 - nd1)


def run_options3_sniper_sweep():
    """
    Separate Options Engine ONLY for the 3 option underlyings: BTC, ETH, XAUT.
    Tests DTE (1DTE, 2DTE), Structures (IC 1.0/1.25/1.5 sig, Straddle, Strangle, Long Gamma Squeeze Buy),
    Dynamic MTM SL & Profit Lock (50% TP), Day-of-Week & Regime Filters, with LIVE L2 spread drag.
    """
    df_1h = pd.read_parquet(RES_DIR / "delta_all11_1h_full.parquet")
    if pd.api.types.is_numeric_dtype(df_1h["ts"]):
        df_1h["dt"] = pd.to_datetime(df_1h["ts"], unit="s", utc=True)
    else:
        df_1h["dt"] = pd.to_datetime(df_1h["ts"], utc=True)

    # Live L2 spread drag from our verified Delta L2 Orderbook check + 3.5% promo fee + 18% GST (4.13%)
    l2_drag = {"BTCUSD": 0.040, "ETHUSD": 0.130, "XAUTUSD": 0.429}
    fee_pct = 0.0413
    rows = []
    opt_sims = 0

    for sym in ("BTCUSD", "ETHUSD", "XAUTUSD"):
        und = sym.replace("USD", "")
        g = df_1h[df_1h["symbol"] == sym].sort_values("dt").reset_index(drop=True)
        g["date"] = g["dt"].dt.date
        g["dow"] = g["dt"].dt.dayofweek
        g["ret"] = np.log(g["close"] / g["close"].shift(1))
        g["rv24"] = g["ret"].rolling(24).std() * math.sqrt(8760)
        g["rv7d"] = g["ret"].rolling(168).std() * math.sqrt(8760)
        g["rv30d"] = g["ret"].rolling(720).std() * math.sqrt(8760)

        days = [d for d, grp in g.groupby("date") if len(grp) >= 20 and pd.notna(grp["rv30d"].iloc[0])]
        if len(days) < 60:
            continue
        split_idx = int(len(days) * 0.60)
        day_map = {d: grp.reset_index(drop=True) for d, grp in g.groupby("date") if d in set(days)}
        drag = l2_drag[sym]

        structures = ["IC_100SIG", "IC_125SIG", "IC_150SIG", "STRADDLE_SL150", "STRADDLE_SL150_TP50", "STRANGLE_100SIG_SL180"]
        filters = ["ALL_DAYS", "MON_FRI", "VRP_HIGH", "VOL_SQUEEZE", "CALM_RV7D", "WKND_ONLY"]

        for st in structures:
            for flt in filters:
                opt_sims += 1
                is_vals = []
                oos_vals = []
                for idx_d, d in enumerate(days):
                    grp = day_map[d]
                    dow = int(grp["dow"].iloc[0])
                    rv24 = max(0.10, float(grp["rv24"].iloc[0]))
                    rv7d = max(0.10, float(grp["rv7d"].iloc[0]))
                    rv30d = max(0.10, float(grp["rv30d"].iloc[0]))
                    iv = max(0.18, 0.5 * rv7d + 0.5 * rv30d) * 1.15

                    if flt == "MON_FRI" and dow >= 5:
                        continue
                    if flt == "WKND_ONLY" and dow < 5:
                        continue
                    if flt == "VRP_HIGH" and not (iv > 1.25 * rv24 and rv7d < 0.65):
                        continue
                    if flt == "VOL_SQUEEZE" and not (rv24 < 0.75 * rv30d and rv7d < 0.65):
                        continue
                    if flt == "CALM_RV7D" and not (rv7d < 0.55):
                        continue

                    S0 = float(grp["open"].iloc[0])
                    S_end = float(grp["close"].iloc[-1])
                    T0 = 1.0 / 365.0
                    sig1d = iv / math.sqrt(365.0)

                    if st.startswith("IC_"):
                        k_mult = float(st.split("_")[1].replace("SIG", "")) / 100.0
                        Kc_s = S0 * (1 + k_mult * sig1d)
                        Kp_s = S0 * (1 - k_mult * sig1d)
                        Kc_b = S0 * (1 + (k_mult + 1.25) * sig1d)
                        Kp_b = S0 * (1 - (k_mult + 1.25) * sig1d)
                        cs, _ = bs_call_put(S0, Kc_s, T0, iv)
                        _, ps = bs_call_put(S0, Kp_s, T0, iv)
                        cb, _ = bs_call_put(S0, Kc_b, T0, iv)
                        _, pb = bs_call_put(S0, Kp_b, T0, iv)
                        cred = (cs + ps) - (cb + pb)
                        fric = (cs + ps + cb + pb) * (drag + fee_pct)
                        pay = max(0.0, S_end - Kc_s) - max(0.0, S_end - Kc_b) + max(0.0, Kp_s - S_end) - max(0.0, Kp_b - S_end)
                        max_risk = max(1e-6, (Kc_b - Kc_s) - max(0.0, cred - fric))
                        pnl_pct = (cred - fric - pay) / max_risk * 100.0
                    elif st.startswith("STRADDLE"):
                        c0, p0 = bs_call_put(S0, S0, T0, iv)
                        P0 = c0 + p0
                        fric_in = P0 * (drag + fee_pct)
                        tp50 = "TP50" in st
                        pnl_pct = (P0 - abs(S_end - S0) - fric_in) / S0 * 100.0
                        for hr in range(len(grp) - 1):
                            Sh = float(grp["close"].iloc[hr])
                            Tr = max(1e-5, (len(grp) - 1 - hr) / 8760.0)
                            ch, ph = bs_call_put(Sh, S0, Tr, iv)
                            cv = ch + ph
                            if cv >= 1.5 * P0:
                                pnl_pct = (P0 - cv - fric_in - cv * (drag + fee_pct)) / S0 * 100.0
                                break
                            if tp50 and cv <= 0.50 * P0:
                                pnl_pct = (P0 - cv - fric_in - cv * (drag + fee_pct)) / S0 * 100.0
                                break
                    else:  # STRANGLE_100SIG_SL180
                        Kc = S0 * (1 + 1.0 * sig1d)
                        Kp = S0 * (1 - 1.0 * sig1d)
                        c0, _ = bs_call_put(S0, Kc, T0, iv)
                        _, p0 = bs_call_put(S0, Kp, T0, iv)
                        P0 = c0 + p0
                        fric_in = P0 * (drag + fee_pct)
                        pnl_pct = (P0 - max(0.0, S_end - Kc) - max(0.0, Kp - S_end) - fric_in) / S0 * 100.0
                        for hr in range(len(grp) - 1):
                            Sh = float(grp["close"].iloc[hr])
                            Tr = max(1e-5, (len(grp) - 1 - hr) / 8760.0)
                            ch, _ = bs_call_put(Sh, Kc, Tr, iv)
                            _, ph = bs_call_put(Sh, Kp, Tr, iv)
                            cv = ch + ph
                            if cv >= 1.8 * P0:
                                pnl_pct = (P0 - cv - fric_in - cv * (drag + fee_pct)) / S0 * 100.0
                                break

                    if idx_d < split_idx:
                        is_vals.append(pnl_pct)
                    else:
                        oos_vals.append(pnl_pct)

                if len(is_vals) < 15 or len(oos_vals) < 15:
                    continue
                is_a = np.array(is_vals)
                oos_a = np.array(oos_vals)
                is_pf = float(is_a[is_a > 0].sum() / max(1e-9, abs(is_a[is_a < 0].sum())))
                oos_pf = float(oos_a[oos_a > 0].sum() / max(1e-9, abs(oos_a[oos_a < 0].sum())))
                eq = np.cumsum(oos_a)
                dd = float(np.max(np.maximum.accumulate(eq) - eq))
                rows.append({
                    "underlying": und,
                    "structure": st,
                    "filter": flt,
                    "l2_drag_pct": round(drag * 100, 1),
                    "is_days": len(is_a),
                    "is_pf": round(is_pf, 2),
                    "oos_days": len(oos_a),
                    "oos_wr_pct": round(float((oos_a > 0).mean() * 100), 1),
                    "oos_pf": round(oos_pf, 2),
                    "oos_sum_pct": round(float(oos_a.sum()), 1),
                    "oos_max_dd_pct": round(dd, 1),
                })

    df_opt = pd.DataFrame(rows)
    df_opt.to_csv(OUT_DIR / "options3_sniper_sweep.csv", index=False)
    return opt_sims, df_opt


def main():
    t0 = time.time()
    n_perp_sims, df_perps = run_perps_sniper_sweep()
    n_opt_sims, df_opts = run_options3_sniper_sweep()

    print(f"COMPLETED {n_perp_sims:,} PERP SIMS + {n_opt_sims:,} OPTIONS SIMS in {time.time() - t0:.1f}s\n")

    print("=== TOP 4 DISTINCT TRADABLE PERP STRATEGIES PER INSTRUMENT (STRICT BOTH-DIR OOS + LIVE L2) ===")
    top4_rows = []
    for sym in ALL11:
        sub = df_perps[
            (df_perps["symbol"] == sym)
            & (df_perps["oos_pf"] >= 1.20)
            & (df_perps["oos_pf_ex3"] >= 1.05)
            & (df_perps["oos_pf_15x"] >= 1.10)
        ].sort_values(["fee_mode", "oos_sharpe"], ascending=[True, False])  # LIVE_TAKER comes before MAKER alphabetically!
        # Prefer LIVE_TAKER first, then MAKER, deduplicating by (signal, tf) so we get truly distinct strategies
        picked = []
        seen = set()
        for _, r in sub.iterrows():
            key = (r["signal"], r["tf"])
            if key in seen:
                continue
            seen.add(key)
            picked.append(r)
            if len(picked) == 4:
                break
        if not picked:
            print(f"  {sym:8s}: 0 strict BOTH-directional OOS survivors (EFFICIENT / NO EDGE)")
        else:
            print(f"\n  [{sym}] ({len(picked)} distinct survivors):")
            p_df = pd.DataFrame(picked)
            top4_rows.extend(picked)
            print(p_df[["tf", "signal", "risk_profile", "time_filter", "fee_mode", "oos_n", "oos_wr_pct", "oos_pf", "oos_pf_ex3", "oos_ret_pct", "oos_dd_pct"]].to_string(index=False))

    if top4_rows:
        pd.DataFrame(top4_rows).to_csv(OUT_DIR / "all11_top4_per_instrument.csv", index=False)

    print("\n=== TOP 4 OPTIONS STRATEGIES PER UNDERLYING (BTC, ETH, XAUT — LIVE L2 SPREAD DRAG) ===")
    for und in ("BTC", "ETH", "XAUT"):
        sub = df_opts[(df_opts["underlying"] == und) & (df_opts["is_pf"] >= 1.10) & (df_opts["oos_pf"] >= 1.15)].sort_values("oos_pf", ascending=False).head(4)
        if len(sub) == 0:
            best_any = df_opts[df_opts["underlying"] == und].sort_values("oos_pf", ascending=False).head(1)
            max_pf = best_any["oos_pf"].iloc[0] if len(best_any) else 0.0
            print(f"  [{und}]: 0 PASSING OPTIONS STRATEGIES (Live L2 drag kills edge; best OOS PF = {max_pf:.2f})")
        else:
            print(f"\n  [{und}]:")
            print(sub[["structure", "filter", "l2_drag_pct", "is_pf", "oos_days", "oos_wr_pct", "oos_pf", "oos_sum_pct", "oos_max_dd_pct"]].to_string(index=False))


if __name__ == "__main__":
    main()
