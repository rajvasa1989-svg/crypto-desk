#!/usr/bin/env python3
"""
Deep Layer-by-Layer Microstructure Dissection for ALL 11 Instruments INDIVIDUALLY:
- ADR %, 1h & 5m Spikes (P90/P99 in % and points)
- Rally length & Peak-to-Reversal Pullback (exact SL & Trailing room needed)
- Spot vs Futures Basis & Mean-Reversion
- Best & Worst UTC Hours + Last 1h before 00:00 UTC Rollover & 12:00 UTC Expiry
- Best & Worst Days of Week (Weekday vs Weekend vol)
- Major News / Top-5% Shock Day Behavior (Continuation vs Reversal)
- Heavyweight BTC Contagion / Beta
- Live Option Gamma/Theta Speed (BTC, ETH, XAUT)
"""
import math
from pathlib import Path
import numpy as np
import pandas as pd

RES_DIR = Path("/Users/raj/Desktop/Crypto/research")
OUT_DIR = RES_DIR / "exports_all11_sniper"
OUT_DIR.mkdir(parents=True, exist_ok=True)

ALL11 = [
    "BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD", "DOGEUSD", "LTCUSD", "ZECUSD", "AAVEUSD",
    "XAUTUSD", "SLVONUSD", "OILUSD",
]


def dissect_rallies_and_reversals(close: np.ndarray, threshold_pct: float = 0.02):
    """ZigZag swing detector: measures average rally (%) and average peak-to-reversal pullback (%)."""
    if len(close) < 50:
        return 0.0, 0.0
    direction = 0
    extreme = close[0]
    start = close[0]
    rallies = []
    pullbacks = []

    for p in close[1:]:
        if direction == 0:
            if p >= start * (1 + threshold_pct):
                direction = 1
                extreme = p
            elif p <= start * (1 - threshold_pct):
                direction = -1
                extreme = p
        elif direction == 1:
            if p > extreme:
                extreme = p
            elif p <= extreme * (1 - threshold_pct):
                rallies.append((extreme - start) / start * 100.0)
                pullbacks.append((extreme - p) / extreme * 100.0)
                start = extreme
                extreme = p
                direction = -1
        else:
            if p < extreme:
                extreme = p
            elif p >= extreme * (1 + threshold_pct):
                rallies.append((start - extreme) / start * 100.0)
                pullbacks.append((p - extreme) / extreme * 100.0)
                start = extreme
                extreme = p
                direction = 1

    avg_rally = float(np.median(rallies)) if rallies else 0.0
    avg_rev = float(np.median(pullbacks)) if pullbacks else 0.0
    return avg_rally, avg_rev


def main():
    df_1h = pd.read_parquet(RES_DIR / "delta_all11_1h_full.parquet")
    df_5m = pd.read_parquet(RES_DIR / "delta_all11_5m.parquet")
    df_liq = pd.read_csv(OUT_DIR / "all11_live_liquidity_and_l2.csv").set_index("symbol")

    # Normalize timestamps to UTC datetime
    if pd.api.types.is_numeric_dtype(df_1h["ts"]):
        df_1h["dt"] = pd.to_datetime(df_1h["ts"], unit="s", utc=True)
    else:
        df_1h["dt"] = pd.to_datetime(df_1h["ts"], utc=True)
    df_5m["dt"] = pd.to_datetime(df_5m["ts"], unit="s", utc=True)

    # BTC 4h returns for heavyweight contagion
    btc = df_1h[df_1h["symbol"] == "BTCUSD"].sort_values("dt").set_index("dt")["close"]
    btc_4h_ret = btc.pct_change(4)

    rows = []
    hourly_rows = []
    dow_rows = []

    for sym in ALL11:
        g = df_1h[df_1h["symbol"] == sym].sort_values("dt").copy()
        g5 = df_5m[df_5m["symbol"] == sym].sort_values("dt").copy()
        last_price = float(g["close"].iloc[-1])

        # Daily stats
        g["date"] = g["dt"].dt.date
        g["hour"] = g["dt"].dt.hour
        g["dow"] = g["dt"].dt.day_name().str[:3]
        g["bar_range_pct"] = (g["high"] - g["low"]) / g["close"] * 100.0
        g["ret_1h"] = g["close"].pct_change() * 100.0
        g5["bar_range_pct"] = (g5["high"] - g5["low"]) / g5["close"] * 100.0

        daily = g.groupby("date").agg(
            open=("open", "first"),
            high=("high", "max"),
            low=("low", "min"),
            close=("close", "last"),
            dow=("dow", "first"),
            n_bars=("close", "count"),
        )
        daily = daily[daily["n_bars"] >= 18].copy()
        daily["adr_pct"] = (daily["high"] - daily["low"]) / daily["open"] * 100.0
        daily["day_ret_pct"] = (daily["close"] - daily["open"]) / daily["open"] * 100.0
        daily["next_day_ret"] = daily["day_ret_pct"].shift(-1)

        adr_med = float(daily["adr_pct"].median())
        adr_pts = adr_med / 100.0 * last_price

        # Spikes (P95 / P99 1h & 5m)
        sp1h_p95 = float(g["bar_range_pct"].quantile(0.95))
        sp1h_p99 = float(g["bar_range_pct"].quantile(0.99))
        sp5m_p95 = float(g5["bar_range_pct"].quantile(0.95)) if len(g5) > 50 else 0.0

        # Rally & Reversal pullback (ZigZag scaled to 0.5 * ADR)
        zz_thr = max(0.008, (adr_med / 100.0) * 0.50)
        med_rally_pct, med_rev_pct = dissect_rallies_and_reversals(g["close"].values, zz_thr)

        # Spot vs Futures Basis
        if "mark_close" in g.columns and "spot_close" in g.columns:
            basis_bps = (g["mark_close"] - g["spot_close"]) / g["spot_close"].replace(0, np.nan) * 10000.0
            basis_p95 = float(basis_bps.abs().quantile(0.95))
            basis_ac1 = float(basis_bps.autocorr(lag=1))
        else:
            basis_p95, basis_ac1 = 0.0, 0.0

        # Best / Worst UTC Hours (by mean abs move & directional edge)
        h_stats = g.groupby("hour").agg(
            med_vol=("bar_range_pct", "median"),
            mean_ret=("ret_1h", "mean"),
        )
        peak_vol_hr = int(h_stats["med_vol"].idxmax())
        dead_vol_hr = int(h_stats["med_vol"].idxmin())
        hr_23_vol = float(h_stats.loc[23, "med_vol"]) if 23 in h_stats.index else 0.0
        hr_11_vol = float(h_stats.loc[11, "med_vol"]) if 11 in h_stats.index else 0.0
        for hr, r in h_stats.iterrows():
            hourly_rows.append({"symbol": sym, "utc_hour": hr, "med_range_pct": round(r["med_vol"], 4), "mean_ret_pct": round(r["mean_ret"], 4)})

        # Best / Worst Day of Week (by ADR)
        d_stats = daily.groupby("dow")["adr_pct"].median()
        best_dow = str(d_stats.idxmax())
        worst_dow = str(d_stats.idxmin())
        wknd_ratio = float(
            daily[daily["dow"].isin(["Sat", "Sun"])]["adr_pct"].median()
            / max(1e-6, daily[~daily["dow"].isin(["Sat", "Sun"])]["adr_pct"].median())
        ) if len(daily[daily["dow"].isin(["Sat", "Sun"])]) > 5 else 0.0
        for dow, val in d_stats.items():
            dow_rows.append({"symbol": sym, "dow": dow, "med_adr_pct": round(float(val), 3)})

        # News / Major Shock Days (Top 5% ADR days) -> Next-day continuation vs fade
        shock_thr = daily["adr_pct"].quantile(0.95)
        shocks = daily[daily["adr_pct"] >= shock_thr].dropna(subset=["next_day_ret"])
        if len(shocks) >= 5:
            shock_cont_pct = float((np.sign(shocks["day_ret_pct"]) == np.sign(shocks["next_day_ret"])).mean() * 100.0)
        else:
            shock_cont_pct = 50.0

        # Heavyweight BTC Beta (4h)
        s_ser = g.set_index("dt")["close"].pct_change(4)
        aligned = pd.concat([btc_4h_ret.rename("btc"), s_ser.rename("sym")], axis=1).dropna()
        if len(aligned) > 100 and aligned["btc"].var() > 0:
            btc_beta = float(aligned["btc"].cov(aligned["sym"]) / aligned["btc"].var())
            btc_corr = float(aligned["btc"].corr(aligned["sym"]))
        else:
            btc_beta, btc_corr = 1.0, 1.0

        liq = df_liq.loc[sym]
        rows.append({
            "symbol": sym,
            "days": len(daily),
            "price": round(last_price, 4),
            "l2_rt_bps": liq["rt_taker_plus_spread_bps"],
            "adr_pct": round(adr_med, 2),
            "adr_pts": round(adr_pts, 3),
            "spike_1h_p95_pct": round(sp1h_p95, 2),
            "spike_1h_p99_pct": round(sp1h_p99, 2),
            "spike_5m_p95_pct": round(sp5m_p95, 2),
            "med_rally_pct": round(med_rally_pct, 2),
            "med_reversal_pct": round(med_rev_pct, 2),
            "basis_p95_bps": round(basis_p95, 1),
            "peak_hr_utc": peak_vol_hr,
            "dead_hr_utc": dead_vol_hr,
            "hr23_roll_pct": round(hr_23_vol, 2),
            "hr11_exp_pct": round(hr_11_vol, 2),
            "best_dow": best_dow,
            "worst_dow": worst_dow,
            "wknd_vol_ratio": round(wknd_ratio, 2),
            "shock_nextday_cont_pct": round(shock_cont_pct, 1),
            "btc_beta_4h": round(btc_beta, 2),
            "btc_corr_4h": round(btc_corr, 2),
        })

    df_out = pd.DataFrame(rows)
    df_out.to_csv(OUT_DIR / "all11_microstructure_dna.csv", index=False)
    pd.DataFrame(hourly_rows).to_csv(OUT_DIR / "all11_hourly_profile.csv", index=False)
    pd.DataFrame(dow_rows).to_csv(OUT_DIR / "all11_dow_profile.csv", index=False)

    print("=== ALL 11 INDIVIDUAL MICROSTRUCTURE DNA ===")
    cols1 = ["symbol", "l2_rt_bps", "adr_pct", "spike_1h_p95_pct", "spike_5m_p95_pct", "med_rally_pct", "med_reversal_pct", "basis_p95_bps"]
    print(df_out[cols1].to_string(index=False))
    print("\n=== ALL 11 TIMING, EXPIRY, NEWS SHOCK & BTC CONTAGION ===")
    cols2 = ["symbol", "peak_hr_utc", "dead_hr_utc", "hr11_exp_pct", "hr23_roll_pct", "best_dow", "worst_dow", "wknd_vol_ratio", "shock_nextday_cont_pct", "btc_beta_4h", "btc_corr_4h"]
    print(df_out[cols2].to_string(index=False))

    # Live Options Gamma/Theta Speed Dissection (BTC, ETH, XAUT)
    opt_df = pd.read_parquet(RES_DIR / "delta_option_oi_timeseries.parquet")
    print("\n=== LIVE OPTIONS SPEED & SPREAD DISSECTION (BTC, ETH, XAUT NEAR-ATM) ===")
    opt_rows = []
    for und in ("BTC", "ETH", "XAUT"):
        sub = opt_df[(opt_df["underlying"] == und) & (opt_df["best_bid"] > 0) & (opt_df["best_ask"] > 0)].copy()
        if len(sub) == 0:
            continue
        sub["abs_delta_diff"] = (sub["delta"].abs() - 0.50).abs()
        atm = sub.nsmallest(6, "abs_delta_diff")
        spot = float(atm["spot_price"].median())
        mark = float(atm["mark_price"].median())
        delta = float(atm["delta"].abs().median())
        gamma = float(atm["gamma"].abs().median())
        theta = float(atm["theta"].abs().median())
        # How fast option price moves on a 1% spot spike (Delta*dS + 0.5*Gamma*dS^2)
        dS_1pct = spot * 0.01
        dOpt_1pct = delta * dS_1pct + 0.5 * gamma * (dS_1pct ** 2)
        opt_jump_pct = (dOpt_1pct / mark * 100.0) if mark > 0 else 0.0
        theta_pct_per_day = (theta / mark * 100.0) if mark > 0 else 0.0
        opt_rows.append({
            "underlying": und,
            "spot": round(spot, 2),
            "atm_prem": round(mark, 2),
            "med_spread_pct": round(float(atm["spread_pct"].median()), 2),
            "med_iv_pct": round(float(atm["mark_iv"].median()) * 100.0, 1),
            "opt_jump_on_1pct_spike": f"+{opt_jump_pct:.1f}%",
            "daily_theta_decay_pct": f"-{theta_pct_per_day:.1f}%/day",
            "total_oi_usd": round(float(sub["oi_value_usd"].sum()), 0),
        })
    df_opt_dna = pd.DataFrame(opt_rows)
    df_opt_dna.to_csv(OUT_DIR / "options3_live_speed_dna.csv", index=False)
    print(df_opt_dna.to_string(index=False))


if __name__ == "__main__":
    main()
