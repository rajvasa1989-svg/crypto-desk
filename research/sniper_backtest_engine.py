#!/usr/bin/env python3
"""
SNIPER-MODE INSTITUTIONAL BACKTEST ENGINE (Numba-Accelerated)
Features:
- Strict next-bar open entry (signal[i] -> open[i+1], zero lookahead)
- Dynamic room on BOTH initial SL and Trailing SL (strictly monotonic, activates only after trail_trig_atr)
- Gap-through-SL realistic fill (if open gaps past SL, fill at open, not fantasized SL)
- Conservative intrabar ordering (SL checked BEFORE TP; trailing stop updated AFTER bar SL check)
- Per-instrument live L2 spread + fee friction + 8h funding accrual
- Per-instrument UTC Hour-of-Day & Day-of-Week entry gates
"""
import math
import numpy as np
from numba import njit


@njit(cache=True)
def run_perp_backtest_numba(
    open_p, high_p, low_p, close_p, atr_p, funding_p,
    hour_arr, dow_arr,
    sig_long, sig_short,
    sl_atr, tp_atr, trail_trig_atr, trail_dist_atr, max_hold,
    fee_rt,           # round-trip fee + live L2 spread (decimal, e.g., 0.00101)
    direction_mode,   # 0=BOTH, 1=LONG, -1=SHORT
    hour_mask,        # 24-bit bitmask of allowed UTC entry hours (0xFFFFFF = all)
    dow_mask,         # 7-bit bitmask of allowed days of week (0=Mon..6=Sun, 0x7F = all)
    bars_per_8h,      # 1h->8, 4h->2, 15m->32, 1d->1 (scaled)
    start_idx, end_idx
):
    """
    Returns:
      n_trades, wr, pf, total_ret, max_dd, sharpe, pf_ex3, n_long, pf_long, n_short, pf_short
    """
    n = end_idx - start_idx
    if n < 20:
        return 0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0, 0.0, 0, 0.0

    pnls = np.empty(n, dtype=np.float64)
    dirs = np.empty(n, dtype=np.int8)
    n_trades = 0

    pos = 0
    entry = 0.0
    sl = 0.0
    tp = 0.0
    entry_atr = 0.0
    best_fav = 0.0
    trail_active = False
    hold = 0
    fund_acc = 0.0

    i = start_idx
    while i < end_idx - 1:
        if pos == 0:
            # Check time-of-day & day-of-week gate on signal bar
            h_ok = ((hour_mask >> hour_arr[i]) & 1) == 1
            d_ok = ((dow_mask >> dow_arr[i]) & 1) == 1
            if h_ok and d_ok:
                enter_dir = 0
                if direction_mode >= 0 and sig_long[i] == 1:
                    enter_dir = 1
                elif direction_mode <= 0 and sig_short[i] == 1:
                    enter_dir = -1

                a = atr_p[i]
                nxt_o = open_p[i + 1]
                if enter_dir != 0 and not math.isnan(a) and a > 0.0 and not math.isnan(nxt_o) and nxt_o > 0.0:
                    pos = enter_dir
                    entry = nxt_o
                    entry_atr = a
                    best_fav = entry
                    trail_active = False
                    hold = 0
                    fund_acc = 0.0
                    if pos == 1:
                        sl = entry - sl_atr * entry_atr
                        tp = entry + tp_atr * entry_atr
                    else:
                        sl = entry + sl_atr * entry_atr
                        tp = entry - tp_atr * entry_atr
                    i += 1
                    continue
            i += 1
        else:
            hold += 1
            # Accrue funding once per 8h equivalent (positive funding: longs pay, shorts receive)
            if bars_per_8h > 0 and (hold % bars_per_8h == 0):
                f = funding_p[i]
                if not math.isnan(f):
                    fund_acc += (-pos * f)

            exited = False
            exit_p = close_p[i]

            if pos == 1:
                # 1. Gap-through-SL check on open first (worst-case fill)
                if open_p[i] <= sl:
                    exit_p = open_p[i]
                    exited = True
                # 2. Intrabar SL check BEFORE TP
                elif low_p[i] <= sl:
                    exit_p = sl
                    exited = True
                # 3. Intrabar TP check
                elif high_p[i] >= tp:
                    exit_p = tp
                    exited = True
                # 4. Time stop
                elif hold >= max_hold:
                    exit_p = close_p[i]
                    exited = True

                # 5. Update trailing stop ONLY AFTER surviving bar i (prevents intrabar lookahead!)
                if not exited and trail_trig_atr > 0.0 and trail_dist_atr > 0.0:
                    if high_p[i] > best_fav:
                        best_fav = high_p[i]
                    if not trail_active and (best_fav - entry) >= trail_trig_atr * entry_atr:
                        trail_active = True
                    if trail_active:
                        cand_sl = best_fav - trail_dist_atr * entry_atr
                        if cand_sl > sl:  # Strictly monotonic: never move SL backward
                            sl = cand_sl
            else:
                if open_p[i] >= sl:
                    exit_p = open_p[i]
                    exited = True
                elif high_p[i] >= sl:
                    exit_p = sl
                    exited = True
                elif low_p[i] <= tp:
                    exit_p = tp
                    exited = True
                elif hold >= max_hold:
                    exit_p = close_p[i]
                    exited = True

                if not exited and trail_trig_atr > 0.0 and trail_dist_atr > 0.0:
                    if low_p[i] < best_fav:
                        best_fav = low_p[i]
                    if not trail_active and (entry - best_fav) >= trail_trig_atr * entry_atr:
                        trail_active = True
                    if trail_active:
                        cand_sl = best_fav + trail_dist_atr * entry_atr
                        if cand_sl < sl:  # Strictly monotonic: never move SL backward
                            sl = cand_sl

            if exited:
                raw_ret = (exit_p - entry) / entry if pos == 1 else (entry - exit_p) / entry
                net_ret = raw_ret + fund_acc - fee_rt
                pnls[n_trades] = net_ret
                dirs[n_trades] = pos
                n_trades += 1
                pos = 0
            i += 1

    if n_trades < 5:
        return n_trades, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0, 0.0, 0, 0.0

    arr = pnls[:n_trades]
    wins = 0
    gw = 0.0
    gl = 0.0
    eq = 0.0
    peak = 0.0
    max_dd = 0.0

    n_l = 0
    gw_l = 0.0
    gl_l = 0.0
    n_s = 0
    gw_s = 0.0
    gl_s = 0.0

    for k in range(n_trades):
        r = arr[k]
        if r > 0.0:
            wins += 1
            gw += r
        else:
            gl += -r
        if dirs[k] == 1:
            n_l += 1
            if r > 0.0:
                gw_l += r
            else:
                gl_l += -r
        else:
            n_s += 1
            if r > 0.0:
                gw_s += r
            else:
                gl_s += -r
        eq += r
        if eq > peak:
            peak = eq
        dd = peak - eq
        if dd > max_dd:
            max_dd = dd

    wr = wins / n_trades
    pf = gw / gl if gl > 1e-12 else (99.0 if gw > 0 else 0.0)
    pf_l = gw_l / gl_l if gl_l > 1e-12 else (99.0 if gw_l > 0 else 0.0)
    pf_s = gw_s / gl_s if gl_s > 1e-12 else (99.0 if gw_s > 0 else 0.0)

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

    return n_trades, wr, pf, eq, max_dd, sharpe, pf_ex3, n_l, pf_l, n_s, pf_s


@njit(cache=True)
def run_perp_backtest_with_hidden_bug(
    open_p, high_p, low_p, close_p, atr_p, funding_p,
    hour_arr, dow_arr, sig_long, sig_short,
    sl_atr, tp_atr, trail_trig_atr, trail_dist_atr, max_hold,
    fee_rt, direction_mode, hour_mask, dow_mask, bars_per_8h, start_idx, end_idx
):
    """
    DELIBERATE FAULT-INJECTION CLONE (for Sniper Audit verification):
    Contains a hidden off-by-1 lookahead bug (enters at close[i] instead of open[i+1])
    AND ignores gap-through-SL (fills at exact SL instead of worse open).
    """
    n = end_idx - start_idx
    if n < 20:
        return 0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0, 0.0, 0, 0.0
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
            if direction_mode >= 0 and sig_long[i] == 1 and atr_p[i] > 0.0:
                pos = 1
                entry = close_p[i]  # HIDDEN BUG 1: Lookahead / same-bar close fill!
                sl = entry - sl_atr * atr_p[i]
                tp = entry + tp_atr * atr_p[i]
                hold = 0
            i += 1
        else:
            hold += 1
            exited = False
            exit_p = close_p[i]
            if low_p[i] <= sl:
                exit_p = sl  # HIDDEN BUG 2: Ignores gap-through-SL (open[i] < sl)!
                exited = True
            elif high_p[i] >= tp:
                exit_p = tp
                exited = True
            elif hold >= max_hold:
                exit_p = close_p[i]
                exited = True
            if exited:
                pnls[n_trades] = (exit_p - entry) / entry - fee_rt
                n_trades += 1
                pos = 0
            i += 1
    if n_trades < 5:
        return n_trades, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0, 0.0, 0, 0.0
    arr = pnls[:n_trades]
    eq = float(np.sum(arr))
    return n_trades, float(np.mean(arr > 0)), 1.0, eq, 0.0, 0.0, 1.0, n_trades, 1.0, 0, 0.0
