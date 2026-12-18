"""Read-only forward scoring of Checkmate forecasts and pre-gate desk signals.

Evaluates both:
1. Legacy raw 36h open-to-close directional accuracy (`raw_36h_direction_accuracy`) for continuity.
2. Real tradable edge on Delta Exchange India:
   - Path-aware Triple-Barrier scoring over intrabar 1m highs/lows (+Target before -Stop).
   - Independent Episode deduplication & uniqueness weighting (1 / concurrent_overlaps).
   - Delta India fees + 18% GST + liquidity-tier slippage + cumulative 8-hour funding hurdles.
   - Multi-horizon alignment (1h, 4h, 12h, 36h, plus paired actual trade exit).
   - Simulated model-trade performance ("what if Checkmate traded its own calls?").
"""

from __future__ import annotations

import bisect
import json
import logging
import math
from collections import defaultdict
from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from typing import Any

from core.clock import FUNDING_HOURS_UTC
from strategy.checkmate_ml_shadow import BAR_MS, CHECKMATE_ALTS

logger = logging.getLogger(__name__)

MINUTE = 60_000
HOUR = 3_600_000
EIGHT_HOURS = 8 * HOUR
HORIZON = 3 * BAR_MS  # 36h legacy window

HORIZONS_MS: dict[str, int] = {
    "1h": 1 * HOUR,
    "4h": 4 * HOUR,
    "12h": 12 * HOUR,
    "36h": HORIZON,
}

# Delta Exchange India crypto perpetual fee & cost parameters (mirrors execution/paper_broker.py)
DELTA_MAKER_FEE_RATE: float = 0.0002
DELTA_TAKER_FEE_RATE: float = 0.0005
DELTA_GST_RATE: float = 0.18
DEFAULT_FUNDING_RATE_8H: float = 0.0001  # 1 bp per 8h slot baseline
MAJOR_CRYPTO: frozenset[str] = frozenset({"BTC", "ETH"})
DEFAULT_SL_PCT: float = 0.02
DEFAULT_TP_PCT: float = 0.03
DEFAULT_MODEL_SIM_NOTIONAL_INR: float = 5_000.0


@lru_cache(maxsize=16)
def _load_day_bars(
    path: Path, modified: int
) -> dict[str, tuple[list[int], list[tuple[int, float, float, float, float]]]]:
    """Load 1-minute OHLC bars from a daily parquet file, indexed by instrument_key."""
    import pyarrow.parquet as pq

    pf = pq.ParquetFile(path)
    schema_names = set(pf.schema_arrow.names)
    want_cols = [c for c in ("instrument_key", "ts_ms", "open", "high", "low", "close") if c in schema_names]
    table = pq.read_table(path, columns=want_cols, filters=[("timeframe_sec", "=", 60)])
    grouped: dict[str, list[tuple[int, float, float, float, float]]] = defaultdict(list)
    for r in table.to_pylist():
        o = r.get("open")
        c = r.get("close")
        if o is None or c is None or not (math.isfinite(o) and math.isfinite(c)) or o <= 0 or c <= 0:
            continue
        h = r.get("high")
        lo = r.get("low")
        hi = float(h) if (h is not None and math.isfinite(h) and h > 0) else max(float(o), float(c))
        low = float(lo) if (lo is not None and math.isfinite(lo) and lo > 0) else min(float(o), float(c))
        grouped[str(r["instrument_key"])].append((int(r["ts_ms"]), float(o), hi, low, float(c)))

    indexed: dict[str, tuple[list[int], list[tuple[int, float, float, float, float]]]] = {}
    for key, bars in grouped.items():
        bars.sort(key=lambda b: b[0])
        indexed[key] = ([b[0] for b in bars], bars)
    return indexed


def _load_bars_for_range(
    history: Path,
    min_ts: int,
    max_ts: int,
) -> dict[str, tuple[list[int], list[tuple[int, float, float, float, float]]]]:
    """Merge 1m OHLC bars across all UTC day parquet files spanning [min_ts, max_ts]."""
    if min_ts > max_ts:
        return {}
    start_day = datetime.fromtimestamp(min_ts / 1000.0, UTC).date()
    end_day = datetime.fromtimestamp(max_ts / 1000.0, UTC).date()
    merged: dict[str, list[tuple[int, float, float, float, float]]] = defaultdict(list)
    cur = start_day
    while cur <= end_day:
        path = history / f"{cur}_candles.parquet"
        try:
            day_data = _load_day_bars(path, path.stat().st_mtime_ns)
            for key, (_, bars) in day_data.items():
                merged[key].extend(bars)
        except FileNotFoundError:
            pass
        except (OSError, ValueError, ImportError):
            logger.warning("Checkmate could not read %s", path, exc_info=True)
        cur = datetime.fromordinal(cur.toordinal() + 1).date()

    result: dict[str, tuple[list[int], list[tuple[int, float, float, float, float]]]] = {}
    for key, bars in merged.items():
        bars.sort(key=lambda b: b[0])
        result[key] = ([b[0] for b in bars], bars)
    return result


def _count_funding_slots(start_ms: int, end_ms: int) -> int:
    """Count exact Delta India 8h UTC funding boundaries (00:00, 08:00, 16:00) in (start_ms, end_ms]."""
    if end_ms <= start_ms:
        return 0
    _ = FUNDING_HOURS_UTC  # 0, 8, 16 UTC align exactly with 8h multiples from Unix epoch
    first_slot = ((start_ms // EIGHT_HOURS) + 1) * EIGHT_HOURS
    if first_slot > end_ms:
        return 0
    return int((end_ms - first_slot) // EIGHT_HOURS) + 1


def _slippage_bps_for_side(underlying: str, *, is_maker: bool) -> float:
    """Mirror execution/paper_broker.py liquidity-tier slippage + maker adverse selection."""
    if is_maker:
        return 3.5
    return 4.0 if underlying.upper() in MAJOR_CRYPTO else 8.0


def _compute_trade_costs_pct(
    underlying: str,
    direction: str,
    start_ms: int,
    exit_ms: int,
    *,
    is_maker_entry: bool = False,
    is_maker_exit: bool = False,
    funding_rate_8h: float = DEFAULT_FUNDING_RATE_8H,
) -> dict[str, float | int]:
    """Compute realistic Delta India round-trip fees + 18% GST + slippage + cumulative 8h funding (%)."""
    entry_fee = (DELTA_MAKER_FEE_RATE if is_maker_entry else DELTA_TAKER_FEE_RATE) * (1.0 + DELTA_GST_RATE)
    exit_fee = (DELTA_MAKER_FEE_RATE if is_maker_exit else DELTA_TAKER_FEE_RATE) * (1.0 + DELTA_GST_RATE)
    fee_cost_pct = (entry_fee + exit_fee) * 100.0

    slip_bps = _slippage_bps_for_side(underlying, is_maker=is_maker_entry) + _slippage_bps_for_side(
        underlying, is_maker=is_maker_exit
    )
    slippage_cost_pct = slip_bps / 100.0

    slots = _count_funding_slots(start_ms, exit_ms)
    # Positive funding rate: LONGS (BULL) pay, SHORTS (BEAR) receive.
    signed_funding_pct = slots * funding_rate_8h * 100.0 * (1.0 if direction == "BULL" else -1.0)
    total_cost_pct = fee_cost_pct + slippage_cost_pct + signed_funding_pct
    return {
        "fee_cost_pct": round(fee_cost_pct, 4),
        "slippage_cost_pct": round(slippage_cost_pct, 4),
        "funding_slots": slots,
        "funding_cost_pct": round(signed_funding_pct, 4),
        "total_cost_pct": round(total_cost_pct, 4),
    }


def _resolve_barriers(
    key: str,
    start_ms: int,
    bar_index: dict[str, tuple[list[int], list[tuple[int, float, float, float, float]]]],
    strategy_plan: dict[str, Any] | None,
) -> tuple[float, float, str]:
    """Resolve (tp_pct, sl_pct, source) from strategy exit_plan or causal pre-entry 1h ATR."""
    if strategy_plan and str(strategy_plan.get("instrument_type") or "FUTURES").upper() != "OPTIONS":
        sl = float(strategy_plan.get("sl_pct") or 0.0)
        tp = float(strategy_plan.get("target_pct") or 0.0)
        if 0.002 <= sl <= 0.25 and 0.002 <= tp <= 0.50:
            return tp, sl, "strategy_tp_sl"

    entry_data = bar_index.get(key)
    if entry_data is not None:
        ts_list, bars = entry_data
        hi_idx = bisect.bisect_left(ts_list, start_ms)
        lo_idx = bisect.bisect_left(ts_list, start_ms - 14 * HOUR)
        if hi_idx - lo_idx >= 4:
            # Aggregate pre-entry 1m bars into 1h buckets for causal ATR%
            buckets: dict[int, list[tuple[float, float, float]]] = defaultdict(list)
            for b in bars[lo_idx:hi_idx]:
                buckets[b[0] // HOUR].append((b[2], b[3], b[4]))
            if len(buckets) >= 4:
                trs: list[float] = []
                prev_c: float | None = None
                for hk in sorted(buckets):
                    pts = buckets[hk]
                    h_val = max(p[0] for p in pts)
                    l_val = min(p[1] for p in pts)
                    c_val = pts[-1][2]
                    if prev_c and prev_c > 0:
                        tr = max(h_val - l_val, abs(h_val - prev_c), abs(l_val - prev_c)) / prev_c
                        trs.append(tr)
                    elif c_val > 0:
                        trs.append((h_val - l_val) / c_val)
                    prev_c = c_val
                if len(trs) >= 3:
                    atr_pct = sum(trs) / len(trs)
                    sl_pct = round(max(0.012, min(0.06, 2.0 * atr_pct)), 4)
                    tp_pct = round(max(0.018, min(0.10, 3.0 * atr_pct)), 4)
                    return tp_pct, sl_pct, "atr_scaled"

    return DEFAULT_TP_PCT, DEFAULT_SL_PCT, "default_2_3"


def _evaluate_horizon_path(
    *,
    key: str,
    underlying: str,
    direction: str,
    start_ms: int,
    horizon_ms: int,
    now_ms_val: int,
    bar_index: dict[str, tuple[list[int], list[tuple[int, float, float, float, float]]]],
    tp_pct: float,
    sl_pct: float,
    is_maker_entry: bool,
    funding_rate_8h: float,
) -> dict[str, Any]:
    """Evaluate a single directional call over [start_ms, start_ms + horizon_ms) with Triple-Barrier & costs."""
    due = start_ms + horizon_ms
    due_bar_ts = due - MINUTE
    entry_data = bar_index.get(key)
    if entry_data is None:
        status = "pending" if due > now_ms_val else "missing"
        return {"status": status, "path_outcome": "PENDING" if status == "pending" else "MISSING"}

    ts_list, bars = entry_data
    i_start = bisect.bisect_left(ts_list, start_ms)
    if i_start >= len(bars) or bars[i_start][0] != start_ms:
        status = "pending" if due > now_ms_val else "missing"
        return {"status": status, "path_outcome": "PENDING" if status == "pending" else "MISSING"}

    entry_px = bars[i_start][1]  # open of start_ms bar
    if not (math.isfinite(entry_px) and entry_px > 0):
        return {"status": "missing", "path_outcome": "MISSING"}

    is_bull = direction == "BULL"
    stop_px = entry_px * (1.0 - sl_pct) if is_bull else entry_px * (1.0 + sl_pct)
    target_px = entry_px * (1.0 + tp_pct) if is_bull else entry_px * (1.0 - tp_pct)

    scan_end = min(due_bar_ts, now_ms_val)
    i_end = bisect.bisect_right(ts_list, scan_end)

    mfe_pct = 0.0
    mae_pct = 0.0
    path_outcome: str | None = None
    exit_px: float | None = None
    exit_ts: int | None = None
    last_bar: tuple[int, float, float, float, float] | None = None

    for bar in bars[i_start:i_end]:
        b_ts, _o, b_hi, b_lo, _c = bar
        last_bar = bar
        if is_bull:
            fav = ((b_hi / entry_px) - 1.0) * 100.0
            adv = ((entry_px - b_lo) / entry_px) * 100.0
            hit_stop = b_lo <= stop_px
            hit_target = b_hi >= target_px
        else:
            fav = ((entry_px - b_lo) / entry_px) * 100.0
            adv = ((b_hi / entry_px) - 1.0) * 100.0
            hit_stop = b_hi >= stop_px
            hit_target = b_lo <= target_px
        if fav > mfe_pct:
            mfe_pct = fav
        if adv > mae_pct:
            mae_pct = adv

        # Conservative intrabar ordering: if both stop & target occur in the same 1m bar, count as stopped out.
        if hit_stop:
            path_outcome = "STOPPED_OUT_LOSS"
            exit_px = stop_px
            exit_ts = b_ts
            break
        if hit_target:
            path_outcome = "TARGET_WIN"
            exit_px = target_px
            exit_ts = b_ts
            break

    # Check raw end-of-horizon close (for stopped_then_recovered & raw direction comparison)
    raw_end_px: float | None = None
    raw_dir_hit: bool | None = None
    if due <= now_ms_val:
        i_due = bisect.bisect_left(ts_list, due_bar_ts)
        if i_due < len(bars) and bars[i_due][0] == due_bar_ts:
            raw_end_px = bars[i_due][4]
            if raw_end_px > entry_px:
                raw_dir_hit = is_bull
            elif raw_end_px < entry_px:
                raw_dir_hit = not is_bull

    if path_outcome is None:
        if due > now_ms_val:
            return {
                "status": "pending",
                "path_outcome": "PENDING",
                "entry_px": entry_px,
                "mfe_pct": round(mfe_pct, 3),
                "mae_pct": round(mae_pct, 3),
            }
        if raw_end_px is None:
            if last_bar is None or (due_bar_ts - last_bar[0]) > 5 * MINUTE:
                return {"status": "missing", "path_outcome": "MISSING"}
            exit_px = last_bar[4]
            exit_ts = last_bar[0]
        else:
            exit_px = raw_end_px
            exit_ts = due_bar_ts

    assert exit_px is not None and exit_ts is not None
    gross_ret_pct = ((exit_px / entry_px) - 1.0) * 100.0 * (1.0 if is_bull else -1.0)
    is_maker_exit = is_maker_entry and path_outcome == "TARGET_WIN"
    costs = _compute_trade_costs_pct(
        underlying,
        direction,
        start_ms,
        exit_ts,
        is_maker_entry=is_maker_entry,
        is_maker_exit=is_maker_exit,
        funding_rate_8h=funding_rate_8h,
    )
    net_ret_pct = gross_ret_pct - float(costs["total_cost_pct"])

    if path_outcome == "STOPPED_OUT_LOSS":
        net_win = False
    else:
        net_win = net_ret_pct > 0.0
        if path_outcome is None:
            path_outcome = "TIMEOUT_WIN" if net_win else "TIMEOUT_LOSS"

    stopped_then_recovered = bool(path_outcome == "STOPPED_OUT_LOSS" and raw_dir_hit is True)
    return {
        "status": "settled",
        "path_outcome": path_outcome,
        "net_win": net_win,
        "entry_px": entry_px,
        "exit_px": round(exit_px, 6),
        "exit_ts": exit_ts,
        "gross_return_pct": round(gross_ret_pct, 4),
        "net_return_pct": round(net_ret_pct, 4),
        "fee_cost_pct": costs["fee_cost_pct"],
        "slippage_cost_pct": costs["slippage_cost_pct"],
        "funding_slots": costs["funding_slots"],
        "funding_cost_pct": costs["funding_cost_pct"],
        "total_cost_pct": costs["total_cost_pct"],
        "mfe_pct": round(mfe_pct, 3),
        "mae_pct": round(mae_pct, 3),
        "raw_dir_hit": raw_dir_hit,
        "stopped_then_recovered": stopped_then_recovered,
    }


def _assign_episodes_and_weights(
    items: list[dict[str, Any]],
    *,
    direction_field: str,
    eval_field: str,
) -> list[dict[str, Any]]:
    """Group overlapping (underlying, direction) calls into Independent Episodes & compute 1/overlaps weights."""
    eligible: list[tuple[int, dict[str, Any], str, int, int]] = []
    for idx, row in enumerate(items):
        direction = row.get(direction_field)
        start = row.get("start")
        due = row.get("due")
        if direction not in {"BULL", "BEAR"} or not isinstance(start, int) or not isinstance(due, int):
            continue
        ev = row.get(eval_field) or {}
        end_ts = int(ev.get("exit_ts") or due)
        if end_ts <= start:
            end_ts = due
        eligible.append((idx, row, str(direction), start, end_ts))

    by_key: dict[tuple[str, str], list[tuple[int, dict[str, Any], int, int]]] = defaultdict(list)
    for idx, row, direction, start, end_ts in eligible:
        by_key[(str(row.get("underlying") or ""), direction)].append((idx, row, start, end_ts))

    meta_out: list[dict[str, Any]] = []
    ep_counter = 0
    for (und, direction), group in sorted(by_key.items()):
        group.sort(key=lambda x: (x[2], x[0]))
        active_end = -1
        active_bar: int | None = None
        cur_ep_id = ""
        for _idx, row, start, end_ts in group:
            bar_ms = row.get("bar_close_ms")
            same_bar = isinstance(bar_ms, int) and bar_ms > 0 and bar_ms == active_bar
            if start < active_end or same_bar:
                is_lead = False
                if end_ts > active_end:
                    active_end = end_ts
            else:
                ep_counter += 1
                cur_ep_id = f"{und}:{direction}:ep{ep_counter}"
                is_lead = True
                active_end = end_ts
                active_bar = bar_ms if isinstance(bar_ms, int) and bar_ms > 0 else None

            overlaps = sum(1 for _, _, s2, e2 in group if s2 < end_ts and start < e2)
            weight = round(1.0 / max(1, overlaps), 4)
            meta = {
                "row": row,
                "eval": row.get(eval_field) or {},
                "episode_id": cur_ep_id,
                "is_episode_lead": is_lead,
                "concurrent_overlaps": max(1, overlaps),
                "uniqueness_weight": weight,
            }
            meta_out.append(meta)
            # Annotate row when evaluating primary model or desk lens
            row.setdefault("episode_id", cur_ep_id)
            row.setdefault("is_episode_lead", is_lead)
            row.setdefault("concurrent_overlaps", max(1, overlaps))
            row.setdefault("uniqueness_weight", weight)
    return meta_out


def _aggregate_tradable(
    meta_items: list[dict[str, Any]],
    *,
    raw_legacy_accuracy: float | None,
    sim_notional_inr: float = DEFAULT_MODEL_SIM_NOTIONAL_INR,
) -> dict[str, Any]:
    """Compute deduplicated episode accuracy, uniqueness-weighted accuracy, and net-of-cost expectancy."""
    settled_all = [m for m in meta_items if m["eval"].get("status") == "settled"]
    pending_all = [m for m in meta_items if m["eval"].get("status") == "pending"]
    leads = [m for m in meta_items if m["is_episode_lead"]]
    settled_leads = [m for m in leads if m["eval"].get("status") == "settled"]
    pending_leads = [m for m in leads if m["eval"].get("status") == "pending"]

    sig_wins = sum(1 for m in settled_all if m["eval"].get("net_win"))
    ep_wins = sum(1 for m in settled_leads if m["eval"].get("net_win"))

    w_sum = sum(m["uniqueness_weight"] for m in settled_all)
    w_wins = sum(m["uniqueness_weight"] for m in settled_all if m["eval"].get("net_win"))

    per_strat_acc = round(sig_wins * 100.0 / len(settled_all), 2) if settled_all else None
    ep_acc = round(ep_wins * 100.0 / len(settled_leads), 2) if settled_leads else None
    uniq_w_acc = round(w_wins * 100.0 / w_sum, 2) if w_sum > 0 else None

    ep_net_rets = [float(m["eval"]["net_return_pct"]) for m in settled_leads]
    sig_net_rets = [float(m["eval"]["net_return_pct"]) for m in settled_all]
    ep_exp = round(sum(ep_net_rets) / len(ep_net_rets), 3) if ep_net_rets else None
    sig_exp = round(sum(sig_net_rets) / len(sig_net_rets), 3) if sig_net_rets else None
    cum_ep_ret = round(sum(ep_net_rets), 3) if ep_net_rets else 0.0
    sim_pnl_inr = round((cum_ep_ret / 100.0) * sim_notional_inr, 2) if ep_net_rets else 0.0

    avg_cost = (
        round(sum(float(m["eval"]["total_cost_pct"]) for m in settled_leads) / len(settled_leads), 4)
        if settled_leads
        else None
    )
    avg_fee = (
        round(sum(float(m["eval"]["fee_cost_pct"]) for m in settled_leads) / len(settled_leads), 4)
        if settled_leads
        else None
    )
    avg_slip = (
        round(sum(float(m["eval"]["slippage_cost_pct"]) for m in settled_leads) / len(settled_leads), 4)
        if settled_leads
        else None
    )
    avg_fund = (
        round(sum(float(m["eval"]["funding_cost_pct"]) for m in settled_leads) / len(settled_leads), 4)
        if settled_leads
        else None
    )

    stopped_out = sum(1 for m in settled_leads if m["eval"].get("path_outcome") == "STOPPED_OUT_LOSS")
    stopped_rec = sum(1 for m in settled_leads if m["eval"].get("stopped_then_recovered"))
    target_wins = sum(1 for m in settled_leads if m["eval"].get("path_outcome") == "TARGET_WIN")
    timeout_wins = sum(1 for m in settled_leads if m["eval"].get("path_outcome") == "TIMEOUT_WIN")
    timeout_losses = sum(1 for m in settled_leads if m["eval"].get("path_outcome") == "TIMEOUT_LOSS")

    return {
        "raw_36h_direction_accuracy": raw_legacy_accuracy,
        "unique_episode_accuracy": ep_acc,
        "uniqueness_weighted_accuracy": uniq_w_acc,
        "per_strategy_signal_accuracy": per_strat_acc,
        "net_after_cost_win_rate": ep_acc,
        "net_expectancy_pct": ep_exp,
        "signal_net_expectancy_pct": sig_exp,
        "cum_net_return_pct": cum_ep_ret,
        "sim_notional_inr": sim_notional_inr,
        "sim_net_pnl_inr": sim_pnl_inr,
        "episode_count": len(leads),
        "settled_episodes": len(settled_leads),
        "pending_episodes": len(pending_leads),
        "raw_signal_count": len(meta_items),
        "settled_signals": len(settled_all),
        "pending_signals": len(pending_all),
        "dedup_ratio": round(len(meta_items) / len(leads), 2) if leads else 1.0,
        "avg_cost_pct": avg_cost,
        "avg_fee_pct": avg_fee,
        "avg_slippage_pct": avg_slip,
        "avg_funding_pct": avg_fund,
        "stopped_out_count": stopped_out,
        "stopped_then_recovered_count": stopped_rec,
        "target_win_count": target_wins,
        "timeout_win_count": timeout_wins,
        "timeout_loss_count": timeout_losses,
    }


def _summary(
    rows: list[dict[str, Any]],
    field: str,
    *,
    tradable: dict[str, Any] | None = None,
) -> dict[str, Any]:
    results = [r[field] for r in rows if r.get(field)]
    right, wrong = results.count("right"), results.count("wrong")
    raw_acc = round(right * 100 / (right + wrong), 2) if right + wrong else None
    out: dict[str, Any] = dict(
        right=right,
        wrong=wrong,
        pending=results.count("pending"),
        flat=results.count("flat"),
        missing=results.count("missing"),
        calls=len(results),
        accuracy=raw_acc,
        raw_36h_direction_accuracy=raw_acc,
    )
    if tradable is not None:
        out.update(tradable)
    return out


def _pair_actual_exits(rows: list[dict[str, Any]], trades: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    """Pair desk signals with actual closed paper/shadow trades for the `actual_exit` horizon."""
    if not trades:
        return []
    by_key: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for tr in trades:
        sid = str(tr.get("strategy_id") or "")
        und = str(tr.get("underlying") or "").upper()
        if sid and und:
            by_key[(sid, und)].append(tr)

    paired_results: list[dict[str, Any]] = []
    for row in rows:
        if row.get("excluded") or row.get("desk_direction") not in {"BULL", "BEAR"}:
            continue
        sid = str(row.get("strategy_id") or "")
        und = str(row.get("underlying") or "").upper()
        sig_ts = int(row.get("ts_ms") or 0)
        want_side = "BUY" if row["desk_direction"] == "BULL" else "SELL"
        best: dict[str, Any] | None = None
        best_dt = 10**12
        for tr in by_key.get((sid, und), ()):
            opened = int(tr.get("opened_ts_ms") or 0)
            dt = opened - sig_ts
            if -60_000 <= dt <= 300_000 and str(tr.get("side") or "").upper() == want_side and abs(dt) < best_dt:
                best = tr
                best_dt = abs(dt)
        if best is None:
            continue
        entry_px = float(best.get("entry_price") or 0.0)
        exit_px = float(best.get("exit_price") or 0.0)
        if entry_px <= 0 or exit_px <= 0:
            continue
        is_bull = row["desk_direction"] == "BULL"
        gross_ret_pct = ((exit_px / entry_px) - 1.0) * 100.0 * (1.0 if is_bull else -1.0)
        net_pnl = float(best.get("net_pnl") or 0.0)
        gross_pnl = float(best.get("gross_pnl") or 0.0)
        # Estimate net return % proportionally from actual trade net_pnl vs gross_pnl when possible
        charges = float(best.get("charges") or 0.0)
        funding = float(best.get("funding_paid") or 0.0)
        if abs(gross_pnl) > 1e-6 and abs(gross_ret_pct) > 1e-6:
            net_ret_pct = gross_ret_pct * (net_pnl / gross_pnl)
        else:
            net_ret_pct = gross_ret_pct - (0.12 if (charges + abs(funding)) > 0 else 0.0)
        actual = {
            "status": "settled",
            "trade_id": best.get("trade_id"),
            "exit_reason": best.get("exit_reason"),
            "opened_ts_ms": int(best.get("opened_ts_ms") or 0),
            "closed_ts_ms": int(best.get("closed_ts_ms") or 0),
            "gross_return_pct": round(gross_ret_pct, 4),
            "net_return_pct": round(net_ret_pct, 4),
            "net_pnl_inr": round(net_pnl, 2),
            "net_win": net_pnl > 0.0,
            "raw_dir_hit": gross_ret_pct > 0.0,
        }
        row["actual_exit"] = actual
        paired_results.append(actual)
    return paired_results


def _build_horizon_summary(
    forecasts: list[dict[str, Any]],
    actual_exits: list[dict[str, Any]],
    sim_notional_inr: float,
) -> dict[str, dict[str, Any]]:
    """Aggregate multi-horizon (1h, 4h, 12h, 36h, actual_exit) accuracy & net expectancy."""
    out: dict[str, dict[str, Any]] = {}
    for h_label in ("1h", "4h", "12h", "36h"):
        eval_key = f"model_eval_{h_label}"
        meta = _assign_episodes_and_weights(forecasts, direction_field="ml_bias", eval_field=eval_key)
        raw_hits = [m["eval"].get("raw_dir_hit") for m in meta if m["eval"].get("raw_dir_hit") is not None]
        raw_acc = round(sum(1 for x in raw_hits if x) * 100.0 / len(raw_hits), 2) if raw_hits else None
        out[h_label] = _aggregate_tradable(meta, raw_legacy_accuracy=raw_acc, sim_notional_inr=sim_notional_inr)

    if actual_exits:
        n = len(actual_exits)
        wins = sum(1 for a in actual_exits if a["net_win"])
        raw_hits_n = sum(1 for a in actual_exits if a["raw_dir_hit"])
        mean_net = round(sum(a["net_return_pct"] for a in actual_exits) / n, 3)
        tot_inr = round(sum(a["net_pnl_inr"] for a in actual_exits), 2)
        out["actual_exit"] = {
            "raw_36h_direction_accuracy": round(raw_hits_n * 100.0 / n, 2),
            "unique_episode_accuracy": round(wins * 100.0 / n, 2),
            "net_after_cost_win_rate": round(wins * 100.0 / n, 2),
            "net_expectancy_pct": mean_net,
            "sim_net_pnl_inr": tot_inr,
            "settled_episodes": n,
            "pending_episodes": 0,
            "episode_count": n,
        }
    else:
        out["actual_exit"] = {
            "raw_36h_direction_accuracy": None,
            "unique_episode_accuracy": None,
            "net_after_cost_win_rate": None,
            "net_expectancy_pct": None,
            "sim_net_pnl_inr": 0.0,
            "settled_episodes": 0,
            "pending_episodes": 0,
            "episode_count": 0,
        }
    return out


def label_legacy_events(events: list, paper, shadow) -> None:
    """Use only a unique matching gate in the five seconds after an unlabelled observation."""
    old = [r for r in events if r.get("book") in (None, "UNKNOWN") and isinstance(r.get("ts_ms"), int)]
    if not old or shadow is None:
        return
    bounds = min(r["ts_ms"] for r in old), max(r["ts_ms"] for r in old) + 5000
    matches = defaultdict(list)
    for label, store in (("PAPER", paper), ("SHADOW", shadow)):
        for gate in store.query(
            "SELECT ts_ms, payload_json FROM events WHERE topic IN ('gate_pass','gate_block') "
            "AND ts_ms BETWEEN ? AND ?",
            bounds,
        ):
            try:
                payload = json.loads(gate["payload_json"])
            except (ValueError, TypeError):
                continue
            if isinstance(payload, dict) and payload.get("book") == label:
                key = payload.get("strategy_id"), payload.get("underlying"), payload.get("side")
                matches[key].append((gate["ts_ms"], label))
    for row in old:
        key = row.get("strategy_id"), row.get("underlying"), row.get("desk_side")
        found = [label for ts, label in matches[key] if 0 <= ts - row["ts_ms"] <= 5000]
        if len(found) == 1:
            row["book"] = found[0]


def scorecard(
    events: list,
    batches: list,
    history: Path,
    now: int,
    *,
    strategy_plans: dict[str, dict[str, Any]] | None = None,
    funding_rates: dict[str, float] | None = None,
    trades: list[dict[str, Any]] | None = None,
    sim_notional_inr: float = DEFAULT_MODEL_SIM_NOTIONAL_INR,
) -> dict[str, Any]:
    """Score Checkmate ML forecasts and desk signals with legacy + path-aware net-of-cost episode metrics."""
    plans = strategy_plans or {}
    f_rates = funding_rates or {}
    rows: list[dict[str, Any]] = []
    forecasts: list[dict[str, Any]] = []

    seen: set[int] = set()
    valid = [
        b
        for b in batches
        if isinstance(b.get("ts_ms"), int)
        and isinstance(b.get("bar_close_ms"), int)
        and isinstance(b.get("scores"), dict)
    ]
    for batch in sorted(valid, key=lambda b: b["ts_ms"]):
        bar = batch["bar_close_ms"]
        if bar in seen or not bar <= batch["ts_ms"] < bar + BAR_MS:
            continue
        seen.add(bar)
        for symbol, pair in batch["scores"].items():
            if (
                symbol in CHECKMATE_ALTS
                and isinstance(pair, (list, tuple))
                and len(pair) == 2
                and pair[1] in ("BULL", "BEAR", "NEUTRAL")
            ):
                forecasts.append(
                    dict(
                        underlying=symbol,
                        ml_bias=pair[1],
                        ts_ms=batch["ts_ms"],
                        bar_close_ms=bar,
                        ml_score=pair[0],
                    )
                )

    for event in events:
        row = dict(event)
        row["book"] = event.get("book") or "UNKNOWN"
        if (
            event.get("model_status") != "V6_LIVE_WEIGHTS"
            or not isinstance(event.get("bar_close_ms"), int)
            or not isinstance(event.get("ts_ms"), int)
            or not event["bar_close_ms"]
            or event.get("verdict") not in {"CONFIRM", "DISAGREE", "NEUTRAL"}
            or event.get("underlying") not in CHECKMATE_ALTS
            or event.get("desk_direction") not in {"BULL", "BEAR"}
            or not event["bar_close_ms"] <= event.get("ts_ms", 0) < event["bar_close_ms"] + BAR_MS
        ):
            row["excluded"] = True
        rows.append(row)

    min_ts = 10**18
    max_ts = 0
    for row in rows + forecasts:
        if row.get("excluded") or (not row.get("desk_direction") and row.get("ml_bias") == "NEUTRAL"):
            continue
        start = (row["ts_ms"] // MINUTE + 1) * MINUTE
        due = start + HORIZON
        row.update(start=start, due=due)
        min_ts = min(min_ts, start - 14 * HOUR)
        max_ts = max(max_ts, min(due, now))

    bar_index = _load_bars_for_range(history, min_ts, max_ts) if max_ts >= min_ts else {}

    for row in rows + forecasts:
        if "due" not in row:
            continue
        und = str(row["underlying"])
        key = "DELTA_PERP:" + und + "USD"
        start = int(row["start"])
        due = int(row["due"])
        s_plan = plans.get(str(row.get("strategy_id") or ""))
        tp_pct, sl_pct, barrier_src = _resolve_barriers(key, start, bar_index, s_plan)
        is_maker = bool(s_plan and str(s_plan.get("order_type") or "").upper() == "MAKER")
        f_rate = float(f_rates.get(und, DEFAULT_FUNDING_RATE_8H))

        # 1. Legacy raw 36h open-to-close scoring (kept intact for continuity)
        outcome = "pending"
        if due <= now:
            entry_data = bar_index.get(key)
            first = last = None
            if entry_data is not None:
                ts_list, bars = entry_data
                i0 = bisect.bisect_left(ts_list, start)
                if i0 < len(bars) and bars[i0][0] == start:
                    first = bars[i0][1]
                i1 = bisect.bisect_left(ts_list, due - MINUTE)
                if i1 < len(bars) and bars[i1][0] == due - MINUTE:
                    last = bars[i1][4]
            outcome = "missing"
            if all(p and math.isfinite(p) and p > 0 for p in (first, last)):
                row.update(first=first, last=last, move=100.0 * (last / first - 1.0))
                outcome = "BULL" if last > first else "BEAR" if last < first else "flat"

        for name, field in (("desk", "desk_direction"), ("model", "ml_bias")):
            if row.get(field) in {"BULL", "BEAR"}:
                row[name] = ("right" if row[field] == outcome else "wrong") if outcome in {"BULL", "BEAR"} else outcome

        # 2. Path-aware Triple-Barrier + Delta India costs across 1h, 4h, 12h, 36h
        row["tp_pct"] = tp_pct
        row["sl_pct"] = sl_pct
        row["barrier_source"] = barrier_src

        if row.get("ml_bias") in {"BULL", "BEAR"}:
            for h_label, h_ms in HORIZONS_MS.items():
                row[f"model_eval_{h_label}"] = _evaluate_horizon_path(
                    key=key,
                    underlying=und,
                    direction=str(row["ml_bias"]),
                    start_ms=start,
                    horizon_ms=h_ms,
                    now_ms_val=now,
                    bar_index=bar_index,
                    tp_pct=tp_pct,
                    sl_pct=sl_pct,
                    is_maker_entry=False,  # Model simulated trades use conservative taker entry
                    funding_rate_8h=f_rate,
                )
            row["model_eval"] = row["model_eval_36h"]

        if row.get("desk_direction") in {"BULL", "BEAR"}:
            row["desk_eval"] = _evaluate_horizon_path(
                key=key,
                underlying=und,
                direction=str(row["desk_direction"]),
                start_ms=start,
                horizon_ms=HORIZON,
                now_ms_val=now,
                bar_index=bar_index,
                tp_pct=tp_pct,
                sl_pct=sl_pct,
                is_maker_entry=is_maker,
                funding_rate_8h=f_rate,
            )

    # 3. Pair desk signals with actual closed trades (actual_exit horizon)
    actual_exits = _pair_actual_exits(rows, trades)

    # 4. Standalone forecast episode deduplication & model trade simulation
    standalone_meta = _assign_episodes_and_weights(forecasts, direction_field="ml_bias", eval_field="model_eval")
    standalone_legacy = _summary(forecasts, "model")
    standalone_tradable = _aggregate_tradable(
        standalone_meta,
        raw_legacy_accuracy=standalone_legacy["accuracy"],
        sim_notional_inr=sim_notional_inr,
    )
    standalone_summary = _summary(forecasts, "model", tradable=standalone_tradable)

    by_coin: dict[str, dict[str, Any]] = {}
    for u in sorted(CHECKMATE_ALTS):
        u_rows = [r for r in forecasts if r["underlying"] == u]
        u_meta = [m for m in standalone_meta if m["row"]["underlying"] == u]
        u_leg = _summary(u_rows, "model")
        u_trad = _aggregate_tradable(u_meta, raw_legacy_accuracy=u_leg["accuracy"], sim_notional_inr=sim_notional_inr)
        by_coin[u] = _summary(u_rows, "model", tradable=u_trad)

    # 5. Groups (PAPER / SHADOW / UNKNOWN) with deduplicated episodes + per-strategy signal accuracy
    groups: dict[str, Any] = {}
    for book in ("PAPER", "SHADOW", "UNKNOWN"):
        group = [r for r in rows if r["book"] == book and r.get("desk")]
        matched = [r for r in group if r.get("model")]
        if group:
            g_desk_meta = _assign_episodes_and_weights(group, direction_field="desk_direction", eval_field="desk_eval")
            m_desk_meta = _assign_episodes_and_weights(
                matched, direction_field="desk_direction", eval_field="desk_eval"
            )
            m_model_meta = _assign_episodes_and_weights(matched, direction_field="ml_bias", eval_field="model_eval")

            g_desk_leg = _summary(group, "desk")
            m_desk_leg = _summary(matched, "desk")
            m_model_leg = _summary(matched, "model")

            groups[book] = dict(
                desk=_summary(
                    group,
                    "desk",
                    tradable=_aggregate_tradable(
                        g_desk_meta, raw_legacy_accuracy=g_desk_leg["accuracy"], sim_notional_inr=sim_notional_inr
                    ),
                ),
                paired_desk=_summary(
                    matched,
                    "desk",
                    tradable=_aggregate_tradable(
                        m_desk_meta, raw_legacy_accuracy=m_desk_leg["accuracy"], sim_notional_inr=sim_notional_inr
                    ),
                ),
                paired_model=_summary(
                    matched,
                    "model",
                    tradable=_aggregate_tradable(
                        m_model_meta, raw_legacy_accuracy=m_model_leg["accuracy"], sim_notional_inr=sim_notional_inr
                    ),
                ),
                model_wins=sum(r["model"] == "right" and r["desk"] == "wrong" for r in matched),
                desk_wins=sum(r["desk"] == "right" and r["model"] == "wrong" for r in matched),
                net_model_wins=sum(
                    bool((r.get("model_eval") or {}).get("net_win"))
                    and not bool((r.get("desk_eval") or {}).get("net_win"))
                    for r in matched
                    if (r.get("model_eval") or {}).get("status") == "settled"
                    and (r.get("desk_eval") or {}).get("status") == "settled"
                ),
                net_desk_wins=sum(
                    bool((r.get("desk_eval") or {}).get("net_win"))
                    and not bool((r.get("model_eval") or {}).get("net_win"))
                    for r in matched
                    if (r.get("model_eval") or {}).get("status") == "settled"
                    and (r.get("desk_eval") or {}).get("status") == "settled"
                ),
            )

    # 6. Per-strategy breakdown (feeds Edge Explorer "Model Pred (Net)" column!)
    by_strategy: dict[str, dict[str, Any]] = {}
    strat_groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        sid = str(r.get("strategy_id") or "")
        if sid and not r.get("excluded") and r.get("model"):
            strat_groups[sid].append(r)
    for sid, s_rows in strat_groups.items():
        s_meta = _assign_episodes_and_weights(s_rows, direction_field="ml_bias", eval_field="model_eval")
        s_leg = _summary(s_rows, "model")
        by_strategy[sid] = _summary(
            s_rows,
            "model",
            tradable=_aggregate_tradable(
                s_meta, raw_legacy_accuracy=s_leg["accuracy"], sim_notional_inr=sim_notional_inr
            ),
        )

    horizons = _build_horizon_summary(forecasts, actual_exits, sim_notional_inr)

    # Compact UI-safe recent rows (avoid bloating JSON with redundant multi-horizon dicts)
    def _compact_row(r: dict[str, Any]) -> dict[str, Any]:
        c = {k: v for k, v in r.items() if not k.startswith("model_eval_")}
        return c

    return dict(
        groups=groups,
        standalone=standalone_summary,
        by_coin=by_coin,
        by_strategy=by_strategy,
        horizons=horizons,
        model_trade_sim=dict(
            overall=standalone_tradable,
            by_coin={u: by_coin[u] for u in sorted(CHECKMATE_ALTS)},
            by_strategy=by_strategy,
        ),
        cost_model=dict(
            maker_fee_pct=round(DELTA_MAKER_FEE_RATE * 100.0, 3),
            taker_fee_pct=round(DELTA_TAKER_FEE_RATE * 100.0, 3),
            gst_pct=round(DELTA_GST_RATE * 100.0, 1),
            major_slippage_bps_side=4.0,
            alt_slippage_bps_side=8.0,
            default_funding_8h_bps=round(DEFAULT_FUNDING_RATE_8H * 10_000.0, 2),
            sim_notional_inr=sim_notional_inr,
        ),
        neutral=sum(r["ml_bias"] == "NEUTRAL" for r in forecasts),
        forecasts=[_compact_row(r) for r in reversed(forecasts) if r.get("model")][:20],
        recent=[_compact_row(r) for r in rows[:20]],
    )
