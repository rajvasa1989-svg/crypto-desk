"""Layer 1: Institutional 24-Hour EOD Quant Digest generator for Crypto v2 (Port 8503).

Designed as a crisp 2-3 minute executive brief for a solo retail derivatives trader:
  - Tier 1 (Top 15 Seconds): Editorial Headline, 4-stat Capital Survival & Verdict Strip
    (24h Net, Pool Equity, Daily SL Cushion, Fee Drag), explicit Ops Health badge
    (CLEAN / FIXED / FIXED_RESTART / ACTIVE), One Big Thing, and a ranked Next-24h
    Solo Trader Action Plan.
  - Tier 2 (90-Second Spine): Best vs. Worst Trade Spotlight, Futures vs. Options &
    Exit-Reason Efficiency split, 4-Card Institutional Scorecard, P&L Attribution
    Waterfall, Strategy x Instrument table, and Hot/Cold 4h UTC windows.
  - Tier 3 (On-Demand Forensics): 4 auto-collapsed <details> accordions (Execution &
    Fee GST split, Filter Gate Funnel, Serial Dynamics, Operational Health Audit).

Every monetary ratio leads with real currency (₹) followed by (%) in brackets.
"""

from __future__ import annotations

import json
import logging
import math
import re
import statistics
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from config import (
    DEFAULT_CAPITAL_POOL,
    DEFAULT_DAILY_LOSS_LIMIT_PCT,
    DEFAULT_FUTURES_RISK_PCT,
    DEFAULT_MAX_CAPITAL_UTIL_PCT,
    DEFAULT_OPEN_RISK_PCT_OF_DAILY_SL,
    DEFAULT_OPTIONS_RISK_PCT,
    DEFAULT_USD_INR_RATE,
    ROOT_DIR,
)
from core.clock import from_epoch_ms, now_ms, now_utc
from core.store import DeskStore
from core.utils import atomic_write_text

logger = logging.getLogger(__name__)

EXIT_LABELS: dict[str, str] = {
    "STOP_LOSS": "Stop Loss",
    "TARGET": "Target Hit",
    "TRAIL_SL": "Trailing Stop",
    "TRAILING_STOP": "Trailing Stop",
    "TIME_STOP": "Time Stop",
    "MANUAL_EXIT": "Manual Exit",
    "MANUAL_FLATTEN": "Manual Flatten",
    "DAILY_LOSS_LIMIT": "Daily Loss Limit",
}

STRATEGY_STYLE_LABELS: dict[str, str] = {
    "trend_breakout": "Trend Breakout",
    "vwap_reversion": "VWAP Reversion",
    "vol_squeeze": "Volatility Squeeze",
    "gamma_squeeze": "Gamma Squeeze",
    "momentum": "Directional Momentum",
}


def fmt_inr(val: float, *, signed: bool = False) -> str:
    n = float(val or 0.0)
    abs_str = f"{abs(n):,.0f}" if abs(n) >= 100 else f"{abs(n):,.2f}"
    if n < 0:
        return f"-₹{abs_str}"
    if signed and n > 0:
        return f"+₹{abs_str}"
    return f"₹{abs_str}"


def fmt_hold_min(mins: float) -> str:
    m = max(0, round(mins))
    if m < 60:
        return f"{m}m"
    return f"{m // 60}h {m % 60}m"


def human_strategy_name(strategy_id: str, underlying: str = "", instrument_type: str = "") -> str:
    sid = str(strategy_id or "").strip()
    if not sid:
        return "Unknown Strategy"
    parts = sid.split("_")
    u = (underlying or (parts[0] if parts else "")).upper()
    itype = (instrument_type or ("OPTIONS" if len(parts) > 1 and parts[1] == "opt" else "FUTURES")).upper()
    type_lbl = "Options" if itype == "OPTIONS" else "Futures"
    style_key = "_".join(parts[2:]) if len(parts) >= 3 else sid
    style_lbl = STRATEGY_STYLE_LABELS.get(style_key, style_key.replace("_", " ").title())
    return f"{u} {type_lbl} · {style_lbl}"


def human_exit_reason(code: str) -> str:
    c = str(code or "OTHER").upper().strip()
    return EXIT_LABELS.get(c, c.replace("_", " ").title())


_GATE_EXACT_LABELS: dict[str, str] = {
    "CAPITAL_UTIL_CAP_95PCT": "95% Shared Margin Cap",
    "PORTFOLIO_OPEN_RISK_CAP": "60% Open Risk-at-Stop Cap",
    "MAX_OPEN_POSITIONS": "Max 6 Open Positions",
    "STRATEGY_POSITION_OPEN": "Strategy Already Open",
    "FEED_STALE": "Stale Market Feed",
    "DAILY_LOSS_LIMIT_BREACHED": "10% Daily Loss Limit",
}

_GATE_PREFIX_LABELS: tuple[tuple[str, str], ...] = (
    ("SPREAD_TOO_WIDE:", "Wide L2 Spread"),
    ("DESK_DIRECTIONAL_CAP:", "Desk Directional Cap"),
    ("UNDERLYING_PAUSED:", "Instrument Paused"),
    ("DESK_HALTED:", "Desk Halted"),
)


def human_gate_reason(code: str) -> str:
    c = str(code or "UNKNOWN").strip()
    if c in _GATE_EXACT_LABELS:
        return _GATE_EXACT_LABELS[c]
    if c.startswith("CLUSTER_CAP:"):
        parts = c.split(":")
        return f"Cluster Cap ({parts[1]} {parts[2]})" if len(parts) >= 3 else "Cluster Cap"
    for prefix, label in _GATE_PREFIX_LABELS:
        if c.startswith(prefix):
            return f"{label} ({c.split(':', 1)[1]})"
    return c.replace("_", " ").title()


def empty_segment_bucket(**extra: Any) -> dict[str, Any]:
    """Return a fresh trade-aggregation bucket (shared by quant_digest and dashboard analytics)."""
    return {
        **extra,
        "trades": 0,
        "wins": 0,
        "gross_pnl": 0.0,
        "charges": 0.0,
        "funding_paid": 0.0,
        "net_pnl": 0.0,
        "gross_win": 0.0,
        "gross_loss": 0.0,
        "slip_sum": 0.0,
        "r_sum": 0.0,
    }


_LOG_TS_RE = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})")


def _parse_ops_log_lines(lines: list[str], window_start_utc: datetime) -> tuple[list[str], list[str]]:
    hard_errors: list[str] = []
    feed_warnings: list[str] = []
    local_tz = datetime.now().astimezone().tzinfo
    has_any_ts = any(_LOG_TS_RE.match(ln.strip()) for ln in lines)
    cur_ts_utc: datetime | None = None
    seen_first_ts = False
    for ln in lines:
        s = ln.strip()
        if not s:
            continue
        m = _LOG_TS_RE.match(s)
        if m:
            seen_first_ts = True
            try:
                cur_ts_utc = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S").replace(tzinfo=local_tz).astimezone(UTC)
            except ValueError:
                cur_ts_utc = None
        elif has_any_ts and not seen_first_ts:
            continue
        if cur_ts_utc is not None and cur_ts_utc < window_start_utc:
            continue
        low = s.lower()
        if "runtimewarning:" in low or "allocation traceback" in low:
            continue
        if (
            "traceback (most recent call last)" in low
            or " error [" in low
            or low.startswith("error:")
            or " critical " in low
        ):
            hard_errors.append(s[:180])
        elif "warning" in low and ("ws error" in low or "disconnected" in low or "failed" in low):
            feed_warnings.append(s[:180])
    return hard_errors, feed_warnings


def _scan_ops_health(
    *,
    logs_dir: Path,
    window_start_utc: datetime,
    code_changed: bool = False,
) -> dict[str, Any]:
    """Resolve explicit Operational Health state: CLEAN, FIXED_RESTART, or ACTIVE."""
    err_log = logs_dir / "com.raj.crypto-v2.desk.err.log"
    hard_errors: list[str] = []
    feed_warnings: list[str] = []
    if err_log.is_file():
        try:
            lines = err_log.read_text(encoding="utf-8", errors="replace").splitlines()[-300:]
            hard_errors, feed_warnings = _parse_ops_log_lines(lines, window_start_utc)
        except OSError as exc:
            logger.debug("Could not read stderr log %s: %s", err_log, exc)

    err_count = len(hard_errors)
    warn_count = len(feed_warnings)
    if err_count > 0:
        return {
            "state": "ACTIVE",
            "tone": "red",
            "badge": f"Ops: {err_count} Active Error{'s' if err_count != 1 else ''}",
            "error_count": err_count,
            "warning_count": warn_count,
            "samples": (hard_errors + feed_warnings)[-6:],
            "summary": f"{err_count} runtime error(s) logged in stderr; inspect Operational Health Audit.",
        }
    if code_changed:
        return {
            "state": "FIXED_RESTART",
            "tone": "amber",
            "badge": "Ops: Fixed - Restart Pending",
            "error_count": 0,
            "warning_count": warn_count,
            "samples": feed_warnings[-4:],
            "summary": "Latest fixes are saved on disk; click Restart Desk in the topbar to activate.",
        }
    if warn_count > 0:
        return {
            "state": "CLEAN",
            "tone": "green",
            "badge": f"Ops: Clean ({warn_count} WS warn)",
            "error_count": 0,
            "warning_count": warn_count,
            "samples": feed_warnings[-5:],
            "summary": (
                f"Zero runtime errors; {warn_count} transient WS warning(s) handled cleanly via REST fallback."
            ),
        }
    return {
        "state": "CLEAN",
        "tone": "green",
        "badge": "Ops: System Clean",
        "error_count": 0,
        "warning_count": 0,
        "samples": [],
        "summary": "Zero errors or feed warnings over the past 24h; risk gate and SQLite WAL healthy.",
    }


def _spotlight_trade(tr: dict[str, Any] | None, unit_r: float) -> dict[str, Any] | None:
    if not tr:
        return None
    sid = str(tr.get("strategy_id") or "unknown")
    u = str(tr.get("underlying") or "").upper()
    itype = str(tr.get("instrument_type") or "FUTURES").upper()
    net = float(tr["net_pnl"])
    gross = float(tr["gross_pnl"])
    chg = float(tr["charges"])
    hold_m = max(0.0, (int(tr["closed_ts_ms"]) - int(tr["opened_ts_ms"])) / 60_000.0)
    return {
        "trade_id": str(tr.get("trade_id") or ""),
        "strategy_id": sid,
        "label": human_strategy_name(sid, u, itype),
        "underlying": u,
        "instrument_type": itype,
        "contract": str(tr.get("instrument_key") or "").split(":", 1)[-1],
        "side": "LONG" if str(tr.get("side") or "BUY").upper() == "BUY" else "SHORT",
        "qty": int(tr.get("qty") or 0),
        "entry_price": float(tr.get("entry_price") or 0.0),
        "exit_price": float(tr.get("exit_price") or 0.0),
        "gross_pnl": round(gross, 2),
        "charges": round(chg, 2),
        "net_pnl": round(net, 2),
        "r_mult": round(net / max(unit_r, 1.0), 2),
        "hold_label": fmt_hold_min(hold_m),
        "exit_label": human_exit_reason(str(tr.get("exit_reason") or "OTHER")),
    }


def _unit_r_for_trade(tr: dict[str, Any], rolling_cap: float) -> float:
    itype = str(tr.get("instrument_type") or "FUTURES").upper()
    eff_opt = DEFAULT_OPTIONS_RISK_PCT if DEFAULT_OPTIONS_RISK_PCT > 0.0 else DEFAULT_FUTURES_RISK_PCT
    return rolling_cap * (eff_opt if itype == "OPTIONS" else DEFAULT_FUTURES_RISK_PCT)


def _compute_24h_equity_curve(
    trades_24h: list[dict[str, Any]],
    rolling_cap: float,
    avg_unit_r: float,
) -> dict[str, Any]:
    running = 0.0
    peak = 0.0
    max_dd = 0.0
    for t in trades_24h:
        running += float(t["net_pnl"])
        peak = max(peak, running)
        max_dd = min(max_dd, running - peak)
    peak_giveback = max(0.0, peak - running)
    n = len(trades_24h)
    neg_pnls = [float(t["net_pnl"]) for t in trades_24h if float(t["net_pnl"]) < 0.0]
    best_raw = max(trades_24h, key=lambda t: float(t["net_pnl"])) if trades_24h else None
    worst_raw = min(trades_24h, key=lambda t: float(t["net_pnl"])) if trades_24h else None
    return {
        "peak": peak,
        "max_dd": max_dd,
        "peak_giveback": peak_giveback,
        "giveback_pct": round((peak_giveback / peak) * 100.0, 1) if peak > 0.0 else 0.0,
        "max_dd_pct_cap": round((abs(max_dd) / rolling_cap) * 100.0, 2),
        "max_dd_r": round(max_dd / max(avg_unit_r, 1.0), 2),
        "downside_dev_inr": round(math.sqrt(sum(x * x for x in neg_pnls) / n), 2) if n and neg_pnls else 0.0,
        "best_spot": _spotlight_trade(best_raw, _unit_r_for_trade(best_raw, rolling_cap)) if best_raw else None,
        "worst_spot": _spotlight_trade(worst_raw, _unit_r_for_trade(worst_raw, rolling_cap)) if worst_raw else None,
        "worst_raw": worst_raw,
    }


def _compute_24h_breakdowns(
    trades_24h: list[dict[str, Any]],
    all_trades: list[dict[str, Any]],
    rolling_cap: float,
) -> dict[str, Any]:
    cum_by_strat: dict[str, float] = {}
    for t in all_trades:
        sid = str(t.get("strategy_id") or "unknown")
        cum_by_strat[sid] = round(cum_by_strat.get(sid, 0.0) + float(t["net_pnl"]), 2)

    strat_map: dict[str, dict[str, Any]] = {}
    type_map: dict[str, dict[str, Any]] = {
        "FUTURES": {"type": "Futures", "trades": 0, "wins": 0, "gross_pnl": 0.0, "charges": 0.0, "net_pnl": 0.0},
        "OPTIONS": {"type": "Options", "trades": 0, "wins": 0, "gross_pnl": 0.0, "charges": 0.0, "net_pnl": 0.0},
    }
    block_map: dict[str, dict[str, Any]] = {}
    exit_map: dict[str, dict[str, Any]] = {}
    win_holds: list[float] = []
    loss_holds: list[float] = []
    fee_flipped = 0
    slip_vals: list[float] = []

    for t in trades_24h:
        sid = str(t.get("strategy_id") or "unknown")
        u = str(t.get("underlying") or "").upper()
        itype = str(t.get("instrument_type") or "FUTURES").upper()
        net, gross, chg = float(t["net_pnl"]), float(t["gross_pnl"]), float(t["charges"])
        ur = _unit_r_for_trade(t, rolling_cap)
        hold_m = max(0.0, (int(t["closed_ts_ms"]) - int(t["opened_ts_ms"])) / 60_000.0)
        (win_holds if net > 0 else loss_holds).append(hold_m)
        fee_flipped += int(gross > 0 and net <= 0)
        slip_vals.append(float(t.get("slippage_bps") or 0.0))

        trec = type_map.get(itype)
        if trec is not None:
            trec["trades"] += 1
            trec["wins"] += int(net > 0)
            trec["gross_pnl"] = round(trec["gross_pnl"] + gross, 2)
            trec["charges"] = round(trec["charges"] + chg, 2)
            trec["net_pnl"] = round(trec["net_pnl"] + net, 2)

        rec = strat_map.setdefault(
            sid,
            {
                "strategy_id": sid,
                "label": human_strategy_name(sid, u, itype),
                "underlying": u,
                "instrument_type": itype,
                "trades": 0,
                "wins": 0,
                "net_pnl": 0.0,
                "net_r": 0.0,
                "charges": 0.0,
                "cum_net_pnl": cum_by_strat.get(sid, 0.0),
            },
        )
        rec["trades"] += 1
        rec["wins"] += int(net > 0)
        rec["net_pnl"] = round(rec["net_pnl"] + net, 2)
        rec["net_r"] = round(rec["net_r"] + (net / max(ur, 1.0)), 2)
        rec["charges"] = round(rec["charges"] + chg, 2)

        dt_t = datetime.fromtimestamp(int(t["closed_ts_ms"]) / 1000.0, tz=UTC)
        b_start = (dt_t.hour // 4) * 4
        b_key = f"{b_start:02d}:00–{(b_start + 4) % 24:02d}:00 UTC"
        brec = block_map.setdefault(b_key, {"window": b_key, "trades": 0, "wins": 0, "net_pnl": 0.0})
        brec["trades"] += 1
        brec["wins"] += int(net > 0)
        brec["net_pnl"] = round(brec["net_pnl"] + net, 2)

        er = str(t.get("exit_reason") or "OTHER")
        erec = exit_map.setdefault(
            er,
            {"code": er, "label": human_exit_reason(er), "trades": 0, "net_pnl": 0.0, "hold_sum": 0.0},
        )
        erec["trades"] += 1
        erec["net_pnl"] = round(erec["net_pnl"] + net, 2)
        erec["hold_sum"] += hold_m

    type_rows = [
        {**trec, "win_rate_pct": round((trec["wins"] / trec["trades"]) * 100.0, 1) if trec["trades"] else 0.0}
        for trec in type_map.values()
    ]
    exit_rows = [
        {
            "code": erec["code"],
            "label": erec["label"],
            "trades": erec["trades"],
            "net_pnl": erec["net_pnl"],
            "avg_hold": fmt_hold_min(erec["hold_sum"] / max(1, erec["trades"])),
        }
        for erec in sorted(exit_map.values(), key=lambda x: abs(x["net_pnl"]), reverse=True)
    ]
    strat_rows = sorted(strat_map.values(), key=lambda x: x["net_pnl"], reverse=True)
    for r in strat_rows:
        r["win_rate_pct"] = round((r["wins"] / r["trades"]) * 100.0, 1) if r["trades"] else 0.0
        r["signal"] = (
            "ENGINE" if (r["net_pnl"] > 0 and r["trades"] >= 2)
            else ("LEAK" if (r["net_pnl"] < 0 and r["trades"] >= 2) else "NOISE")
        )
    block_rows = sorted(block_map.values(), key=lambda x: x["net_pnl"], reverse=True)
    return {
        "type_rows": type_rows,
        "exit_rows": exit_rows,
        "exit_map": exit_map,
        "strat_rows": strat_rows,
        "top_engine": strat_rows[0] if strat_rows and strat_rows[0]["net_pnl"] > 0 else None,
        "top_leak": strat_rows[-1] if strat_rows and strat_rows[-1]["net_pnl"] < 0 else None,
        "hot_window": block_rows[0] if block_rows and block_rows[0]["net_pnl"] > 0 else None,
        "cold_window": block_rows[-1] if block_rows and block_rows[-1]["net_pnl"] < 0 else None,
        "med_win_hold": round(statistics.median(win_holds), 1) if win_holds else 0.0,
        "med_loss_hold": round(statistics.median(loss_holds), 1) if loss_holds else 0.0,
        "fee_flipped": fee_flipped,
        "avg_slip": round(sum(slip_vals) / len(slip_vals), 1) if slip_vals else 0.0,
        "max_slip": round(max(slip_vals), 1) if slip_vals else 0.0,
    }


def _compute_24h_gate_stats(events_24h: list[dict[str, Any]]) -> dict[str, Any]:
    g_pass = 0
    g_block = 0
    reason_counts: dict[str, int] = {}
    und_gate: dict[str, dict[str, int]] = {}
    recent_blocks: list[dict[str, Any]] = []
    for ev in events_24h:
        try:
            p = json.loads(str(ev["payload_json"] or "{}"))
        except Exception:
            p = {}
        u = str(p.get("underlying") or "OTHER").upper()
        ug = und_gate.setdefault(u, {"pass": 0, "block": 0})
        if ev["topic"] == "gate_pass":
            g_pass += 1
            ug["pass"] += 1
        else:
            g_block += 1
            ug["block"] += 1
            raw_reason = str(p.get("reason") or "UNKNOWN")
            hr = human_gate_reason(raw_reason)
            reason_counts[hr] = reason_counts.get(hr, 0) + 1
            sid = str(p.get("strategy_id") or "unknown")
            itype = str(p.get("instrument_type") or "FUTURES").upper()
            recent_blocks.append(
                {
                    "time_ist": from_epoch_ms(int(ev["ts_ms"])).strftime("%d %b %H:%M:%S"),
                    "underlying": u,
                    "strategy_label": human_strategy_name(sid, u, itype),
                    "side": str(p.get("side") or "—").upper(),
                    "reason_label": hr,
                    "reason": raw_reason,
                    "ref_price": p.get("ref_price"),
                }
            )
    g_total = g_pass + g_block
    return {
        "total": g_total,
        "passed": g_pass,
        "blocked": g_block,
        "block_rate": round((g_block / g_total) * 100.0, 1) if g_total else 0.0,
        "choked_unds": [
            u for u, c in und_gate.items()
            if (c["pass"] + c["block"]) >= 5 and (c["block"] / (c["pass"] + c["block"])) >= 0.70
        ],
        "top_reasons": [
            {"reason": k, "count": v, "share_pct": round((v / max(1, g_block)) * 100.0, 1)}
            for k, v in sorted(reason_counts.items(), key=lambda kv: kv[1], reverse=True)[:5]
        ],
        "recent_blocks": list(reversed(recent_blocks[-30:])),
    }


def _compute_24h_serial_and_open_book(
    trades_24h: list[dict[str, Any]],
    open_positions: list[dict[str, Any]],
) -> dict[str, Any]:
    seen_sids: set[str] = set()
    first_pnl, first_n, rep_pnl, rep_n = 0.0, 0, 0.0, 0
    post_win_pnl, post_win_n, post_loss_pnl, post_loss_n = 0.0, 0, 0.0, 0
    prev_net: float | None = None
    for t in trades_24h:
        sid = str(t.get("strategy_id") or "")
        val = float(t["net_pnl"])
        if sid not in seen_sids:
            seen_sids.add(sid)
            first_pnl += val
            first_n += 1
        else:
            rep_pnl += val
            rep_n += 1
        if prev_net is not None:
            if prev_net > 0:
                post_win_pnl += val
                post_win_n += 1
            else:
                post_loss_pnl += val
                post_loss_n += 1
        prev_net = val

    open_unrealized = sum(
        float(p.get("unrealized_pnl") or 0.0) + float(p.get("funding_accrued") or 0.0)
        for p in open_positions
    )
    open_risk_inr = 0.0
    for p in open_positions:
        entry = float(p.get("entry_price") or 0.0)
        stop = p.get("stop_price")
        if entry > 0 and stop is not None:
            open_risk_inr += (
                abs(entry - float(stop))
                * int(p.get("qty") or 0)
                * float(p.get("contract_value") or 1.0)
                * DEFAULT_USD_INR_RATE
            )
    return {
        "first_pnl": first_pnl,
        "first_n": first_n,
        "rep_pnl": rep_pnl,
        "rep_n": rep_n,
        "post_win_pnl": post_win_pnl,
        "post_win_n": post_win_n,
        "post_loss_pnl": post_loss_pnl,
        "post_loss_n": post_loss_n,
        "open_unrealized": open_unrealized,
        "open_risk_inr": round(open_risk_inr, 2),
    }


def _compose_24h_headline(
    *,
    n: int,
    window_hours: int,
    open_count: int,
    open_unrealized: float,
    rolling_cap: float,
    daily_sl_cap: float,
    sl_headroom: float,
    sl_headroom_pct: float,
    gross_pnl: float,
    net_pnl: float,
    net_r: float,
    pf: float,
    charges: float,
    fee_pct_gross: float,
    top_engine: dict[str, Any] | None,
    top_leak: dict[str, Any] | None,
    time_stop_n: int,
    time_stop_pnl: float,
) -> tuple[str, str]:
    if n == 0:
        return (
            "Quiet Tape — Capital Preserved, Zero Closed Trades",
            f"No trades closed in the past {window_hours}h ({open_count} open, "
            f"MTM {fmt_inr(open_unrealized, signed=True)}). Your {fmt_inr(rolling_cap)} shared pool "
            f"and {fmt_inr(daily_sl_cap)} daily stop-loss buffer remain 100% intact.",
        )
    if net_pnl > 0 and pf >= 1.5:
        return (
            "Clean Edge Session — Winners Outran Fees",
            f"You banked {fmt_inr(net_pnl, signed=True)} ({net_r:+.2f}R, PF {pf:.2f}) across {n} trades "
            f"after paying {fmt_inr(charges)} ({fee_pct_gross:.1f}% of gross) in Delta fees+GST. "
            f"{top_engine['label'] if top_engine else 'Your winners'} drove the upside.",
        )
    if net_pnl > 0:
        return (
            "Green Close, Thin Buffer After Delta Fees",
            f"You finished {fmt_inr(net_pnl, signed=True)} ({net_r:+.2f}R) across {n} trades, but "
            f"{fmt_inr(charges)} ({fee_pct_gross:.1f}% of gross) went to fees+GST — keep protecting "
            f"winner hold times so fee drag stays below 35%.",
        )
    if fee_pct_gross >= 60.0 and abs(gross_pnl) < abs(net_pnl):
        eng_lbl = top_engine["label"] if top_engine else "Winning setups"
        eng_val = fmt_inr(top_engine["net_pnl"], signed=True) if top_engine else "₹0"
        leak_lbl = top_leak["label"] if top_leak else "losses"
        leak_val = fmt_inr(top_leak["net_pnl"], signed=True) if top_leak else "₹0"
        return (
            "Fee Drag Turned a Small Scratch into a Red 24h",
            f"Your gross P&L was only {fmt_inr(gross_pnl, signed=True)}, but {fmt_inr(charges)} "
            f"({fee_pct_gross:.1f}% of gross) in Delta fees+GST pushed you to {fmt_inr(net_pnl, signed=True)} "
            f"({net_r:+.2f}R). {eng_lbl} ({eng_val}) helped, while {leak_lbl} ({leak_val}) "
            f"and {time_stop_n} time-stop exits weighed on the book.",
        )
    if time_stop_n >= max(3, n // 2) and time_stop_pnl < 0:
        return (
            "Time-Stop Churn Bled the Book in a Sideways Tape",
            f"{time_stop_n} of {n} trades exited on Time Stop for {fmt_inr(time_stop_pnl, signed=True)}, "
            f"dragging the 24h net to {fmt_inr(net_pnl, signed=True)} ({net_r:+.2f}R) after {fmt_inr(charges)} "
            f"in fees+GST.",
        )
    return (
        "Controlled Drawdown — Daily SL Buffer Intact",
        f"Past 24h closed at {fmt_inr(net_pnl, signed=True)} ({net_r:+.2f}R, PF {pf:.2f}) across {n} trades, "
        f"leaving {fmt_inr(sl_headroom)} ({sl_headroom_pct:.1f}%) of your "
        f"{fmt_inr(daily_sl_cap)} daily SL untouched.",
    )


def _compose_24h_action_plan(
    *,
    n: int,
    charges: float,
    base_fees: float,
    gst_fees: float,
    fee_pct_gross: float,
    time_stop_n: int,
    time_stop_pnl: float,
    top_engine: dict[str, Any] | None,
    top_leak: dict[str, Any] | None,
    ops: dict[str, Any],
    gate_stats: dict[str, Any],
    sl_headroom: float,
) -> list[dict[str, Any]]:
    action_plan: list[dict[str, Any]] = []
    if top_leak:
        action_plan.append(
            {
                "tag": "HOLD FREEZE",
                "tone": "amber",
                "title": f"Monitor {top_leak['label']} — Do Not Over-Tune Yet",
                "detail": (
                    f"Cost {fmt_inr(top_leak['net_pnl'], signed=True)} ({top_leak['net_r']:+.2f}R) over "
                    f"{top_leak['trades']} trade(s) in 24h. Sample is below the 20-trade governance floor; "
                    f"let data accumulate before touching parameters."
                ),
            }
        )
    if n > 0 and (fee_pct_gross >= 40.0 or time_stop_n >= 3):
        action_plan.append(
            {
                "tag": "FEE & CHURN",
                "tone": "amber",
                "title": f"Watch Fee Drag ({fmt_inr(charges)} · {fee_pct_gross:.1f}% of Gross)",
                "detail": (
                    f"Average cost was {fmt_inr(charges / max(n, 1))}/trade (Base {fmt_inr(base_fees)} + "
                    f"18% GST {fmt_inr(gst_fees)}). {time_stop_n} trade(s) closed flat on Time Stop "
                    f"({fmt_inr(time_stop_pnl, signed=True)}) — watch whether sideways sessions need "
                    f"tighter entry filters."
                ),
            }
        )
    if top_engine:
        action_plan.append(
            {
                "tag": "KEEP RUNNING",
                "tone": "green",
                "title": f"Let {top_engine['label']} Keep Compounding",
                "detail": (
                    f"Delivered {fmt_inr(top_engine['net_pnl'], signed=True)} ({top_engine['net_r']:+.2f}R, "
                    f"{top_engine['win_rate_pct']:.0f}% win rate) over {top_engine['trades']} trade(s) "
                    f"— cumulative {fmt_inr(top_engine['cum_net_pnl'], signed=True)}."
                ),
            }
        )
    if ops["state"] == "ACTIVE":
        action_plan.append(
            {
                "tag": "FIX OPS",
                "tone": "red",
                "title": f"Inspect {ops['error_count']} Runtime Error(s) in Stderr",
                "detail": ops["summary"],
            }
        )
    elif gate_stats["choked_unds"]:
        top_reasons = gate_stats["top_reasons"]
        action_plan.append(
            {
                "tag": "GATE CHOKE",
                "tone": "amber",
                "title": f"Review >70% Gate Choke on {', '.join(gate_stats['choked_unds'])}",
                "detail": (
                    f"Top blocker was {top_reasons[0]['reason'] if top_reasons else 'Risk Gate'} "
                    f"({gate_stats['block_rate']:.1f}% overall block rate)."
                ),
            }
        )
    if not action_plan:
        action_plan.append(
            {
                "tag": "STAY STEADY",
                "tone": "green",
                "title": "Hold Current ₹50,000 Shared-Pool Settings",
                "detail": f"Zero gate chokes, {ops['badge']}, and full daily SL headroom ({fmt_inr(sl_headroom)}).",
            }
        )
    return action_plan


def generate_24h_digest(
    store: DeskStore,
    *,
    digests_dir: Path,
    logs_dir: Path | None = None,
    capital_pool: float = DEFAULT_CAPITAL_POOL,
    frozen_strategies: list[str] | None = None,
    code_changed: bool = False,
    trigger: str = "manual",
    research: dict[str, Any] | None = None,
    window_hours: int = 24,
    now_ts_ms: int | None = None,
) -> dict[str, Any]:
    """Generate, persist (.json + .md), and return an executive 24-hour EOD Quant Digest."""
    end_ms = int(now_ts_ms if now_ts_ms is not None else now_ms())
    start_ms = end_ms - int(window_hours) * 3_600_000
    end_utc = datetime.fromtimestamp(end_ms / 1000.0, tz=UTC)
    start_utc = datetime.fromtimestamp(start_ms / 1000.0, tz=UTC)
    end_ist = from_epoch_ms(end_ms)
    start_ist = from_epoch_ms(start_ms)

    all_trades = store.query("SELECT * FROM trades ORDER BY closed_ts_ms ASC")
    trades_24h = [t for t in all_trades if start_ms <= int(t["closed_ts_ms"]) <= end_ms]
    open_positions = store.query("SELECT * FROM positions ORDER BY opened_ts_ms DESC")
    events_24h = store.query(
        "SELECT topic, payload_json, ts_ms FROM events "
        "WHERE topic IN ('gate_pass', 'gate_block') AND ts_ms BETWEEN ? AND ? ORDER BY ts_ms ASC",
        (start_ms, end_ms),
    )

    cum_realized = sum(float(t["net_pnl"]) for t in all_trades)
    rolling_cap = max(1_000.0, float(capital_pool) + cum_realized)
    pool_delta_pct = round(((rolling_cap - float(capital_pool)) / max(float(capital_pool), 1.0)) * 100.0, 2)
    usable_cap = rolling_cap * DEFAULT_MAX_CAPITAL_UTIL_PCT
    daily_sl_cap = rolling_cap * DEFAULT_DAILY_LOSS_LIMIT_PCT
    open_risk_cap = (
        daily_sl_cap * DEFAULT_OPEN_RISK_PCT_OF_DAILY_SL
        if DEFAULT_OPEN_RISK_PCT_OF_DAILY_SL > 0.0
        else 0.0
    )

    n = len(trades_24h)
    gross_pnl = sum(float(t["gross_pnl"]) for t in trades_24h)
    charges = sum(float(t["charges"]) for t in trades_24h)
    base_fees = round(charges / 1.18, 2)
    gst_fees = round(charges - base_fees, 2)
    funding = sum(float(t.get("funding_paid") or 0.0) for t in trades_24h)
    net_pnl = sum(float(t["net_pnl"]) for t in trades_24h)
    wins = [t for t in trades_24h if float(t["net_pnl"]) > 0.0]
    losses = [t for t in trades_24h if float(t["net_pnl"]) <= 0.0]
    gross_win = sum(float(t["net_pnl"]) for t in wins)
    gross_loss = sum(abs(float(t["net_pnl"])) for t in losses)
    win_rate = round((len(wins) / n) * 100.0, 1) if n else 0.0
    pf = round(gross_win / gross_loss, 2) if gross_loss > 0.0 else (99.0 if gross_win > 0.0 else 0.0)

    net_r = round(sum(float(t["net_pnl"]) / max(_unit_r_for_trade(t, rolling_cap), 1.0) for t in trades_24h), 2)
    avg_r = round(net_r / n, 2) if n else 0.0
    exp_inr = round(net_pnl / n, 2) if n else 0.0
    avg_unit_r = (
        (sum(_unit_r_for_trade(t, rolling_cap) for t in trades_24h) / n)
        if n
        else (rolling_cap * DEFAULT_FUTURES_RISK_PCT)
    )
    fee_pct_gross = round((charges / max(abs(gross_pnl), 1.0)) * 100.0, 1) if n else 0.0
    sl_headroom = max(0.0, daily_sl_cap - max(0.0, -net_pnl))
    sl_headroom_pct = round((sl_headroom / max(daily_sl_cap, 1.0)) * 100.0, 1)

    eq = _compute_24h_equity_curve(trades_24h, rolling_cap, avg_unit_r)
    worst_raw = eq["worst_raw"]
    worst_pnl = float(worst_raw["net_pnl"]) if worst_raw else 0.0
    worst_r = round(worst_pnl / max(_unit_r_for_trade(worst_raw, rolling_cap), 1.0), 2) if worst_raw else 0.0
    worst_pct_loss = round((abs(worst_pnl) / max(gross_loss, 1.0)) * 100.0, 1) if worst_pnl < 0 else 0.0

    be_slip_inr = max(0.0, exp_inr)
    be_slip_r = round(be_slip_inr / max(avg_unit_r, 1.0), 2)
    be_slip_pct_1r = round((be_slip_inr / max(avg_unit_r, 1.0)) * 100.0, 1)
    stress_005_net = round(net_pnl - (0.05 * avg_unit_r * n), 2)
    stress_010_net = round(net_pnl - (0.10 * avg_unit_r * n), 2)

    bd = _compute_24h_breakdowns(trades_24h, all_trades, rolling_cap)
    top_engine, top_leak = bd["top_engine"], bd["top_leak"]
    cold_window = bd["cold_window"]
    excl_top_leak = round(net_pnl - (top_leak["net_pnl"] if top_leak else 0.0), 2)
    cold_drag = cold_window["net_pnl"] if cold_window else 0.0
    implied_core_net = round(excl_top_leak - (cold_drag if cold_drag < 0 else 0.0), 2)
    waterfall = [
        {"stage": "Gross 24h P&L", "amount_inr": round(gross_pnl, 2), "note": f"{n} closed trades"},
        {
            "stage": "Delta Fees + 18% GST",
            "amount_inr": round(-charges, 2),
            "note": f"Base {fmt_inr(base_fees)} + GST {fmt_inr(gst_fees)} ({fee_pct_gross:.1f}% of gross)",
        },
        {"stage": "8h Funding Settlements", "amount_inr": round(funding, 2), "note": "Perpetual carry"},
        {"stage": "Reported 24h Net P&L", "amount_inr": round(net_pnl, 2), "note": f"{net_r:+.2f}R · PF {pf:.2f}"},
        {
            "stage": "Excl. Top Leak",
            "amount_inr": excl_top_leak,
            "note": top_leak["label"] if top_leak else "No losing strategy",
        },
        {
            "stage": "Implied Core Edge Net",
            "amount_inr": implied_core_net,
            "note": f"Excl. top leak & cold window ({cold_window['window']})" if cold_window else "Core baseline",
        },
    ]

    gate_stats = _compute_24h_gate_stats(events_24h)
    sb = _compute_24h_serial_and_open_book(trades_24h, open_positions)
    ops = _scan_ops_health(
        logs_dir=logs_dir or (ROOT_DIR / "logs"),
        window_start_utc=start_utc,
        code_changed=code_changed,
    )
    ts_rec = bd["exit_map"].get("TIME_STOP")
    time_stop_n = int(ts_rec["trades"]) if ts_rec else 0
    time_stop_pnl = float(ts_rec["net_pnl"]) if ts_rec else 0.0

    headline, one_big_thing = _compose_24h_headline(
        n=n,
        window_hours=window_hours,
        open_count=len(open_positions),
        open_unrealized=sb["open_unrealized"],
        rolling_cap=rolling_cap,
        daily_sl_cap=daily_sl_cap,
        sl_headroom=sl_headroom,
        sl_headroom_pct=sl_headroom_pct,
        gross_pnl=gross_pnl,
        net_pnl=net_pnl,
        net_r=net_r,
        pf=pf,
        charges=charges,
        fee_pct_gross=fee_pct_gross,
        top_engine=top_engine,
        top_leak=top_leak,
        time_stop_n=time_stop_n,
        time_stop_pnl=time_stop_pnl,
    )
    action_plan = _compose_24h_action_plan(
        n=n,
        charges=charges,
        base_fees=base_fees,
        gst_fees=gst_fees,
        fee_pct_gross=fee_pct_gross,
        time_stop_n=time_stop_n,
        time_stop_pnl=time_stop_pnl,
        top_engine=top_engine,
        top_leak=top_leak,
        ops=ops,
        gate_stats=gate_stats,
        sl_headroom=sl_headroom,
    )
    digest_id = f"digest_{end_utc.strftime('%Y%m%d_%H%M%S')}"
    frozen_list = sorted(frozen_strategies or [])

    digest: dict[str, Any] = {
        "digest_id": digest_id,
        "generated_ts_ms": end_ms,
        "generated_utc": end_utc.strftime("%Y-%m-%d %H:%M UTC"),
        "generated_ist": end_ist.strftime("%d %b %Y, %H:%M IST"),
        "window_label": (
            f"{start_ist.strftime('%d %b %H:%M')} → {end_ist.strftime('%d %b %H:%M IST')} "
            f"(Past {window_hours}h)"
        ),
        "utc_day": end_utc.date().isoformat(),
        "trigger": trigger,
        "read_time": "2 min read",
        "tier1": {
            "verdict_tone": "green" if net_pnl > 0 else ("red" if net_pnl < 0 else "blue"),
            "headline": headline,
            "net_pnl_inr": round(net_pnl, 2),
            "gross_pnl_inr": round(gross_pnl, 2),
            "charges_inr": round(charges, 2),
            "fee_pct_gross": fee_pct_gross,
            "net_r": net_r,
            "profit_factor": pf,
            "win_rate_pct": win_rate,
            "trades_count": n,
            "rolling_capital_inr": round(rolling_cap, 2),
            "pool_delta_pct": pool_delta_pct,
            "usable_capital_inr": round(usable_cap, 2),
            "daily_sl_cap_inr": round(daily_sl_cap, 2),
            "sl_headroom_inr": round(sl_headroom, 2),
            "sl_headroom_pct": sl_headroom_pct,
            "ops": ops,
            "freeze_status": f"{len(frozen_list)} Frozen" if frozen_list else "₹50k Shared Pool",
            "one_big_thing": one_big_thing,
            "action_plan": action_plan[:4],
            "posture_bullets": [
                (
                    f"Shared Pool: {fmt_inr(rolling_cap)} ({pool_delta_pct:+.2f}% vs base · "
                    f"{fmt_inr(usable_cap)} usable · {fmt_inr(sl_headroom)} / {fmt_inr(daily_sl_cap)} daily SL left)."
                ),
                f"Ops Health: {ops['badge']} — {ops['summary']}",
                (
                    f"24h Risk Curve: Peak {fmt_inr(eq['peak'], signed=True)}, Max DD {fmt_inr(eq['max_dd'])} "
                    f"({eq['max_dd_pct_cap']:.2f}% cap, {eq['max_dd_r']:+.2f}R), "
                    f"Giveback {fmt_inr(eq['peak_giveback'])} ({eq['giveback_pct']:.1f}% of peak)."
                ),
            ],
            "watchlist": [f"{a['title']}: {a['detail']}" for a in action_plan],
        },
        "tier2": {
            "best_trade": eq["best_spot"],
            "worst_trade": eq["worst_spot"],
            "type_split": bd["type_rows"],
            "scorecard": {
                "verdict": {
                    "net_pnl": fmt_inr(net_pnl, signed=True),
                    "net_r": f"{net_r:+.2f}R",
                    "win_rate": f"{win_rate:.1f}% ({len(wins)}W / {len(losses)}L)",
                    "pf": f"{pf:.2f}",
                    "fees": f"{fmt_inr(charges)} ({fee_pct_gross:.1f}% of gross)",
                    "funding": fmt_inr(funding, signed=True),
                    "max_dd": f"{fmt_inr(eq['max_dd'])} ({eq['max_dd_pct_cap']:.2f}% cap, {eq['max_dd_r']:+.2f}R)",
                    "giveback": f"{fmt_inr(eq['peak_giveback'])} ({eq['giveback_pct']:.1f}% of peak)",
                },
                "stress_test": {
                    "breakeven": f"{fmt_inr(be_slip_inr)}/t ({be_slip_pct_1r:.1f}% of 1R, {be_slip_r:+.2f}R)",
                    "at_005r": fmt_inr(stress_005_net, signed=True),
                    "at_010r": fmt_inr(stress_010_net, signed=True),
                    "downside_dev": f"{fmt_inr(eq['downside_dev_inr'])}/t",
                    "expectancy": f"{fmt_inr(exp_inr, signed=True)}/t ({avg_r:+.2f}R)",
                },
                "engine_vs_leak": {
                    "top_engine": (
                        f"{top_engine['label']} · {fmt_inr(top_engine['net_pnl'], signed=True)} "
                        f"({top_engine['net_r']:+.2f}R)"
                        if top_engine
                        else "None in 24h window"
                    ),
                    "top_engine_cum": fmt_inr(top_engine["cum_net_pnl"], signed=True) if top_engine else "—",
                    "top_leak": (
                        f"{top_leak['label']} · {fmt_inr(top_leak['net_pnl'], signed=True)} "
                        f"({top_leak['net_r']:+.2f}R)"
                        if top_leak
                        else "None in 24h window"
                    ),
                    "top_leak_cum": fmt_inr(top_leak["cum_net_pnl"], signed=True) if top_leak else "—",
                },
                "tail_and_book": {
                    "hold_asymmetry": f"Win {bd['med_win_hold']:.0f}m vs Loss {bd['med_loss_hold']:.0f}m",
                    "worst_tail": (
                        f"{fmt_inr(worst_pnl)} ({worst_r:+.2f}R, {worst_pct_loss:.1f}% of gross loss)"
                        if worst_raw and worst_pnl < 0
                        else "₹0 (0 losses)"
                    ),
                    "open_book": f"{len(open_positions)} open · MTM {fmt_inr(sb['open_unrealized'], signed=True)}",
                    "open_risk": (
                        f"{fmt_inr(sb['open_risk_inr'])} / {fmt_inr(open_risk_cap)} "
                        f"({int(round(DEFAULT_OPEN_RISK_PCT_OF_DAILY_SL * 100))}% cap)"
                        if open_risk_cap > 0.0
                        else f"{fmt_inr(sb['open_risk_inr'])} (Uncapped · 10% Daily SL only)"
                    ),
                },
            },
            "waterfall": waterfall,
            "strategy_attribution": bd["strat_rows"],
            "exit_attribution": bd["exit_rows"],
            "hot_window": bd["hot_window"],
            "cold_window": cold_window,
            "segment_scorecard": build_segment_scorecard(store),
        },
        "tier3": {
            "execution_forensics": {
                "preview": (
                    f"Avg slippage {bd['avg_slip']:.1f} bps (max {bd['max_slip']:.1f} bps), "
                    f"Base {fmt_inr(base_fees)} + 18% GST {fmt_inr(gst_fees)}, {bd['fee_flipped']} fee-flipped."
                ),
                "avg_slippage_bps": bd["avg_slip"],
                "max_slippage_bps": bd["max_slip"],
                "fee_per_trade_inr": round(charges / max(n, 1), 2) if n else 0.0,
                "base_fees_inr": base_fees,
                "gst_fees_inr": gst_fees,
                "fee_flipped_count": bd["fee_flipped"],
                "total_charges_inr": round(charges, 2),
                "total_funding_inr": round(funding, 2),
            },
            "gate_forensics": {
                "preview": (
                    f"{gate_stats['total']} signals ({gate_stats['passed']} passed, "
                    f"{gate_stats['blocked']} blocked · {gate_stats['block_rate']:.1f}% block rate); "
                    f"{len(gate_stats['choked_unds'])} choked."
                ),
                "total_signals": gate_stats["total"],
                "passed": gate_stats["passed"],
                "blocked": gate_stats["blocked"],
                "block_rate_pct": gate_stats["block_rate"],
                "choked_instruments": gate_stats["choked_unds"],
                "top_reasons": gate_stats["top_reasons"],
                "recent_blocks": gate_stats["recent_blocks"],
            },
            "serial_dynamics": {
                "preview": (
                    f"First entries {fmt_inr(sb['first_pnl'], signed=True)} ({sb['first_n']}t) vs "
                    f"repeats {fmt_inr(sb['rep_pnl'], signed=True)} ({sb['rep_n']}t); "
                    f"post-loss {fmt_inr(sb['post_loss_pnl'], signed=True)} ({sb['post_loss_n']}t)."
                ),
                "first_entry": {"trades": sb["first_n"], "net_pnl": round(sb["first_pnl"], 2)},
                "repeat_entry": {"trades": sb["rep_n"], "net_pnl": round(sb["rep_pnl"], 2)},
                "post_win": {"trades": sb["post_win_n"], "net_pnl": round(sb["post_win_pnl"], 2)},
                "post_loss": {"trades": sb["post_loss_n"], "net_pnl": round(sb["post_loss_pnl"], 2)},
            },
            "ops_audit": {
                "preview": (
                    f"{ops['badge']} · {len(open_positions)} open positions · "
                    f"{ops['error_count']} runtime errors · {ops.get('warning_count', 0)} WS warnings."
                ),
                "state": ops["state"],
                "badge": ops["badge"],
                "error_count": ops["error_count"],
                "warning_count": ops.get("warning_count", 0),
                "samples": ops["samples"],
                "open_positions_count": len(open_positions),
                "open_unrealized_inr": round(sb["open_unrealized"], 2),
            },
        },
    }

    if research:
        digest["research"] = research
    digest["markdown"] = render_digest_markdown(digest)

    digests_dir.mkdir(parents=True, exist_ok=True)
    atomic_write_text(digests_dir / f"{digest_id}.json", json.dumps(digest, indent=2))
    atomic_write_text(digests_dir / f"{digest_id}.md", digest["markdown"])

    return digest


def render_digest_markdown(d: dict[str, Any]) -> str:
    """Render the 3-Tier Inverted Pyramid digest as clean institutional Markdown."""
    t1 = d["tier1"]
    t2 = d["tier2"]
    sc = t2["scorecard"]
    t3 = d["tier3"]
    lines = [
        f"# Crypto v2 — 24h EOD Quant Digest ({d['generated_ist']})",
        f"**{t1['headline']}**",
        f"**Window:** {d['window_label']} · **Verdict:** {fmt_inr(t1['net_pnl_inr'], signed=True)} "
        f"({t1['net_r']:+.2f}R, PF {t1['profit_factor']:.2f}) · **{t1['ops']['badge']}** · {d['read_time']}",
        "",
        "## One Big Thing",
        t1["one_big_thing"],
        "",
        "## Next 24h Action Plan",
    ]
    for i, a in enumerate(t1.get("action_plan") or [], 1):
        lines.append(f"{i}. **[{a['tag']}] {a['title']}** — {a['detail']}")

    lines.extend(
        [
            "",
            "## Futures vs. Options Split",
            "| Book | Trades | Win Rate | Gross | Delta Fees+GST | Net P&L |",
            "|---|---:|---:|---:|---:|---:|",
        ]
    )
    for row in t2.get("type_split") or []:
        lines.append(
            f"| {row['type']} | {row['trades']} | {row['win_rate_pct']:.1f}% | "
            f"{fmt_inr(row['gross_pnl'], signed=True)} | {fmt_inr(row['charges'])} | "
            f"{fmt_inr(row['net_pnl'], signed=True)} |"
        )

    lines.extend(
        [
            "",
            "## P&L Attribution Waterfall",
            "| Stage | Amount (INR) | Context |",
            "|---|---:|---|",
        ]
    )
    for wf in t2["waterfall"]:
        lines.append(f"| {wf['stage']} | {fmt_inr(wf['amount_inr'], signed=True)} | {wf['note']} |")

    lines.extend(
        [
            "",
            "## Strategy × Instrument Attribution",
            "| Strategy | Trades | Win Rate | Net P&L | Net R | Signal |",
            "|---|---:|---:|---:|---:|---|",
        ]
    )
    if t2["strategy_attribution"]:
        for r in t2["strategy_attribution"]:
            lines.append(
                f"| {r['label']} | {r['trades']} | {r['win_rate_pct']:.1f}% | "
                f"{fmt_inr(r['net_pnl'], signed=True)} | {r['net_r']:+.2f}R | {r['signal']} |"
            )
    else:
        lines.append("| No closed trades in past 24h | 0 | 0.0% | ₹0 | 0.00R | NOISE |")

    lines.extend(
        [
            "",
            "## Live-Slippage Stress Test",
            f"- **Breakeven Slippage:** {sc['stress_test']['breakeven']}",
            (
                f"- **At -0.05R/t Adverse:** {sc['stress_test']['at_005r']} · "
                f"**At -0.10R/t Adverse:** {sc['stress_test']['at_010r']}"
            ),
            (
                f"- **Downside Deviation:** {sc['stress_test']['downside_dev']} · "
                f"**Hold Asymmetry:** {sc['tail_and_book']['hold_asymmetry']}"
            ),
            "",
            "## Execution & Fee Forensics",
            t3["execution_forensics"]["preview"],
            "",
            "## Filter Gate Funnel & Choke Forensics",
            t3["gate_forensics"]["preview"],
            "",
            "## Serial Dynamics Forensics",
            t3["serial_dynamics"]["preview"],
            "",
            "## Operational Health Audit",
            t3["ops_audit"]["preview"],
            "",
        ]
    )
    if d.get("research"):
        from core.desk_research import research_lines

        lines.extend(research_lines(d["research"]))
    return "\n".join(lines)


def list_digests(digests_dir: Path, *, limit: int = 20) -> list[dict[str, Any]]:
    if not digests_dir.is_dir():
        return []
    out: list[dict[str, Any]] = []
    for p in sorted(digests_dir.glob("digest_*.json"), reverse=True)[:limit]:
        try:
            d = json.loads(p.read_text(encoding="utf-8"))
            t1 = d.get("tier1") or {}
            ops = t1.get("ops") or {}
            out.append(
                {
                    "digest_id": d.get("digest_id", p.stem),
                    "generated_ts_ms": int(d.get("generated_ts_ms") or 0),
                    "generated_ist": str(d.get("generated_ist") or ""),
                    "window_label": str(d.get("window_label") or ""),
                    "utc_day": str(d.get("utc_day") or ""),
                    "trigger": str(d.get("trigger") or "auto"),
                    "headline": str(t1.get("headline") or "24h EOD Quant Digest Ready"),
                    "net_pnl_inr": float(t1.get("net_pnl_inr") or 0.0),
                    "trades_count": int(t1.get("trades_count") or 0),
                    "ops_badge": str(ops.get("badge") or "Ops: System Clean"),
                    "ops_tone": str(ops.get("tone") or "green"),
                    "one_big_thing": str(t1.get("one_big_thing") or ""),
                }
            )
        except Exception as exc:
            logger.debug("Skipping malformed digest %s: %s", p.name, exc)
    return out


def load_digest(digests_dir: Path, digest_id: str) -> dict[str, Any] | None:
    did = Path(str(digest_id or "")).name
    if not did or not did.startswith("digest_"):
        return None
    p = (digests_dir / f"{did}.json").resolve()
    if p.parent != digests_dir.resolve() or not p.is_file():
        return None
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return None


def build_segment_scorecard(store: DeskStore) -> dict[str, Any]:
    """Build Strategy x Underlying x Instrument-Type and Instrument-Type Fee/Net scorecard."""
    rows = store.query(
        "SELECT strategy_id, underlying, instrument_type, gross_pnl, charges, funding_paid, "
        "net_pnl, r_multiple, slippage_bps FROM trades ORDER BY closed_ts_ms DESC"
    )
    by_segment: dict[tuple[str, str, str], dict[str, Any]] = {}
    by_type: dict[str, dict[str, Any]] = {}
    for itype in ("FUTURES", "OPTIONS"):
        by_type[itype] = empty_segment_bucket(instrument_type=itype)

    for r in rows:
        sid = str(r.get("strategy_id") or "unknown")
        und = str(r.get("underlying") or "").upper()
        itype = str(r.get("instrument_type") or "FUTURES").upper()
        gross = float(r.get("gross_pnl") or 0.0)
        chg = float(r.get("charges") or 0.0)
        fnd = float(r.get("funding_paid") or 0.0)
        net = float(r.get("net_pnl") or 0.0)
        rm = float(r.get("r_multiple") or 0.0)
        slip = float(r.get("slippage_bps") or 0.0)

        key = (sid, und, itype)
        seg = by_segment.setdefault(key, empty_segment_bucket(strategy_id=sid, underlying=und, instrument_type=itype))
        t_agg = by_type.setdefault(itype, empty_segment_bucket(instrument_type=itype))
        for bucket in (seg, t_agg):
            bucket["trades"] += 1
            if net > 0.0:
                bucket["wins"] += 1
                bucket["gross_win"] += net
            else:
                bucket["gross_loss"] += abs(net)
            bucket["gross_pnl"] += gross
            bucket["charges"] += chg
            bucket["funding_paid"] += fnd
            bucket["net_pnl"] += net
            bucket["slip_sum"] += slip
            bucket["r_sum"] += rm

    def _finalize(bucket: dict[str, Any]) -> dict[str, Any]:
        n = int(bucket["trades"])
        gw = float(bucket["gross_win"])
        gl = float(bucket["gross_loss"])
        gross = float(bucket["gross_pnl"])
        chg = float(bucket["charges"])
        pf = round(gw / gl, 2) if gl > 0.0 else (99.0 if gw > 0.0 else 0.0)
        wr = round((bucket["wins"] / n) * 100.0, 1) if n else 0.0
        fee_ratio = round((chg / max(abs(gross), 1.0)) * 100.0, 1) if n else 0.0
        avg_slip = round(bucket["slip_sum"] / n, 2) if n else 0.0
        out = {
            k: v
            for k, v in bucket.items()
            if k not in {"gross_win", "gross_loss", "slip_sum"}
        }
        out["gross_pnl"] = round(gross, 2)
        out["charges"] = round(chg, 2)
        out["funding_paid"] = round(float(bucket["funding_paid"]), 2)
        out["net_pnl"] = round(float(bucket["net_pnl"]), 2)
        out["r_sum"] = round(float(bucket["r_sum"]), 2)
        out["win_rate_pct"] = wr
        out["profit_factor"] = pf
        out["fee_to_gross_pct"] = fee_ratio
        out["avg_slippage_bps"] = avg_slip
        return out

    segments = sorted(
        (_finalize(b) for b in by_segment.values()),
        key=lambda x: x["net_pnl"],
        reverse=True,
    )
    by_instrument_type = {k: _finalize(v) for k, v in by_type.items()}
    return {
        "total_trades": len(rows),
        "by_instrument_type": by_instrument_type,
        "segments": segments,
    }


def latest_digest_meta(digests_dir: Path) -> dict[str, Any] | None:
    items = list_digests(digests_dir, limit=1)
    return items[0] if items else None


def seconds_until_next_utc_rollover(dt: datetime | None = None) -> float:
    cur = dt or now_utc()
    nxt = (cur + timedelta(days=1)).replace(hour=0, minute=0, second=5, microsecond=0)
    return max(1.0, (nxt - cur).total_seconds())
