"""Layer 1: 25-Trade Statistical Quant Decision & Shadow A/B Promotion Engine.

Aggregates partial exits (``:partial`` / ``PARTIAL_TP``) with final exits into a single
completed position outcome so win rate, expectancy, and profit factor are never inflated
by partial leg splitting. Enforces a 25-completed-position statistical screening floor
before issuing ``KEEP_SCALE``, ``PROMOTE_SHADOW``, ``FINETUNE``, or ``KILL`` verdicts.
"""

from __future__ import annotations

import time
from typing import Any

MIN_SAMPLE_TRADES: int = 25


def _qd_base_position_id(trade: dict[str, Any]) -> str:
    raw = str(trade.get("position_id") or "").strip()
    if raw.endswith(":partial"):
        return raw[: -len(":partial")]
    if raw:
        return raw
    return str(trade.get("trade_id") or "")


def _qd_is_partial_leg(trade: dict[str, Any]) -> bool:
    raw_pid = str(trade.get("position_id") or "")
    reason = str(trade.get("exit_reason") or "").upper()
    return raw_pid.endswith(":partial") or reason in {"PARTIAL_TP", "PARTIAL_TP1"}


def position_outcomes(fills: list[dict[str, Any]]) -> dict[str, float]:
    """Index lifetime net by final fill. Keep cash settlement on each fill's UTC date."""
    sums: dict[str, float] = {}
    final: dict[str, str] = {}
    for fill in fills:
        pid = _qd_base_position_id(fill)
        sums[pid] = sums.get(pid, 0.0) + float(fill["net_pnl"])
        if not _qd_is_partial_leg(fill):
            final[pid] = str(fill["trade_id"])
    return {tid: round(sums[pid], 4) for pid, tid in final.items()}


def _group_completed_positions(trades: list[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[str, dict[str, Any]] = {}
    completed_keys: set[str] = set()
    for fill in trades:
        base_pid = _qd_base_position_id(fill)
        is_partial = _qd_is_partial_leg(fill)
        if not is_partial:
            completed_keys.add(base_pid)
        prev = grouped.get(base_pid)
        if prev is None:
            grouped[base_pid] = {
                "position_id": base_pid,
                "net_pnl": float(fill.get("net_pnl") or 0.0),
                "gross_pnl": float(fill.get("gross_pnl") or 0.0),
                "charges": float(fill.get("charges") or 0.0),
                "funding_paid": float(fill.get("funding_paid") or 0.0),
                "opened_ts_ms": int(fill.get("opened_ts_ms") or 0),
                "closed_ts_ms": int(fill.get("closed_ts_ms") or 0),
                "exit_reason": str(fill.get("exit_reason") or ""),
            }
        else:
            prev["net_pnl"] += float(fill.get("net_pnl") or 0.0)
            prev["gross_pnl"] += float(fill.get("gross_pnl") or 0.0)
            prev["charges"] += float(fill.get("charges") or 0.0)
            prev["funding_paid"] += float(fill.get("funding_paid") or 0.0)
            if not is_partial:
                prev["closed_ts_ms"] = max(prev["closed_ts_ms"], int(fill.get("closed_ts_ms") or 0))
                prev["exit_reason"] = str(fill.get("exit_reason") or prev["exit_reason"])
    return sorted((grouped[k] for k in completed_keys if k in grouped), key=lambda row: row["closed_ts_ms"])


def compute_completed_position_metrics(trades: list[dict[str, Any]]) -> dict[str, Any]:
    """Aggregate partial + final fills per position_id and compute net-of-cost quant metrics."""
    ordered = _group_completed_positions(trades)
    count = len(ordered)
    wins = 0
    losses = 0
    gross_pnl = 0.0
    total_charges = 0.0
    total_funding = 0.0
    net_pnl = 0.0
    win_sum = 0.0
    loss_abs_sum = 0.0
    sl_count = 0
    hold_min_sum = 0.0

    equity = 0.0
    peak = 0.0
    max_dd = 0.0

    for row in ordered:
        np_val = float(row["net_pnl"])
        gp_val = float(row["gross_pnl"])
        ch_val = float(row["charges"])
        fn_val = float(row["funding_paid"])
        gross_pnl += gp_val
        total_charges += ch_val
        total_funding += fn_val
        net_pnl += np_val

        if np_val > 0.0:
            wins += 1
            win_sum += np_val
        elif np_val < 0.0:
            losses += 1
            loss_abs_sum += abs(np_val)

        er = str(row["exit_reason"]).upper()
        if er in {"STOP_LOSS", "DAILY_LOSS_LIMIT", "LIQUIDATION"}:
            sl_count += 1

        hold_min = max(0.0, (row["closed_ts_ms"] - row["opened_ts_ms"]) / 60_000.0)
        hold_min_sum += hold_min

        equity += np_val
        if equity > peak:
            peak = equity
        dd = equity - peak
        if dd < max_dd:
            max_dd = dd

    win_rate_pct = round((wins / count) * 100.0, 1) if count else 0.0
    expectancy_inr = round(net_pnl / count, 2) if count else 0.0
    avg_win_inr = round(win_sum / wins, 2) if wins else 0.0
    avg_loss_inr = round(loss_abs_sum / losses, 2) if losses else 0.0
    payoff_ratio = round(avg_win_inr / avg_loss_inr, 2) if avg_loss_inr > 0.0 else (3.0 if wins else 0.0)
    profit_factor = round(win_sum / loss_abs_sum, 2) if loss_abs_sum > 0.0 else (9.99 if win_sum > 0.0 else 0.0)
    abs_gross_total = win_sum + loss_abs_sum
    total_cost = total_charges + max(0.0, total_funding)
    fee_drag_pct = round((total_cost / abs_gross_total) * 100.0, 1) if abs_gross_total > 0.0 else 0.0
    sl_rate_pct = round((sl_count / count) * 100.0, 1) if count else 0.0
    avg_hold_min = round(hold_min_sum / count, 1) if count else 0.0

    return {
        "trades": count,
        "wins": wins,
        "losses": losses,
        "win_rate_pct": win_rate_pct,
        "gross_pnl_inr": round(gross_pnl, 2),
        "total_charges_inr": round(total_charges, 2),
        "total_funding_inr": round(total_funding, 2),
        "net_pnl_inr": round(net_pnl, 2),
        "expectancy_inr": expectancy_inr,
        "profit_factor": profit_factor,
        "payoff_ratio": payoff_ratio,
        "avg_win_inr": avg_win_inr,
        "avg_loss_inr": avg_loss_inr,
        "max_drawdown_inr": round(max_dd, 2),
        "fee_drag_pct": fee_drag_pct,
        "stop_loss_rate_pct": sl_rate_pct,
        "avg_hold_min": avg_hold_min,
    }


def _qd_build_prescriptions(params: dict[str, Any], metrics: dict[str, Any]) -> list[dict[str, Any]]:
    rx: list[dict[str, Any]] = []
    cur_cd = int(params.get("cooldown_bars") or 0)
    if float(metrics.get("fee_drag_pct") or 0.0) >= 35.0 and cur_cd < 8:
        rx.append(
            {
                "param": "cooldown_bars",
                "current": cur_cd,
                "recommended": min(8, cur_cd + 2),
                "rationale": f"Fee drag is {metrics['fee_drag_pct']}%. Test longer spacing after a completed exit.",
            }
        )
    return rx


def _index_trades_by_sid(trades: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {}
    for t in trades:
        sid = str(t.get("strategy_id") or "")
        if sid:
            out.setdefault(sid, []).append(t)
    return out


def _evaluate_ab_pair(
    m: dict[str, Any],
    parent_id: str,
    pm: dict[str, Any],
    sm: dict[str, Any],
    min_n: int,
) -> tuple[dict[str, Any], bool]:
    sid = str(m.get("strategy_id") or "")
    exp_delta = round(sm["expectancy_inr"] - pm["expectancy_inr"], 2)
    pf_delta = round(sm["profit_factor"] - pm["profit_factor"], 2)
    net_delta = round(sm["net_pnl_inr"] - pm["net_pnl_inr"], 2)
    ab_verdict = "COLLECTING"
    summary = f"Collecting baseline: Paper {pm['trades']}/{min_n}t vs Shadow {sm['trades']}/{min_n}t."
    promoted = False
    if sm["trades"] >= min_n and pm["trades"] >= min_n:
        shadow_strong = sm["net_pnl_inr"] > 0.0 and sm["expectancy_inr"] > 0.0 and sm["profit_factor"] >= 1.2
        if shadow_strong and (exp_delta >= 25.0 or pm["expectancy_inr"] <= 0.0):
            ab_verdict = "PROMOTE_SHADOW"
            promoted = True
            summary = (
                f"Shadow beats Paper by +₹{exp_delta:.0f}/trade "
                f"(PF {sm['profit_factor']} vs {pm['profit_factor']}) over {sm['trades']}t — ready to promote."
            )
        elif pm["expectancy_inr"] > sm["expectancy_inr"] + 15.0 and pm["net_pnl_inr"] > 0.0:
            ab_verdict = "KEEP_PAPER"
            summary = (
                f"Paper retains edge (PF {pm['profit_factor']} vs Shadow {sm['profit_factor']}) "
                f"across {pm['trades']} vs {sm['trades']}t."
            )
        else:
            ab_verdict = "TIE_NEEDS_DATA"
            summary = f"Close A/B spread ({exp_delta:+.0f} INR/trade); collect more trades or finetune."
    return (
        {
            "paper_id": parent_id,
            "shadow_id": sid,
            "underlying": str(m.get("underlying") or "").upper(),
            "instrument_type": str(m.get("instrument_type") or "FUTURES").upper(),
            "paper_trades": pm["trades"],
            "shadow_trades": sm["trades"],
            "paper_net_pnl_inr": pm["net_pnl_inr"],
            "shadow_net_pnl_inr": sm["net_pnl_inr"],
            "paper_expectancy_inr": pm["expectancy_inr"],
            "shadow_expectancy_inr": sm["expectancy_inr"],
            "paper_pf": pm["profit_factor"],
            "shadow_pf": sm["profit_factor"],
            "expectancy_delta_inr": exp_delta,
            "pf_delta": pf_delta,
            "net_pnl_delta_inr": net_delta,
            "verdict": ab_verdict,
            "summary": summary,
        },
        promoted,
    )


def _build_ab_comparisons(
    manifests: list[dict[str, Any]],
    manifest_by_id: dict[str, dict[str, Any]],
    metrics_by_id: dict[str, dict[str, Any]],
    min_n: int,
) -> tuple[list[dict[str, Any]], set[str], dict[str, str]]:
    ab_comparisons: list[dict[str, Any]] = []
    promote_shadow_set: set[str] = set()
    shadow_beats_parent: dict[str, str] = {}
    for m in manifests:
        sid = str(m.get("strategy_id") or "")
        mode = str(m.get("lifecycle_state") or "PAPER").upper()
        parent_id = str(m.get("parent_strategy_id") or "").strip()
        if mode != "SHADOW" or not parent_id or parent_id not in manifest_by_id:
            continue
        parent = manifest_by_id[parent_id]
        if (
            str(parent.get("lifecycle_state") or "PAPER").upper() == "SHADOW"
            or str(parent.get("underlying") or "").upper() != str(m.get("underlying") or "").upper()
            or str(parent.get("instrument_type") or "").upper() != str(m.get("instrument_type") or "").upper()
        ):
            continue
        row, promoted = _evaluate_ab_pair(m, parent_id, metrics_by_id[parent_id], metrics_by_id[sid], min_n)
        if promoted:
            promote_shadow_set.add(sid)
            prior = shadow_beats_parent.get(parent_id)
            if prior is None or metrics_by_id[sid]["expectancy_inr"] > metrics_by_id[prior]["expectancy_inr"]:
                shadow_beats_parent[parent_id] = sid
        ab_comparisons.append(row)
    return ab_comparisons, promote_shadow_set, shadow_beats_parent


def _classify_strategy_verdict(
    *,
    sid: str,
    mode: str,
    m: dict[str, Any],
    metrics: dict[str, Any],
    prescriptions: list[dict[str, Any]],
    min_n: int,
    promote_shadow_set: set[str],
    shadow_beats_parent: dict[str, str],
) -> tuple[str, str, str, bool]:
    if metrics["trades"] < min_n:
        rem = max(0, min_n - metrics["trades"])
        return (
            "COLLECTING",
            f"COLLECTING ({metrics['trades']}/{min_n})",
            f"Need {rem} more completed positions before statistical verdict.",
            False,
        )
    if mode == "SHADOW" and sid in promote_shadow_set:
        return (
            "PROMOTE_SHADOW",
            "PROMOTE SHADOW",
            (
                f"Shadow A/B winner over {metrics['trades']}t "
                f"(PF {metrics['profit_factor']}, Exp +₹{metrics['expectancy_inr']:.0f}) "
                f"— promote over {m.get('parent_strategy_id')}."
            ),
            True,
        )
    if mode != "SHADOW" and sid in shadow_beats_parent:
        return (
            "PROMOTE_SHADOW",
            "REPLACE WITH SHADOW",
            f"Shadow variant {shadow_beats_parent[sid]} outperformed this Paper cartridge over >= {min_n}t.",
            False,
        )
    if (
        metrics["net_pnl_inr"] > 0.0
        and metrics["expectancy_inr"] > 0.0
        and metrics["profit_factor"] >= 1.25
        and metrics["fee_drag_pct"] <= 45.0
    ):
        is_scale = metrics["profit_factor"] >= 1.5 and metrics["trades"] >= 35
        return (
            "KEEP_SCALE",
            "KEEP & SCALE" if is_scale else "KEEP",
            (
                f"Validated net-of-GST edge: PF {metrics['profit_factor']}, "
                f"Win {metrics['win_rate_pct']}%, Exp +₹{metrics['expectancy_inr']:.0f}/trade."
            ),
            mode != "SHADOW",
        )
    if metrics["net_pnl_inr"] < 0.0 and (
        metrics["profit_factor"] < 0.88 or metrics["expectancy_inr"] < -45.0 or metrics["fee_drag_pct"] > 55.0
    ):
        return (
            "KILL",
            "KILL / DISABLE",
            (
                f"Negative net-of-GST edge over {metrics['trades']}t "
                f"(PF {metrics['profit_factor']}, Fee Drag {metrics['fee_drag_pct']}%) — disable cartridge."
            ),
            False,
        )
    headline = (
        f"Marginal edge (PF {metrics['profit_factor']}); apply {len(prescriptions)} tuning prescription(s)."
        if prescriptions
        else f"Near breakeven after fees+GST (PF {metrics['profit_factor']}); review window & stop spacing."
    )
    return "FINETUNE", "FINETUNE", headline, False


def _build_strategy_decision_row(
    m: dict[str, Any],
    *,
    metrics_by_id: dict[str, dict[str, Any]],
    shadow_children: dict[str, list[str]],
    open_by_sid: dict[str, int],
    promote_shadow_set: set[str],
    shadow_beats_parent: dict[str, str],
    min_n: int,
) -> dict[str, Any]:
    sid = str(m.get("strategy_id") or "")
    mode = str(m.get("lifecycle_state") or "PAPER").upper()
    metrics = metrics_by_id[sid]
    sample_ready = metrics["trades"] >= min_n
    shadow_variants = shadow_children.get(sid, [])
    prescriptions = _qd_build_prescriptions(dict(m.get("params") or {}), metrics) if sample_ready else []
    verdict, verdict_label, headline, live_ready = _classify_strategy_verdict(
        sid=sid,
        mode=mode,
        m=m,
        metrics=metrics,
        prescriptions=prescriptions,
        min_n=min_n,
        promote_shadow_set=promote_shadow_set,
        shadow_beats_parent=shadow_beats_parent,
    )
    partner_id: str | None = (
        str(m.get("parent_strategy_id") or "") or None
        if mode == "SHADOW"
        else shadow_beats_parent.get(sid) or (shadow_variants[0] if shadow_variants else None)
    )
    partner_m = metrics_by_id.get(partner_id) if partner_id else None
    tfs = m.get("timeframes_sec") or [900]
    return {
        "strategy_id": sid,
        "mode": mode,
        "instrument_type": str(m.get("instrument_type") or "FUTURES").upper(),
        "underlying": str(m.get("underlying") or "").upper(),
        "enabled": bool(m.get("enabled", True)),
        "timeframe_min": max(1, round(int(tfs[0]) / 60)) if tfs else 15,
        "parent_strategy_id": str(m.get("parent_strategy_id") or "") or None,
        "shadow_variants": shadow_variants,
        "sample_target": min_n,
        "sample_remaining": max(0, min_n - metrics["trades"]),
        "sample_ready": sample_ready,
        "open_positions": open_by_sid.get(sid, 0),
        **metrics,
        "verdict": verdict,
        "verdict_label": verdict_label,
        "headline": headline,
        "live_ready": live_ready,
        "prescriptions": prescriptions,
        "ab_partner_id": partner_id,
        "ab_expectancy_delta_inr": (
            round(metrics["expectancy_inr"] - partner_m["expectancy_inr"], 2) if partner_m else None
        ),
        "ab_pf_delta": round(metrics["profit_factor"] - partner_m["profit_factor"], 2) if partner_m else None,
    }


def build_quant_decision_report(
    *,
    manifests: list[dict[str, Any]],
    paper_trades: list[dict[str, Any]],
    shadow_trades: list[dict[str, Any]],
    paper_positions: list[dict[str, Any]],
    shadow_positions: list[dict[str, Any]],
    rolling_capital_inr: float,
    min_sample_trades: int = MIN_SAMPLE_TRADES,
    now_ts_ms: int | None = None,
) -> dict[str, Any]:
    """Produce structured statistical verdicts and Shadow vs Paper A/B promotion decisions."""
    now_ms_val = int(now_ts_ms if now_ts_ms is not None else time.time() * 1000)
    min_n = max(1, int(min_sample_trades))
    paper_by_sid = _index_trades_by_sid(paper_trades)
    shadow_by_sid = _index_trades_by_sid(shadow_trades)
    open_by_sid: dict[str, int] = {}
    for p in (*paper_positions, *shadow_positions):
        sid = str(p.get("strategy_id") or "")
        if sid:
            open_by_sid[sid] = open_by_sid.get(sid, 0) + 1

    manifest_by_id: dict[str, dict[str, Any]] = {}
    shadow_children: dict[str, list[str]] = {}
    metrics_by_id: dict[str, dict[str, Any]] = {}
    for m in manifests:
        sid = str(m.get("strategy_id") or "")
        if not sid:
            continue
        manifest_by_id[sid] = m
        mode = str(m.get("lifecycle_state") or "PAPER").upper()
        parent_id = str(m.get("parent_strategy_id") or "").strip()
        if mode == "SHADOW" and parent_id:
            shadow_children.setdefault(parent_id, []).append(sid)
        src_trades = shadow_by_sid.get(sid, []) if mode == "SHADOW" else paper_by_sid.get(sid, [])
        metrics_by_id[sid] = compute_completed_position_metrics(src_trades)

    ab_comparisons, promote_shadow_set, shadow_beats_parent = _build_ab_comparisons(
        manifests, manifest_by_id, metrics_by_id, min_n
    )
    rows = [
        _build_strategy_decision_row(
            m,
            metrics_by_id=metrics_by_id,
            shadow_children=shadow_children,
            open_by_sid=open_by_sid,
            promote_shadow_set=promote_shadow_set,
            shadow_beats_parent=shadow_beats_parent,
            min_n=min_n,
        )
        for m in manifests
        if str(m.get("strategy_id") or "")
    ]
    rank_order = {"PROMOTE_SHADOW": 0, "KEEP_SCALE": 1, "KILL": 2, "FINETUNE": 3, "COLLECTING": 4}
    rows.sort(key=lambda r: (rank_order.get(r["verdict"], 9), -r["trades"], not r["enabled"], r["strategy_id"]))

    keep_scale = [r for r in rows if r["verdict"] == "KEEP_SCALE"]
    promote_shadow = [r for r in rows if r["verdict"] == "PROMOTE_SHADOW" and r["mode"] == "SHADOW"]
    finetune = [r for r in rows if r["verdict"] == "FINETUNE"]
    kill = [r for r in rows if r["verdict"] == "KILL"]
    collecting = [r for r in rows if r["verdict"] == "COLLECTING"]
    live_ready_paper = [r for r in rows if r["live_ready"] and r["mode"] != "SHADOW"]
    summary_headline = (
        f"{len(live_ready_paper)} Paper strategy(ies) passed >= {min_n}-trade net-of-GST validation "
        "and are eligible for Live promotion."
        if live_ready_paper
        else "No paper strategy currently qualifies for promotion."
    )
    return {
        "min_sample_trades": min_n,
        "generated_ts_ms": now_ms_val,
        "rolling_capital_inr": round(float(rolling_capital_inr), 2),
        "summary": {
            "total_cartridges": len(rows),
            "paper_cartridges": sum(1 for r in rows if r["mode"] != "SHADOW"),
            "shadow_cartridges": sum(1 for r in rows if r["mode"] == "SHADOW"),
            "sample_ready_count": len(rows) - len(collecting),
            "collecting_count": len(collecting),
            "keep_scale_count": len(keep_scale),
            "promote_shadow_count": len(promote_shadow),
            "finetune_count": len(finetune),
            "kill_count": len(kill),
        },
        "live_readiness": {
            "min_sample_trades": min_n,
            "status": "READY_FOR_PROMOTION" if live_ready_paper else "COLLECTING_BASELINE",
            "ready_count": len(live_ready_paper),
            "promote_shadow_count": len(promote_shadow),
            "finetune_count": len(finetune),
            "kill_count": len(kill),
            "collecting_count": len(collecting),
            "total_paper_trades": sum(1 for t in paper_trades if not _qd_is_partial_leg(t)),
            "total_shadow_trades": sum(1 for t in shadow_trades if not _qd_is_partial_leg(t)),
            "ready_strategy_ids": [r["strategy_id"] for r in live_ready_paper],
            "promote_shadow_ids": [r["strategy_id"] for r in promote_shadow],
            "kill_strategy_ids": [r["strategy_id"] for r in kill],
            "headline": summary_headline,
        },
        "ab_comparisons": ab_comparisons,
        "strategies": rows,
    }
