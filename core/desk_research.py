"""Rolling diagnostics. Never pool rejected outcomes with paper or shadow returns."""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from typing import Any

from core.quant_decisions import MIN_SAMPLE_TRADES, build_quant_decision_report, position_outcomes
from core.store import DeskStore

DAY = 86_400_000


def _context(row):
    try:
        data = json.loads(row["entry_context_json"] or "{}")
        return data if isinstance(data, dict) else {}
    except ValueError:
        return {}


def allocation_factor(values: list[float]) -> float:
    # Require agreement across both halves, so one bad trade alone cannot cut a strategy.
    if len(values) < MIN_SAMPLE_TRADES:
        return 1.0
    mid = len(values) // 2
    return 0.8 if sum(values[:mid]) < 0 and sum(values[mid:]) < 0 else 1.0


def _fills(store, cutoff):
    # Include earlier partials of runners closed inside the evaluation window.
    return store.query(
        """SELECT * FROM trades WHERE closed_ts_ms >= ? OR
        position_id IN (SELECT position_id || ':partial' FROM trades
        WHERE closed_ts_ms >= ? AND position_id != '') ORDER BY closed_ts_ms""",
        (cutoff, cutoff),
    )


def _collect_regime_and_giveback(
    fills: list[dict[str, Any]], cutoff: int
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    outcomes = position_outcomes(fills)
    groups: dict[tuple[str, str], list[float]] = defaultdict(list)
    giveback: dict[str, list[float]] = defaultdict(list)
    for r in fills:
        if r["trade_id"] not in outcomes:
            continue
        trend = _context(r).get("reg_1h_trend") or "UNKNOWN"
        groups[(r["strategy_id"], trend)].append(outcomes[r["trade_id"]])
        if r["closed_ts_ms"] >= cutoff and r["entry_price"] > 0 and r["mfe_pct"] > 0:
            move = (r["exit_price"] / r["entry_price"] - 1) * (100 if r["side"] == "BUY" else -100)
            giveback[r["exit_reason"]].append(max(0, r["mfe_pct"] - move))
    regimes = [
        dict(
            strategy=sid,
            trend=t,
            n=len(v),
            net=round(sum(v), 2),
            factor=allocation_factor(v) if t in ("BULL", "BEAR", "CHOP") else 1.0,
        )
        for (sid, t), v in groups.items()
    ]
    giveback_rows = [dict(reason=k, n=len(v), points=round(sum(v) / len(v), 3)) for k, v in giveback.items()]
    return regimes, giveback_rows


def _collect_gate_stats(paper: DeskStore, cutoff: int) -> tuple[dict[str, int], dict[str, int], int]:
    gates: Counter[str] = Counter()
    option_blocks: Counter[str] = Counter()
    option_pass = 0
    for row in paper.query(
        "SELECT topic,payload_json FROM events WHERE ts_ms>=? AND topic IN ('gate_block','gate_pass')", (cutoff,)
    ):
        try:
            data = json.loads(row["payload_json"])
        except (TypeError, ValueError):
            continue
        if not isinstance(data, dict) or data.get("book") == "SHADOW":
            continue
        reason = str(data.get("reason") or "UNKNOWN").split(":")[0]
        option = data.get("instrument_type") == "OPTIONS"
        if row["topic"] == "gate_block":
            gates[reason] += 1
            if option:
                option_blocks[reason] += 1
        elif option:
            option_pass += 1
    return dict(gates.most_common()), dict(option_blocks.most_common()), option_pass


def _collect_rejected_sims(rejected: DeskStore, cutoff: int) -> list[dict[str, Any]]:
    sims = _fills(rejected, cutoff)
    nets = position_outcomes(sims)
    by_gate: dict[str, list[tuple[float, Any, dict[str, Any]]]] = defaultdict(list)
    for r in sims:
        if r["trade_id"] not in nets or r["closed_ts_ms"] < cutoff:
            continue
        ctx = _context(r)
        reason = ctx["reason"].split(":")[0]
        by_gate[reason].append((nets[r["trade_id"]], ctx["margin_inr"], r))
    return [
        dict(
            reason=reason,
            n=len(rows),
            wins=sum(net > 0 for net, _, _ in rows),
            net=round(sum(net for net, _, _ in rows), 2),
            mean_margin=round(sum(m for _, m, _ in rows) / len(rows), 2),
            mfe=round(sum(r["mfe_pct"] for _, _, r in rows) / len(rows), 3),
            mae=round(sum(r["mae_pct"] for _, _, r in rows) / len(rows), 3),
            exits=dict(Counter(r["exit_reason"] for _, _, r in rows)),
        )
        for reason, rows in by_gate.items()
    ]


def research_report(
    paper: DeskStore, shadow: DeskStore, rejected: DeskStore, now: int, manifests: list[dict[str, Any]], capital: float
) -> dict[str, Any]:
    cutoff = now - DAY
    fills = _fills(paper, now - 90 * DAY)
    shadow_fills = _fills(shadow, now - 90 * DAY)
    report = build_quant_decision_report(
        manifests=manifests,
        paper_trades=fills,
        shadow_trades=shadow_fills,
        paper_positions=paper.query("SELECT strategy_id FROM positions"),
        shadow_positions=shadow.query("SELECT strategy_id FROM positions"),
        rolling_capital_inr=capital,
        now_ts_ms=now,
    )
    reviews = [
        {"strategy": r["strategy_id"], "ledger": r["mode"], "action": r["verdict"]}
        for r in report["strategies"]
        if r["verdict"] != "COLLECTING"
    ]
    regimes, giveback_rows = _collect_regime_and_giveback(fills, cutoff)
    blocked, option_blocks, option_pass = _collect_gate_stats(paper, cutoff)
    results = _collect_rejected_sims(rejected, cutoff)
    return dict(
        as_of_ms=now,
        follow_through=paper.query(
            "SELECT count(*) AS n, count(CASE WHEN move_bps>0 THEN 1 END) AS favorable, "
            "round(avg(move_bps),2) AS mean_bps FROM exit_marks WHERE closed_ms>=? AND move_bps IS NOT NULL",
            (cutoff,),
        )[0],
        skipped=rejected.query(
            "SELECT count(*) AS n FROM events WHERE topic='simulation_skipped' AND ts_ms>=?", (cutoff,)
        )[0]["n"],
        started=rejected.query(
            "SELECT count(*) AS n FROM orders WHERE ts_ms>=? AND idempotency_key LIKE 'rejected:%'", (cutoff,)
        )[0]["n"],
        open_rejected=rejected.query("SELECT count(*) AS n FROM positions")[0]["n"],
        simulated=results,
        blocked=blocked,
        option_pass=option_pass,
        option_blocks=option_blocks,
        regimes=regimes,
        reviews=reviews,
        giveback=giveback_rows,
    )


def research_lines(r):
    lines = [
        "## Paper research · 24 hours",
        f"Blocked decisions: {sum(r['blocked'].values())}. Open rejected simulations: {r['open_rejected']}.",
        f"Simulations started: {r['started']}. Skipped: {r['skipped']}. Blocks by rule: {r['blocked']}.",
        f"Options passed: {r['option_pass']}. Options blocked: {r['option_blocks']}.",
        "### Rejected simulations by exit time · independent, overlapping, excluded from paper P&L",
    ]
    for x in r["simulated"]:
        lines.append(
            f"- {x['reason']} · {x['wins']}/{x['n']} profitable · ₹{x['net']} net · "
            f"₹{x['mean_margin']} mean margin · MFE {x['mfe']}% · MAE {x['mae']}% · {x['exits']}"
        )
    lines.extend(
        f"- {x['reason']} · {x['n']} final exits with positive MFE · {x['points']} pp mean giveback"
        for x in r["giveback"]
    )
    follow = r["follow_through"]
    lines.append(f"15m after exit · {follow['favorable']}/{follow['n']} moved further in the trade direction.")
    lines.append("### Strategy review · 90 days")
    lines.extend(f"- {x['ledger']} · {x['strategy']} · {x['action']}" for x in r["reviews"])
    lines.extend(
        f"- PAPER · {x['strategy']} · {x['trend']} · {x['n']} completed · ₹{x['net']} · {x['factor']}× regime factor"
        for x in r["regimes"]
    )
    return lines
