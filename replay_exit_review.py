"""Read-only, fixed-entry exit sensitivity study. Run with .venv/bin/python replay_exit_review.py.

Only closed single-leg futures trades in the reviewed cohorts. Keep paper and shadow separate.
Compare early exits with actual outcomes. No simulated entry, re-entry or future price after close.
"""

from __future__ import annotations

import csv
import json
import sqlite3
from contextlib import closing
from pathlib import Path

import duckdb

from config import DEFAULT_USD_INR_RATE
from execution.paper_broker import PaperBroker, calculate_delta_charges
from feed.delta_resolver import DeltaProductResolver

ROOT = Path(__file__).resolve().parent
COHORTS = {
    "paper": ("btc_fut_inside_bar_4h", "eth_fut_inside_bar_4h", "slvon_fut_basis_spot_1h"),
    "shadow": (
        "btc_fut_trend_breakout_sh_v1",
        "aave_fut_basis_clv_1h",
        "doge_fut_fakeout_trap_2h",
        "slvon_fut_fakeout_trap_2h",
    ),
}
MAX_GAP_MS = 120_000


def overlay_exit(quotes, entry, sign, risk_distance, *, early, retain):
    """A signal fills only on the next available executable quote, never at the trigger."""
    peak = 0.0
    pending = ""
    for ts, price in quotes:
        if pending:
            return ts, price, pending
        move = sign * (price - entry) / risk_distance
        peak = max(peak, move)
        if early and peak < 0.45 and move <= -0.55:
            pending = "early"
        elif retain and peak >= 0.50 and move <= 0.60 * peak:
            pending = "retain"
    return None


def review_trade(conn, ledger, row, spec):
    entry, qty = row["entry_price"], row["qty"]
    sign = 1 if row["side"] == "BUY" else -1
    start, end = row["opened_ts_ms"], row["closed_ts_ms"]
    risk = json.loads(row["exit_context_json"])["initial_risk_inr"]
    units = spec.contract_value * DEFAULT_USD_INR_RATE * qty
    if abs(sign * (row["exit_price"] - entry) * units - row["gross_pnl"]) > 0.01 or risk <= 0:
        raise ValueError(f"Verify historical FX, lot size and risk for {row['trade_id']}")
    px, depth = ("bid", "best_bid_qty") if sign == 1 else ("ask", "best_ask_qty")
    quotes = conn.execute(
        f"""SELECT ts_ms,{px} FROM snapshots
        WHERE instrument_key=? AND ts_ms>? AND ts_ms<? AND bid>0 AND ask>=bid AND {depth}>=?
        QUALIFY count(*) OVER (PARTITION BY ts_ms)=1 ORDER BY ts_ms""",
        [row["instrument_key"], start, end, qty],
    ).fetchall()
    times = [start, *(t for t, _ in quotes), end]
    gap = max(b - a for a, b in zip(times, times[1:]))
    actual = row["net_pnl"]
    out = dict(
        ledger=ledger,
        strategy=row["strategy_id"],
        trade_id=row["trade_id"],
        opened_ms=start,
        exit_reason=row["exit_reason"],
        quotes=len(quotes),
        max_gap_sec=round(gap / 1000, 2),
        qty=qty,
        initial_risk=risk,
        gross=row["gross_pnl"],
        charges=row["charges"],
        funding_paid=row["funding_paid"],
        actual=actual,
    )

    # Fixed historical price-risk budget. Reserve taker fees at both ends and one fallback
    # slippage allowance on the stop. Historical entry price already includes entry slippage.
    def fee(price):
        return calculate_delta_charges(spec=spec, fill_price=price, qty=qty).total_charges_inr

    stop_price = entry - sign * risk / units
    reserve = fee(entry) + fee(stop_price) + stop_price * units * PaperBroker().fallback_slippage_bps / 10000
    lots = int(qty * risk / (risk + reserve))
    out.update(reserve=round(reserve, 2), cost_lots=lots, cost_only_net=round(actual * lots / qty, 4))
    valid = len(quotes) >= 2 and gap <= MAX_GAP_MS and row["entry_fee"] is not None
    out["coverage"] = "usable" if valid else "insufficient"
    for name, early, retain in (("early", True, False), ("retain", False, True), ("both", True, True)):
        result = overlay_exit(quotes, entry, sign, risk / units, early=early, retain=retain) if valid else None
        net = actual
        if result:
            _, price, _ = result
            # For a changed exit keep known funding debits and discard uncertain credits.
            net = sign * (price - entry) * units - row["entry_fee"] - fee(price) - max(0, row["funding_paid"])
        out[name + "_net"] = round(net, 4) if valid else None
        out[name + "_trigger"] = result[2] if result else ""
        out[name + "_fill_ms"] = result[0] if result else None
    return out


def run_review():
    print("ledger strategy total usable usable_net early_net retention_net both_net all_net resized_net")
    resolver = DeltaProductResolver()
    results = []
    with closing(duckdb.connect()) as conn:
        conn.execute(
            """CREATE TEMP TABLE snapshots AS SELECT instrument_key,ts_ms,bid,ask,best_bid_qty,best_ask_qty
            FROM read_parquet(?) WHERE instrument_key LIKE 'DELTA_PERP:%'""",
            [str(ROOT / "data/market_history/*_snapshots.parquet")],
        )
        for ledger, strategies in COHORTS.items():
            path = ROOT / "data" / ("crypto_desk.db" if ledger == "paper" else "shadow_desk.db")
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
                db.row_factory = sqlite3.Row
                for sid in strategies:
                    trades = db.execute(
                        """SELECT t.*,o.charges AS entry_fee FROM trades t
                        LEFT JOIN orders o ON o.order_id=t.entry_order_id
                        WHERE t.strategy_id=? AND t.instrument_type='FUTURES' AND t.exit_reason NOT LIKE 'MANUAL%'
                        AND t.position_id NOT LIKE '%:partial'
                        AND NOT EXISTS (SELECT 1 FROM trades p WHERE p.position_id=t.position_id||':partial')
                        ORDER BY t.opened_ts_ms""",
                        (sid,),
                    )
                    rows = [review_trade(conn, ledger, r, resolver.resolve_perpetual(r["underlying"])) for r in trades]
                    results.extend(rows)
                    valid = [r for r in rows if r["coverage"] == "usable"]
                    print(
                        ledger,
                        sid,
                        len(rows),
                        len(valid),
                        *[
                            round(sum(r[k] for r in valid), 2)
                            for k in ("actual", "early_net", "retain_net", "both_net")
                        ],
                        round(sum(r["actual"] for r in rows), 2),
                        round(sum(r["cost_only_net"] for r in rows), 2),
                    )
    if results:
        with (ROOT / "research/exit_review.csv").open("w", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=list(results[0]))
            writer.writeheader()
            writer.writerows(results)


if __name__ == "__main__":
    run_review()
