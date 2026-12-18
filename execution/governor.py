"""Layer 4: DuckDB 2.0 post-market cartridge grader, online drift detector, and auto-governor."""

from __future__ import annotations

import re
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any

import duckdb
import msgspec

from config import DEFAULT_CAPITAL_POOL, DEFAULT_DAILY_LOSS_LIMIT_PCT
from core.utils import atomic_write_text


class GovernancePolicy(msgspec.Struct, frozen=True):
    """Deterministic statistical promotion/demotion thresholds per strategy cartridge."""

    min_sample_trades: int = 20
    promote_min_pf: float = 1.35
    demote_max_pf: float = 0.85
    max_drawdown_inr: float = -15_000.0
    require_ex_best_positive: bool = True
    drift_delta: float = 0.05
    drift_threshold: float = 3.5
    drift_min_instances: int = 12
    review_drawdown_inr: float = -DEFAULT_CAPITAL_POOL * DEFAULT_DAILY_LOSS_LIMIT_PCT / 2


class CartridgeScorecard(msgspec.Struct, frozen=True):
    """Post-market statistical scorecard and governance verdict for one strategy cartridge."""

    strategy_id: str
    trades: int
    wins: int
    losses: int
    win_rate_pct: float
    profit_factor: float
    expectancy_inr: float
    net_pnl: float
    ex_best_net_pnl: float
    max_dd_inr: float
    avg_slippage_bps: float
    drift_detected: bool
    verdict: str
    reason: str
    current_dd_inr: float = 0.0
    review_required: bool = False
    ledger: str = "PAPER"


class PageHinkleyDriftDetector:
    """One-sided Page-Hinkley online concept-drift detector for negative PnL/R-multiple shifts."""

    def __init__(
        self,
        *,
        delta: float = 0.05,
        threshold: float = 3.5,
        min_instances: int = 12,
    ) -> None:
        self.delta = delta
        self.threshold = threshold
        self.min_instances = min_instances
        self._n: int = 0
        self._mean: float = 0.0
        self._cum_sum: float = 0.0
        self._max_cum_sum: float = 0.0
        self.drift_detected: bool = False

    def update(self, value: float) -> bool:
        """Ingest one chronological normalized trade outcome; returns True on downward drift."""
        self._n += 1
        self._mean += (value - self._mean) / self._n
        # Track downward shift (mean - value - delta)
        self._cum_sum = max(0.0, self._cum_sum + (self._mean - value - self.delta))
        if self._cum_sum > self._max_cum_sum:
            self._max_cum_sum = self._cum_sum
        if self._n >= self.min_instances and self._cum_sum > self.threshold:
            self.drift_detected = True
        return self.drift_detected


def _detect_pnl_drift(pnls: list[float], policy: GovernancePolicy) -> bool:
    if len(pnls) < policy.drift_min_instances:
        return False
    scale = max(1.0, sum(abs(x) for x in pnls) / len(pnls))
    detector = PageHinkleyDriftDetector(
        delta=policy.drift_delta,
        threshold=policy.drift_threshold,
        min_instances=policy.drift_min_instances,
    )
    for x in pnls:
        if detector.update(x / scale):
            return True
    return False


def _evaluate_cartridge_rows(
    strategy_id: str,
    rows: list[tuple[float, float, int]],
    policy: GovernancePolicy,
    *,
    ledger: str = "PAPER",
) -> CartridgeScorecard:
    ordered = sorted(rows, key=lambda r: r[2])
    pnls = [float(r[0]) for r in ordered]
    slips = [float(r[1]) for r in ordered]
    n = len(pnls)
    wins = sum(1 for x in pnls if x > 0.0)
    losses = sum(x < 0.0 for x in pnls)
    gross_wins = sum(x for x in pnls if x > 0.0)
    gross_losses = sum(abs(x) for x in pnls if x <= 0.0)
    net_pnl = sum(pnls)
    best_trade = max(pnls) if pnls else 0.0
    ex_best_net = net_pnl - best_trade if n > 1 else 0.0

    run = 0.0
    peak = 0.0
    max_dd = 0.0
    for x in pnls:
        run += x
        if run > peak:
            peak = run
        dd = run - peak
        if dd < max_dd:
            max_dd = dd

    win_rate = (wins / n) * 100.0 if n else 0.0
    pf = gross_wins / gross_losses if gross_losses > 0 else (99.0 if gross_wins > 0 else 0.0)
    exp = net_pnl / n if n else 0.0
    avg_slip = sum(slips) / n if n else 0.0
    drift = _detect_pnl_drift(pnls, policy)

    current_dd = round(run - peak, 4)
    review = policy.review_drawdown_inr < 0 and current_dd <= policy.review_drawdown_inr
    if round(max_dd, 4) <= policy.max_drawdown_inr:
        verdict = "QUARANTINE"
        reason = f"Max DD {max_dd:.0f} breached {policy.max_drawdown_inr:.0f}"
    elif n < policy.min_sample_trades:
        verdict, reason = "COLLECTING", f"{n}/{policy.min_sample_trades} trades collected"
    elif drift and net_pnl <= 0.0:
        verdict, reason = "DEMOTE_SHADOW", "Page-Hinkley downward regime drift detected"
    elif pf <= policy.demote_max_pf or net_pnl < 0.0:
        verdict, reason = "DEMOTE_SHADOW", f"PF {pf:.2f} / Net {net_pnl:.0f} below threshold"
    elif pf >= policy.promote_min_pf and (not policy.require_ex_best_positive or ex_best_net > 0.0):
        verdict, reason = "PROMOTE", f"PF {pf:.2f}, ex-best Net {ex_best_net:.0f} > 0"
    else:
        verdict, reason = "HOLD", f"PF {pf:.2f}, ex-best Net {ex_best_net:.0f}"

    if ledger == "SHADOW" and verdict == "DEMOTE_SHADOW":
        verdict = "HOLD_SHADOW"
    if review and verdict in {"COLLECTING", "HOLD", "PROMOTE"}:
        verdict = "REVIEW"
        reason = f"Current drawdown {current_dd:.2f} reached {policy.review_drawdown_inr:.2f}; {n} completed positions"

    return CartridgeScorecard(
        strategy_id=strategy_id,
        trades=n,
        wins=wins,
        losses=losses,
        win_rate_pct=round(win_rate, 1),
        profit_factor=round(pf, 2),
        expectancy_inr=round(exp, 2),
        net_pnl=round(net_pnl, 2),
        ex_best_net_pnl=round(ex_best_net, 2),
        max_dd_inr=round(max_dd, 2),
        avg_slippage_bps=round(avg_slip, 2),
        drift_detected=drift,
        verdict=verdict,
        reason=reason,
        current_dd_inr=round(current_dd, 2),
        review_required=review,
        ledger=ledger,
    )


class DuckDBGovernor:
    """Automated post-market DuckDB 2.0 grader & bounded-autonomy manifest governor."""

    def __init__(self, policy: GovernancePolicy | None = None) -> None:
        self.policy = policy or GovernancePolicy()

    def grade_trades(self, db_path: Path, *, ledger: str | None = None) -> list[CartridgeScorecard]:
        """Count completed positions once, using the final close time and quantity-weighted slippage."""
        path = Path(db_path).resolve()
        if not path.is_file():
            return []
        inferred = "SHADOW" if path.name in {"shadow.db", "shadow_desk.db"} else "PAPER"
        ledger = ledger or inferred
        if ledger not in {"PAPER", "SHADOW"} or (
            ledger != inferred and path.name in {"crypto_desk.db", "paper.db", "shadow.db", "shadow_desk.db"}
        ):
            raise ValueError(f"Invalid ledger label for {path.name}")
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as sq:
            cols = {r[1] for r in sq.execute("PRAGMA table_info(trades)")}
            fields = ["strategy_id", "net_pnl", "slippage_bps", "closed_ts_ms"]
            for name, default in (("position_id", "''"), ("exit_reason", "''"), ("qty", "1")):
                fields.append(name if name in cols else default)
            raw_rows = sq.execute(f"SELECT {', '.join(fields)} FROM trades ORDER BY rowid").fetchall()
        if not raw_rows:
            return []

        with closing(duckdb.connect(":memory:")) as con:
            con.execute("""CREATE TABLE t (
                strategy_id VARCHAR, net DOUBLE, slip DOUBLE, ts BIGINT, pid VARCHAR,
                reason VARCHAR, qty BIGINT, seq BIGINT)""")
            con.executemany(
                "INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?, ?)", [(*row, i) for i, row in enumerate(raw_rows)]
            )
            ordered = con.execute("""
                WITH legs AS (
                    SELECT *, coalesce(pid, '') LIKE '%:partial'
                        OR upper(coalesce(reason, '')) IN ('PARTIAL_TP','PARTIAL_TP1') AS partial_leg,
                        CASE WHEN coalesce(trim(pid), '') = '' THEN 'legacy:' || seq
                             ELSE 'position:' || regexp_replace(trim(pid), ':partial$', '') END AS position_key
                    FROM t
                )
                SELECT strategy_id, round(sum(net), 4), weighted_avg(slip, greatest(qty, 1)),
                    max(ts) FILTER (WHERE NOT partial_leg) AS closed
                FROM legs GROUP BY strategy_id, position_key
                HAVING count(*) FILTER (WHERE NOT partial_leg) > 0
                ORDER BY strategy_id, closed, min(seq)
            """).fetchall()

        grouped: dict[str, list[tuple[float, float, int]]] = {}
        for sid, net_pnl, slip, ts_ms in ordered:
            if not sid:
                continue
            grouped.setdefault(str(sid), []).append((float(net_pnl or 0.0), float(slip or 0.0), int(ts_ms or 0)))

        return [
            _evaluate_cartridge_rows(sid, rows, self.policy, ledger=ledger) for sid, rows in sorted(grouped.items())
        ]

    def apply_lifecycle_decisions(
        self,
        scorecards: list[CartridgeScorecard],
        plugins_dir: Path,
        *,
        auto_demote: bool = True,
    ) -> list[dict[str, Any]]:
        """Auto-demote decaying/quarantined cartridges in their TOML manifests (bounded autonomy).

        Promotions are never auto-applied to LIVE without explicit human confirmation.
        """
        actions: list[dict[str, Any]] = []
        root = Path(plugins_dir).resolve()
        for card in scorecards:
            if card.ledger != "PAPER" or card.verdict not in {"DEMOTE_SHADOW", "QUARANTINE"}:
                continue
            sid = str(card.strategy_id or "").strip()
            if not sid or "/" in sid or "\\" in sid or ".." in sid or "\x00" in sid:
                continue
            target_state = "QUARANTINED" if card.verdict == "QUARANTINE" else "SHADOW"
            toml_path = (root / f"{sid}.toml").resolve()
            if not toml_path.is_relative_to(root) or not toml_path.is_file():
                toml_path = (root / sid / "manifest.toml").resolve()
            if not toml_path.is_relative_to(root) or not toml_path.is_file():
                continue

            applied = False
            if auto_demote:
                text = toml_path.read_text(encoding="utf-8")
                new_line = f'lifecycle_state = "{target_state}"'
                if re.search(r'^lifecycle_state\s*=\s*"[^"]*"', text, flags=re.MULTILINE):
                    updated = re.sub(
                        r'^lifecycle_state\s*=\s*"[^"]*"',
                        new_line,
                        text,
                        count=1,
                        flags=re.MULTILINE,
                    )
                else:
                    updated = text.rstrip() + "\n" + new_line + "\n"
                if updated != text:
                    atomic_write_text(toml_path, updated)
                    applied = True

            actions.append(
                {
                    "strategy_id": card.strategy_id,
                    "verdict": card.verdict,
                    "target_state": target_state,
                    "reason": card.reason,
                    "applied": applied,
                }
            )
        return actions
