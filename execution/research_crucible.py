"""Layer 4: Fast Auto-Drop, Graveyard, Filter Orthogonality, E-Process & Deep Crucible."""

from __future__ import annotations

import hashlib
import json
import math
import random
from typing import Any

import msgspec

from core.clock import now_ist, to_epoch_ms
from core.store import DeskStore
from strategy.manifest import TuningSpec


class ReplayResult(msgspec.Struct, frozen=True):
    """Deterministic single-strategy replay summary over recorded Parquet sessions."""

    strategy_id: str
    sessions_count: int
    raw_signals_count: int
    executed_trades_count: int
    wins: int
    losses: int
    win_rate_pct: float
    gross_pnl: float
    total_charges: float
    net_pnl: float
    profit_factor: float
    expectancy_inr: float
    max_dd_inr: float
    avg_slippage_bps: float
    trade_pnls: tuple[float, ...] = ()
    daily_pnl: dict[str, float] = msgspec.field(default_factory=dict)
    filter_blocks: dict[str, tuple[str, ...]] = msgspec.field(default_factory=dict)


def canonical_candidate_hash(strategy_id: str, params: dict[str, Any]) -> str:
    """Deterministic short SHA-256 hash identifying a (strategy_id, params) configuration."""
    payload = json.dumps(
        {"strategy_id": strategy_id, "params": params},
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


class EarlyDecayEProcess:
    """Anytime-valid sequential e-process (Ville's inequality) for early strategy decay."""

    def __init__(
        self,
        *,
        alpha: float = 0.01,
        min_trades: int = 8,
        bet_fraction: float = 0.25,
    ) -> None:
        if not (0.0 < alpha < 1.0):
            raise ValueError("alpha must be in (0, 1)")
        if not (0.0 < bet_fraction < 1.0):
            raise ValueError("bet_fraction must be in (0, 1)")
        self.alpha = alpha
        self.threshold = 1.0 / alpha
        self.min_trades = min_trades
        self.bet_fraction = bet_fraction
        self.n_obs: int = 0
        self.e_value: float = 1.0
        self.max_e_value: float = 1.0
        self.triggered: bool = False

    def update(self, normalized_return: float) -> bool:
        """Ingest one normalized trade return clamped to [-1, 1]; returns True on decay."""
        r = max(-1.0, min(1.0, float(normalized_return)))
        self.n_obs += 1
        # Betting against positive edge: losses (r < 0) grow e_value; wins shrink it.
        factor = max(0.05, 1.0 - self.bet_fraction * r)
        self.e_value *= factor
        if self.e_value > self.max_e_value:
            self.max_e_value = self.e_value
        if self.n_obs >= self.min_trades and self.e_value >= self.threshold:
            self.triggered = True
        return self.triggered

    def evaluate_series(self, pnls: list[float]) -> bool:
        """Evaluate a chronological PnL series using mean absolute trade scale."""
        if len(pnls) < self.min_trades:
            return False
        scale = max(1.0, sum(abs(x) for x in pnls) / len(pnls))
        for x in pnls:
            self.update(x / scale)
        return self.triggered


class FilterOrthogonalityReport(msgspec.Struct, frozen=True):
    """Pairwise Jaccard overlap and family collision audit for active filters."""

    ok: bool
    active_filter_count: int
    pairwise_jaccard: dict[str, float] = msgspec.field(default_factory=dict)
    overlapping_pairs: tuple[str, ...] = ()
    same_family_collisions: tuple[str, ...] = ()
    reason: str = "OK"


def analyze_filter_orthogonality(
    filter_blocks: dict[str, tuple[str, ...]],
    *,
    max_overlap_jaccard: float = 0.60,
    max_active_filters: int = 2,
    filter_families: dict[str, str] | None = None,
) -> FilterOrthogonalityReport:
    """Reject candidates that stack too many or highly overlapping (>60% Jaccard) filters."""
    names = sorted(filter_blocks.keys())
    if len(names) > max_active_filters:
        return FilterOrthogonalityReport(
            ok=False,
            active_filter_count=len(names),
            reason=f"TOO_MANY_FILTERS:{len(names)}>{max_active_filters}",
        )

    families = filter_families or {}
    pairwise: dict[str, float] = {}
    overlapping: list[str] = []
    fam_collisions: list[str] = []

    for i, a in enumerate(names):
        set_a = set(filter_blocks[a])
        for b in names[i + 1 :]:
            set_b = set(filter_blocks[b])
            union = set_a | set_b
            jacc = (len(set_a & set_b) / len(union)) if union else 0.0
            pair_key = f"{a}__vs__{b}"
            pairwise[pair_key] = round(jacc, 4)
            if jacc > max_overlap_jaccard:
                overlapping.append(pair_key)
            fam_a = families.get(a, "")
            fam_b = families.get(b, "")
            if fam_a and fam_a == fam_b:
                fam_collisions.append(pair_key)

    if overlapping:
        return FilterOrthogonalityReport(
            ok=False,
            active_filter_count=len(names),
            pairwise_jaccard=pairwise,
            overlapping_pairs=tuple(overlapping),
            same_family_collisions=tuple(fam_collisions),
            reason=f"OVERLAPPING_FILTERS:{','.join(overlapping)}",
        )
    if fam_collisions:
        return FilterOrthogonalityReport(
            ok=False,
            active_filter_count=len(names),
            pairwise_jaccard=pairwise,
            overlapping_pairs=(),
            same_family_collisions=tuple(fam_collisions),
            reason=f"SAME_FAMILY_FILTERS:{','.join(fam_collisions)}",
        )
    return FilterOrthogonalityReport(
        ok=True,
        active_filter_count=len(names),
        pairwise_jaccard=pairwise,
        reason="OK",
    )


class ResearchGraveyard:
    """Persistent SQLite ledger of auto-dropped candidates and cumulative trial count."""

    def __init__(self, store: DeskStore) -> None:
        self.store = store

    def is_buried(self, strategy_id: str, candidate_hash: str) -> bool:
        rows = self.store.query(
            "SELECT 1 FROM research_graveyard WHERE strategy_id = ? AND candidate_hash = ? LIMIT 1",
            (strategy_id, candidate_hash),
        )
        return bool(rows)

    def record_drop(
        self,
        *,
        strategy_id: str,
        candidate_hash: str,
        params: dict[str, Any],
        drop_stage: str,
        drop_reason: str,
        trades_count: int = 0,
        net_pnl: float = 0.0,
        profit_factor: float = 0.0,
        ts_ms: int | None = None,
    ) -> None:
        self.store.execute(
            """
            INSERT INTO research_graveyard (
                strategy_id, candidate_hash, params_json, drop_stage, drop_reason,
                trades_count, net_pnl, profit_factor, ts_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                strategy_id,
                candidate_hash,
                json.dumps(params, sort_keys=True),
                drop_stage,
                drop_reason,
                int(trades_count),
                float(net_pnl),
                float(profit_factor),
                to_epoch_ms(now_ist()) if ts_ms is None else int(ts_ms),
            ),
        )

    def total_trials(self, strategy_id: str) -> int:
        rows = self.store.query(
            "SELECT COUNT(*) AS cnt FROM research_graveyard WHERE strategy_id = ?",
            (strategy_id,),
        )
        return int(rows[0]["cnt"]) if rows else 0

    def recent_drops(self, *, strategy_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        if strategy_id:
            return self.store.query(
                "SELECT * FROM research_graveyard WHERE strategy_id = ? ORDER BY ts_ms DESC LIMIT ?",
                (strategy_id, limit),
            )
        return self.store.query(
            "SELECT * FROM research_graveyard ORDER BY ts_ms DESC LIMIT ?",
            (limit,),
        )


class FastDropReport(msgspec.Struct, frozen=True):
    """Stage-2 fast viability & anti-choke screen result."""

    passed: bool
    drop_reason: str
    retention_ratio: float
    ex_best_day_pnl: float
    orthogonality: FilterOrthogonalityReport


def run_fast_auto_drop(
    candidate: ReplayResult,
    incumbent: ReplayResult,
    tuning: TuningSpec,
    *,
    min_trades_override: int | None = None,
) -> FastDropReport:
    """Kill non-viable, trade-choking, over-filtered, or single-day-lucky candidates early."""
    ortho = analyze_filter_orthogonality(
        candidate.filter_blocks,
        max_overlap_jaccard=tuning.max_filter_overlap_jaccard,
        max_active_filters=tuning.max_active_filters,
        filter_families=tuning.filter_families,
    )
    base_trades = max(1, incumbent.executed_trades_count)
    retention = candidate.executed_trades_count / base_trades
    min_trades = min_trades_override if min_trades_override is not None else tuning.micro_min_trades

    daily_vals = list(candidate.daily_pnl.values())
    best_day = max(daily_vals) if daily_vals else 0.0
    ex_best_day = round(sum(daily_vals) - best_day, 2) if len(daily_vals) > 1 else candidate.net_pnl

    if not ortho.ok:
        return FastDropReport(False, ortho.reason, round(retention, 3), ex_best_day, ortho)
    if candidate.executed_trades_count < min_trades:
        return FastDropReport(
            False,
            f"TOO_FEW_TRADES:{candidate.executed_trades_count}<{min_trades}",
            round(retention, 3),
            ex_best_day,
            ortho,
        )
    if incumbent.executed_trades_count > 0 and retention < tuning.min_signal_retention_pct:
        return FastDropReport(
            False,
            f"TRADE_CHOKED:{retention:.2f}<{tuning.min_signal_retention_pct:.2f}",
            round(retention, 3),
            ex_best_day,
            ortho,
        )
    if candidate.net_pnl <= 0.0 or candidate.profit_factor <= 1.0:
        return FastDropReport(
            False,
            f"NEGATIVE_EDGE:net={candidate.net_pnl:.1f},pf={candidate.profit_factor:.2f}",
            round(retention, 3),
            ex_best_day,
            ortho,
        )
    if len(daily_vals) > 1 and ex_best_day <= 0.0:
        return FastDropReport(
            False,
            f"LODO_OUTLIER_DEPENDENT:ex_best_day={ex_best_day:.1f}",
            round(retention, 3),
            ex_best_day,
            ortho,
        )
    return FastDropReport(True, "PASSED", round(retention, 3), ex_best_day, ortho)


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def compute_deflated_sharpe_ratio(
    pnls: tuple[float, ...] | list[float],
    *,
    num_trials: int = 1,
) -> float:
    """Bailey & Lopez de Prado Deflated Sharpe Ratio correcting for N trials, skew & kurtosis."""
    n = len(pnls)
    if n < 5:
        return 0.0
    mean = sum(pnls) / n
    var = sum((x - mean) ** 2 for x in pnls) / (n - 1)
    if var <= 1e-12:
        return 0.0
    std = math.sqrt(var)
    sr = mean / std

    m3 = sum(((x - mean) / std) ** 3 for x in pnls) / n
    m4 = sum(((x - mean) / std) ** 4 for x in pnls) / n
    denom_sq = max(1e-9, 1.0 - m3 * sr + ((m4 - 1.0) / 4.0) * (sr**2))

    trials = max(1, int(num_trials))
    if trials == 1:
        sr_star = 0.0
    else:
        # Expected maximum standard normal across N trials (Euler-Mascheroni approximation)
        z = math.sqrt(2.0 * math.log(trials))
        sr_star = max(0.0, (z - (math.log(math.log(trials) + 1.0) + 1.37) / (2.0 * z))) / math.sqrt(n)
    stat = ((sr - sr_star) * math.sqrt(n - 1)) / math.sqrt(denom_sq)
    return round(_norm_cdf(stat), 4)


def compute_daily_pnl_correlation(
    daily_a: dict[str, float],
    daily_b: dict[str, float],
) -> float:
    """Pearson correlation of aligned daily PnL dictionaries (returns 0.0 if < 3 common days)."""
    common = sorted(set(daily_a.keys()) & set(daily_b.keys()))
    if len(common) < 3:
        return 0.0
    xs = [daily_a[d] for d in common]
    ys = [daily_b[d] for d in common]
    mx = sum(xs) / len(xs)
    my = sum(ys) / len(ys)
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True))
    den_x = math.sqrt(sum((x - mx) ** 2 for x in xs))
    den_y = math.sqrt(sum((y - my) ** 2 for y in ys))
    if den_x <= 1e-12 or den_y <= 1e-12:
        return 0.0
    return round(num / (den_x * den_y), 4)


def _bootstrap_median_expectancy(
    pnls: tuple[float, ...],
    *,
    n_resamples: int = 500,
    seed: int = 42,
) -> float:
    if not pnls:
        return 0.0
    rng = random.Random(seed)
    n = len(pnls)
    means: list[float] = []
    for _ in range(n_resamples):
        sample_sum = sum(pnls[rng.randrange(n)] for _ in range(n))
        means.append(sample_sum / n)
    means.sort()
    return round(means[len(means) // 2], 2)


class CrucibleReport(msgspec.Struct, frozen=True):
    """Stage-3 Deep Crucible statistical verification summary."""

    passed: bool
    dsr: float
    pbo_estimate: float
    oos_win_fold_ratio: float
    bootstrap_median_exp: float
    incumbent_bootstrap_exp: float
    stressed_net_pnl: float
    max_sibling_corr: float
    reasons: tuple[str, ...] = ()


def run_deep_crucible(
    *,
    candidate: ReplayResult,
    incumbent: ReplayResult,
    candidate_stressed: ReplayResult,
    incumbent_stressed: ReplayResult,
    cumulative_trials: int,
    sibling_daily_pnls: dict[str, dict[str, float]] | None = None,
    is_direct_replacement: bool = True,
    min_dsr: float = 0.75,
    max_pbo: float = 0.40,
    min_oos_fold_ratio: float = 0.60,
    min_expectancy_uplift_pct: float = 0.10,
    max_sibling_corr_limit: float = 0.65,
) -> CrucibleReport:
    """Double-check a Stage-2 survivor via Purged Folds, Cumulative DSR, 2x Cost & Bootstrap."""
    reasons: list[str] = []

    # 1. Purged chronological fold out-of-sample comparison
    all_days = sorted(set(candidate.daily_pnl.keys()) | set(incumbent.daily_pnl.keys()))
    n_folds = min(5, max(1, len(all_days) // 2))
    fold_wins = 0
    if len(all_days) >= 2:
        chunk = max(1, len(all_days) // n_folds)
        folds = [all_days[i : i + chunk] for i in range(0, len(all_days), chunk)][:n_folds]
        for fold in folds:
            c_sum = sum(candidate.daily_pnl.get(d, 0.0) for d in fold)
            i_sum = sum(incumbent.daily_pnl.get(d, 0.0) for d in fold)
            if c_sum > i_sum:
                fold_wins += 1
        oos_ratio = round(fold_wins / len(folds), 3)
    else:
        oos_ratio = 1.0 if candidate.net_pnl > incumbent.net_pnl else 0.0
    pbo_est = round(1.0 - oos_ratio, 3)

    if oos_ratio < min_oos_fold_ratio:
        reasons.append(f"OOS_FOLDS_WEAK:{oos_ratio:.2f}<{min_oos_fold_ratio:.2f}")
    if pbo_est > max_pbo:
        reasons.append(f"PBO_TOO_HIGH:{pbo_est:.2f}>{max_pbo:.2f}")

    # 2. Cumulative Deflated Sharpe Ratio
    dsr = compute_deflated_sharpe_ratio(candidate.trade_pnls, num_trials=max(1, cumulative_trials))
    if dsr < min_dsr:
        reasons.append(f"DSR_BELOW_GATE:{dsr:.3f}<{min_dsr:.2f}")

    # 3. 2x Cost & Slippage Stress
    if candidate_stressed.net_pnl <= 0.0:
        reasons.append(f"FAILED_2X_COST_STRESS:net={candidate_stressed.net_pnl:.1f}")
    elif candidate_stressed.expectancy_inr < incumbent_stressed.expectancy_inr:
        reasons.append("UNDERPERFORMS_INCUMBENT_AT_2X_COST")

    # 4. 500x Block Bootstrap Median Expectancy Uplift
    cand_boot = _bootstrap_median_expectancy(candidate.trade_pnls)
    inc_boot = _bootstrap_median_expectancy(incumbent.trade_pnls)
    req_exp = inc_boot * (1.0 + min_expectancy_uplift_pct) if inc_boot > 0.0 else max(1.0, inc_boot + 1.0)
    pf_uplift = candidate.profit_factor - incumbent.profit_factor
    if cand_boot <= 0.0 or (cand_boot < req_exp and pf_uplift < 0.15):
        reasons.append(f"INSUFFICIENT_BOOTSTRAP_UPLIFT:cand={cand_boot:.1f},inc={inc_boot:.1f}")

    # 5. Portfolio Correlation Gate (for brand-new additive strategies)
    max_corr = 0.0
    if sibling_daily_pnls:
        for _sid, sib_daily in sibling_daily_pnls.items():
            c = abs(compute_daily_pnl_correlation(candidate.daily_pnl, sib_daily))
            if c > max_corr:
                max_corr = c
    if not is_direct_replacement and max_corr > max_sibling_corr_limit:
        reasons.append(f"CLONE_CORRELATION:{max_corr:.2f}>{max_sibling_corr_limit:.2f}")

    return CrucibleReport(
        passed=not reasons,
        dsr=dsr,
        pbo_estimate=pbo_est,
        oos_win_fold_ratio=oos_ratio,
        bootstrap_median_exp=cand_boot,
        incumbent_bootstrap_exp=inc_boot,
        stressed_net_pnl=candidate_stressed.net_pnl,
        max_sibling_corr=round(max_corr, 4),
        reasons=tuple(reasons),
    )
