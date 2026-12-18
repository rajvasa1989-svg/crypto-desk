"""Cross-strategy thesis arbitrator and anti-whipsaw gate (Layer 3).

Ported from the institutional arbitration architecture to prevent contradictory
theses from fighting each other on the same underlying (e.g., short-vol Iron Condor
vs directional trend breakout, or mean-reversion fade vs trend breakout), eliminate
duplicate futures fee churn on the same coin, and enforce post-stop anti-whipsaw
cooldowns.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from strategy.staged_trade_manager import _MEAN_REVERSION_VETO_SET

DEFAULT_ANTI_WHIPSAW_COOLDOWN_MS = 15 * 60 * 1000

_STOP_EXIT_REASONS = frozenset(
    {
        "STOP_LOSS",
        "DAILY_LOSS_LIMIT",
        "TRAILING_STOP",
        "TRAIL_SL",
        "RUNNER_TRAIL_EXIT",
        "PAPER_PEAK_LOCK",
        "STRUCTURE_INVALIDATION",
    }
)


@dataclass(frozen=True)
class RecentExitContext:
    underlying: str
    strategy_id: str
    side: str
    family: str
    exit_reason: str
    closed_ts_ms: int


@dataclass(frozen=True)
class ArbitrationCandidate:
    strategy_id: str
    underlying: str
    instrument_type: str
    archetype: str
    side: str
    confidence: float = 0.5
    timeframe_sec: int = 900
    historical_expectancy_inr: float = 0.0
    payload: Any = None


@dataclass(frozen=True)
class ArbitrationRejection:
    candidate: ArbitrationCandidate
    reason: str


@dataclass
class ArbitrationResult:
    approved: list[ArbitrationCandidate] = field(default_factory=list)
    rejected: list[ArbitrationRejection] = field(default_factory=list)


_MEAN_REVERSION_TOKENS = (*_MEAN_REVERSION_VETO_SET, "mean_rev")


def classify_archetype_family(archetype: str) -> str:
    """Classify a strategy archetype or ID into a mutually exclusive thesis family."""
    key = (archetype or "").strip().lower()
    if "iron_condor" in key or "condor" in key or "short_vol" in key:
        return "SHORT_VOL"
    if any(tok in key for tok in _MEAN_REVERSION_TOKENS):
        return "MEAN_REVERSION"
    return "DIRECTIONAL_TREND"


def are_families_conflicting(family_a: str, family_b: str) -> bool:
    """Return True if two strategy thesis families contradict each other on the same coin."""
    if family_a == family_b:
        return False
    if family_a == "SHORT_VOL" or family_b == "SHORT_VOL":
        return True
    if {family_a, family_b} == {"DIRECTIONAL_TREND", "MEAN_REVERSION"}:
        return True
    return False


def _pos_attr(pos: Any, name: str, default: Any = "") -> Any:
    if isinstance(pos, dict):
        return pos.get(name, default)
    return getattr(pos, name, default)


def _check_single_position_conflict(
    candidate: ArbitrationCandidate,
    pos: Any,
    *,
    und: str,
    cand_family: str,
    cand_side: str,
    cand_inst: str,
    archetype_by_strategy: dict[str, str],
    defer_futures_flip: bool,
) -> str | None:
    pos_und = str(_pos_attr(pos, "underlying", "")).upper()
    if pos_und != und:
        return None
    pos_sid = str(_pos_attr(pos, "strategy_id", ""))
    pos_side = str(_pos_attr(pos, "side", "")).upper()
    pos_inst = str(_pos_attr(pos, "instrument_type", "FUTURES")).upper()

    if pos_sid == candidate.strategy_id:
        return f"ARB_ALREADY_OPEN:{und}:{pos_sid}"
    if pos_side and pos_side != cand_side:
        if defer_futures_flip and cand_inst == pos_inst == "FUTURES":
            return None  # Daemon checks conviction and risk before replacing exposure.
        return f"ARB_OPPOSING_DIRECTION:{und}:{cand_side}_VS_{pos_side}:{pos_sid}"

    open_arch = archetype_by_strategy.get(pos_sid, pos_sid)
    open_family = (
        "SHORT_VOL"
        if (pos_inst == "OPTIONS" and pos_side == "SELL" and "condor" in open_arch.lower())
        else classify_archetype_family(open_arch)
    )
    if are_families_conflicting(cand_family, open_family):
        code = "ARB_VOLATILITY_CONFLICT" if "SHORT_VOL" in (cand_family, open_family) else "ARB_REGIME_CONFLICT"
        return f"{code}:{und}:{cand_family}_VS_{open_family}:{pos_sid}"
    if cand_inst == "FUTURES" and pos_inst == "FUTURES":
        return f"ARB_DUPLICATE_FUTURES_THESIS:{und}:{pos_sid}"
    return None


def check_open_thesis_conflict(
    candidate: ArbitrationCandidate,
    open_positions: list[Any],
    archetype_by_strategy: dict[str, str],
    recent_exits_by_underlying: dict[str, RecentExitContext],
    now_ms: int,
    anti_whipsaw_ms: int = DEFAULT_ANTI_WHIPSAW_COOLDOWN_MS,
    defer_futures_flip: bool = False,
) -> str | None:
    """Check whether opening `candidate` conflicts with an open position or cooldown."""
    und = candidate.underlying.upper()
    cand_family = classify_archetype_family(candidate.archetype or candidate.strategy_id)
    cand_side = candidate.side.upper()
    cand_inst = candidate.instrument_type.upper()

    for pos in open_positions:
        conflict = _check_single_position_conflict(
            candidate,
            pos,
            und=und,
            cand_family=cand_family,
            cand_side=cand_side,
            cand_inst=cand_inst,
            archetype_by_strategy=archetype_by_strategy,
            defer_futures_flip=defer_futures_flip,
        )
        if conflict:
            return conflict

    last_exit = recent_exits_by_underlying.get(und)
    if last_exit is not None and (now_ms - last_exit.closed_ts_ms) < anti_whipsaw_ms:
        if last_exit.exit_reason.upper() in _STOP_EXIT_REASONS and (
            last_exit.side.upper() != cand_side or are_families_conflicting(cand_family, last_exit.family)
        ):
            rem_min = max(1, int((anti_whipsaw_ms - (now_ms - last_exit.closed_ts_ms) + 59_999) // 60_000))
            return f"ARB_POST_STOP_COOLDOWN:{und}:{rem_min}M_AFTER_{last_exit.strategy_id}"

    return None


def compute_arbitration_score(candidate: ArbitrationCandidate) -> float:
    """Composite conviction score prioritizing higher-TF, higher-expectancy setups."""
    conf = float(candidate.confidence) if candidate.confidence == candidate.confidence else 0.5
    type_bonus = 0.08 if candidate.instrument_type.upper() == "FUTURES" else 0.04
    tf_sec = int(candidate.timeframe_sec or 900)
    tf_bonus = 0.06 if tf_sec >= 14400 else (0.04 if tf_sec >= 3600 else (0.02 if tf_sec >= 900 else 0.0))
    exp = float(candidate.historical_expectancy_inr or 0.0)
    exp_bonus = max(-0.15, min(0.15, exp / 1500.0))
    return conf + type_bonus + tf_bonus + exp_bonus


def _find_selected_blocker(
    cand: ArbitrationCandidate, selected_on_und: list[ArbitrationCandidate]
) -> ArbitrationCandidate | None:
    cand_family = classify_archetype_family(cand.archetype or cand.strategy_id)
    for winner in selected_on_und:
        win_family = classify_archetype_family(winner.archetype or winner.strategy_id)
        if (
            winner.side.upper() != cand.side.upper()
            or are_families_conflicting(cand_family, win_family)
            or winner.instrument_type.upper() == cand.instrument_type.upper()
        ):
            return winner
    return None


def arbitrate_bar_candidates(
    candidates: list[ArbitrationCandidate],
    open_positions: list[Any],
    archetype_by_strategy: dict[str, str],
    recent_exits_by_underlying: dict[str, RecentExitContext],
    now_ms: int,
    anti_whipsaw_ms: int = DEFAULT_ANTI_WHIPSAW_COOLDOWN_MS,
    defer_futures_flip: bool = False,
) -> ArbitrationResult:
    """Batch-arbitrate simultaneous bar-close signals per underlying."""
    result = ArbitrationResult()
    by_underlying: dict[str, list[ArbitrationCandidate]] = {}
    for cand in candidates:
        by_underlying.setdefault(cand.underlying.upper(), []).append(cand)

    for und, group in by_underlying.items():
        viable: list[ArbitrationCandidate] = []
        for cand in group:
            conflict = check_open_thesis_conflict(
                cand,
                open_positions,
                archetype_by_strategy,
                recent_exits_by_underlying,
                now_ms,
                anti_whipsaw_ms=anti_whipsaw_ms,
                defer_futures_flip=defer_futures_flip,
            )
            if conflict:
                result.rejected.append(ArbitrationRejection(candidate=cand, reason=conflict))
            else:
                viable.append(cand)

        viable.sort(key=lambda c: (-round(compute_arbitration_score(c), 9), c.strategy_id))
        selected_on_und: list[ArbitrationCandidate] = []
        for cand in viable:
            blocker = _find_selected_blocker(cand, selected_on_und)
            if blocker is not None:
                result.rejected.append(
                    ArbitrationRejection(
                        candidate=cand,
                        reason=f"ARBITRATED_OUT_BY:{und}:{blocker.strategy_id}",
                    )
                )
            else:
                selected_on_und.append(cand)
                result.approved.append(cand)

    return result
