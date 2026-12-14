"""Layer 3: Strict TOML manifest schema for self-describing plug-and-play strategy cartridges."""

from __future__ import annotations

import tomllib
from pathlib import Path
from typing import Any

import msgspec

VALID_LIFECYCLE_STATES: frozenset[str] = frozenset({"SHADOW", "PAPER", "CANARY", "LIVE", "DRAINING", "QUARANTINED"})
VALID_INSTRUMENT_TYPES: frozenset[str] = frozenset({"FUTURES", "OPTIONS"})
VALID_TUNING_TIERS: frozenset[str] = frozenset({"micro", "structural"})


class ParamBound(msgspec.Struct, frozen=True):
    """Hard safety bounds and trust-region step cap for one tunable parameter."""

    min_val: float
    max_val: float
    step: float = 0.01
    max_step_pct: float = 0.15
    tier: str = "micro"  # micro (10d) | structural (20-30d)


class TuningSpec(msgspec.Struct, frozen=True):
    """Per-strategy 3-tier FineQuant auto-tuning and anti-choke constraints."""

    enabled: bool = True
    micro_min_sessions: int = 10
    micro_min_trades: int = 20
    structural_min_sessions: int = 20
    structural_min_trades: int = 35
    expiry_only: bool = False
    min_expiries: int = 8
    replay_lookback_sessions: int = 25
    cooldown_sessions: int = 10
    min_signal_retention_pct: float = 0.70
    max_filter_overlap_jaccard: float = 0.60
    max_active_filters: int = 2
    max_params_per_cycle: int = 2
    vol_scale_enabled: bool = True
    bounds: dict[str, ParamBound] = msgspec.field(default_factory=dict)
    filter_families: dict[str, str] = msgspec.field(default_factory=dict)


class StrategyManifest(msgspec.Struct, frozen=True):
    """Declarative metadata for one isolated strategy cartridge."""

    strategy_id: str
    underlying: str
    instrument_type: str = "FUTURES"
    entry_class: str = ""
    enabled: bool = True
    lifecycle_state: str = "PAPER"
    strike_spec: str = "PERP"
    timeframes_sec: tuple[int, ...] = (60,)
    needs_book: bool = False
    risk_group: str = ""
    parent_strategy_id: str = ""
    params: dict[str, Any] = msgspec.field(default_factory=dict)
    exit_plan: dict[str, float | int] = msgspec.field(default_factory=dict)
    tuning: TuningSpec = msgspec.field(default_factory=TuningSpec)

    @property
    def effective_risk_group(self) -> str:
        return (self.risk_group or self.underlying).upper()


def _validate_tuning_spec(sid: str, tuning: TuningSpec) -> TuningSpec:
    if tuning.micro_min_sessions < 1 or tuning.structural_min_sessions < 1:
        raise ValueError(f"Manifest {sid}: tuning min_sessions must be positive")
    if not (0.0 < tuning.min_signal_retention_pct <= 1.0):
        raise ValueError(f"Manifest {sid}: min_signal_retention_pct must be in (0, 1]")
    if not (0.0 < tuning.max_filter_overlap_jaccard <= 1.0):
        raise ValueError(f"Manifest {sid}: max_filter_overlap_jaccard must be in (0, 1]")
    if tuning.max_active_filters < 0 or tuning.max_params_per_cycle < 1:
        raise ValueError(f"Manifest {sid}: invalid max_active_filters/max_params_per_cycle")

    norm_bounds: dict[str, ParamBound] = {}
    for pname, b in tuning.bounds.items():
        tier = b.tier.strip().lower()
        if tier not in VALID_TUNING_TIERS:
            raise ValueError(f"Manifest {sid}: invalid tuning tier '{b.tier}' for '{pname}'")
        if b.min_val >= b.max_val:
            raise ValueError(f"Manifest {sid}: param '{pname}' min_val ({b.min_val}) >= max_val ({b.max_val})")
        if b.step <= 0.0 or not (0.0 < b.max_step_pct <= 1.0):
            raise ValueError(f"Manifest {sid}: invalid step/max_step_pct for '{pname}'")
        norm_bounds[pname] = ParamBound(
            min_val=float(b.min_val),
            max_val=float(b.max_val),
            step=float(b.step),
            max_step_pct=float(b.max_step_pct),
            tier=tier,
        )

    return TuningSpec(
        enabled=bool(tuning.enabled),
        micro_min_sessions=int(tuning.micro_min_sessions),
        micro_min_trades=int(tuning.micro_min_trades),
        structural_min_sessions=int(tuning.structural_min_sessions),
        structural_min_trades=int(tuning.structural_min_trades),
        expiry_only=bool(tuning.expiry_only),
        min_expiries=int(tuning.min_expiries),
        replay_lookback_sessions=int(tuning.replay_lookback_sessions),
        cooldown_sessions=int(tuning.cooldown_sessions),
        min_signal_retention_pct=float(tuning.min_signal_retention_pct),
        max_filter_overlap_jaccard=float(tuning.max_filter_overlap_jaccard),
        max_active_filters=int(tuning.max_active_filters),
        max_params_per_cycle=int(tuning.max_params_per_cycle),
        vol_scale_enabled=bool(tuning.vol_scale_enabled),
        bounds=norm_bounds,
        filter_families={str(k): str(v).lower() for k, v in tuning.filter_families.items()},
    )


def validate_manifest(manifest: StrategyManifest) -> StrategyManifest:
    """Validate and normalize a StrategyManifest, raising ValueError on invalid fields."""
    sid = manifest.strategy_id.strip()
    if not sid:
        raise ValueError("Manifest strategy_id must be non-empty")
    underlying = manifest.underlying.strip().upper()
    if not underlying:
        raise ValueError(f"Manifest {sid}: underlying must be non-empty")
    inst_type = manifest.instrument_type.strip().upper() or "FUTURES"
    if inst_type not in VALID_INSTRUMENT_TYPES:
        raise ValueError(
            f"Manifest {sid}: invalid instrument_type '{manifest.instrument_type}'; "
            f"expected one of {sorted(VALID_INSTRUMENT_TYPES)}"
        )
    state = manifest.lifecycle_state.strip().upper()
    if state not in VALID_LIFECYCLE_STATES:
        raise ValueError(
            f"Manifest {sid}: invalid lifecycle_state '{manifest.lifecycle_state}'; "
            f"expected one of {sorted(VALID_LIFECYCLE_STATES)}"
        )
    tfs = tuple(int(tf) for tf in manifest.timeframes_sec if int(tf) > 0)
    if not tfs:
        raise ValueError(f"Manifest {sid}: timeframes_sec must contain positive integers")
    norm_tuning = _validate_tuning_spec(sid, manifest.tuning)
    default_strike = "PERP" if inst_type == "FUTURES" else "ATM"
    return StrategyManifest(
        strategy_id=sid,
        underlying=underlying,
        instrument_type=inst_type,
        entry_class=manifest.entry_class.strip(),
        enabled=bool(manifest.enabled),
        lifecycle_state=state,
        strike_spec=manifest.strike_spec.strip().upper() or default_strike,
        timeframes_sec=tfs,
        needs_book=bool(manifest.needs_book),
        risk_group=manifest.risk_group.strip().upper(),
        parent_strategy_id=manifest.parent_strategy_id.strip(),
        params=dict(manifest.params),
        exit_plan=dict(manifest.exit_plan),
        tuning=norm_tuning,
    )


def load_manifest_toml(path: Path) -> StrategyManifest:
    """Load and validate a StrategyManifest from a .toml file."""
    raw = tomllib.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"Invalid TOML root in {path}")
    manifest = msgspec.convert(raw, type=StrategyManifest, strict=False)
    return validate_manifest(manifest)
