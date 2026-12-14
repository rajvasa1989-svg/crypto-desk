"""Layer 4: Per-strategy 3-tier FineQuant Auto-Tuner, Challenger Spawner & Atomic Rollback."""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import msgspec

from core.clock import now_ist, to_epoch_ms
from core.store import DeskStore
from core.utils import atomic_write_text
from execution.replay_engine import ReplayResult
from execution.research_crucible import (
    CrucibleReport,
    EarlyDecayEProcess,
    ResearchGraveyard,
    canonical_candidate_hash,
    run_deep_crucible,
    run_fast_auto_drop,
)
from strategy.manifest import ParamBound, StrategyManifest, TuningSpec, load_manifest_toml

EXIT_PLAN_KEYS: frozenset[str] = frozenset(
    {
        "sl_pct",
        "target_pct",
        "trail_activate_pct",
        "trail_step_pct",
        "max_hold_min",
        "max_spread_bps",
    }
)

CandidateEvaluator = Callable[[dict[str, float | int], float], ReplayResult]


class TuningDecision(msgspec.Struct, frozen=True):
    """Auditable outcome of one per-strategy auto-tuning evaluation cycle."""

    run_id: str
    strategy_id: str
    tier: str
    status: str  # SKIPPED_GATE | DROPPED | APPLIED_PAPER | SPAWNED_CHALLENGER | ROLLED_BACK
    candidate_hash: str = ""
    proposed_params: dict[str, float | int] = msgspec.field(default_factory=dict)
    reason: str = ""
    snapshot_path: str = ""
    challenger_path: str = ""
    trials_evaluated: int = 0
    trials_dropped: int = 0
    crucible: CrucibleReport | None = None


def _snap_param_value(val: float, bound: ParamBound, is_int: bool) -> float | int:
    clamped = max(bound.min_val, min(bound.max_val, val))
    steps = round((clamped - bound.min_val) / bound.step)
    snapped = bound.min_val + steps * bound.step
    snapped = max(bound.min_val, min(bound.max_val, snapped))
    if is_int:
        return int(round(snapped))
    return round(snapped, 6)


def generate_trust_region_candidates(
    current_params: dict[str, float | int],
    tuning: TuningSpec,
    *,
    tier: str = "micro",
    max_candidates: int = 24,
) -> list[dict[str, float | int]]:
    """Generate bounded local +/-max_step_pct neighbors mutating at most max_params_per_cycle."""
    eligible: list[tuple[str, ParamBound, float, bool]] = []
    for pname, bound in sorted(tuning.bounds.items()):
        if tier == "micro" and bound.tier != "micro":
            continue
        if pname not in current_params:
            continue
        raw_cur = current_params[pname]
        is_int = isinstance(raw_cur, int) and not isinstance(raw_cur, bool)
        eligible.append((pname, bound, float(raw_cur), is_int))

    if not eligible:
        return []

    deltas_by_param: dict[str, list[float | int]] = {}
    for pname, bound, cur, is_int in eligible:
        max_delta = max(bound.step, abs(cur) * bound.max_step_pct)
        raw_vals = [
            _snap_param_value(cur - max_delta, bound, is_int),
            _snap_param_value(cur + max_delta, bound, is_int),
        ]
        unique_vals = [v for v in dict.fromkeys(raw_vals) if v != current_params[pname]]
        if unique_vals:
            deltas_by_param[pname] = unique_vals

    candidates: list[dict[str, float | int]] = []
    seen_keys: set[str] = set()

    def _add(cand: dict[str, float | int]) -> None:
        key = json.dumps(cand, sort_keys=True)
        if key not in seen_keys and cand != current_params:
            seen_keys.add(key)
            candidates.append(cand)

    # 1-parameter local moves
    for pname, vals in deltas_by_param.items():
        for v in vals:
            cand = dict(current_params)
            cand[pname] = v
            _add(cand)

    # 2-parameter local moves (respecting max_params_per_cycle)
    if tuning.max_params_per_cycle >= 2:
        pnames = list(deltas_by_param.keys())
        for i, p1 in enumerate(pnames):
            for p2 in pnames[i + 1 :]:
                for v1 in deltas_by_param[p1]:
                    for v2 in deltas_by_param[p2]:
                        if len(candidates) >= max_candidates:
                            return candidates[:max_candidates]
                        cand = dict(current_params)
                        cand[p1] = v1
                        cand[p2] = v2
                        _add(cand)

    return candidates[:max_candidates]


def _upsert_toml_section(text: str, section: str, values: dict[str, Any]) -> str:
    """Atomically upsert scalar key = value pairs under a [section] table in TOML text."""
    if not values:
        return text
    header = f"[{section}]"
    lines = text.splitlines()
    start_idx: int | None = None
    end_idx: int = len(lines)
    for idx, line in enumerate(lines):
        stripped = line.strip()
        if stripped == header:
            start_idx = idx
            continue
        if start_idx is not None and stripped.startswith("[") and stripped.endswith("]"):
            end_idx = idx
            break

    def _fmt(v: Any) -> str:
        if isinstance(v, bool):
            return "true" if v else "false"
        if isinstance(v, (int, float)):
            return str(v)
        return json.dumps(str(v))

    if start_idx is None:
        block = ["", header] + [f"{k} = {_fmt(v)}" for k, v in sorted(values.items())]
        return "\n".join(lines + block).rstrip() + "\n"

    sec_lines = lines[start_idx + 1 : end_idx]
    updated_keys: set[str] = set()
    new_sec_lines: list[str] = []
    for ln in sec_lines:
        matched = False
        for k, v in values.items():
            if re.match(rf"^\s*{re.escape(k)}\s*=", ln):
                new_sec_lines.append(f"{k} = {_fmt(v)}")
                updated_keys.add(k)
                matched = True
                break
        if not matched:
            new_sec_lines.append(ln)
    for k, v in sorted(values.items()):
        if k not in updated_keys:
            new_sec_lines.append(f"{k} = {_fmt(v)}")

    rebuilt = lines[: start_idx + 1] + new_sec_lines + lines[end_idx:]
    return "\n".join(rebuilt).rstrip() + "\n"


def _apply_params_to_toml_text(text: str, updates: dict[str, float | int]) -> str:
    ep_updates = {k: v for k, v in updates.items() if k in EXIT_PLAN_KEYS}
    param_updates = {k: v for k, v in updates.items() if k not in EXIT_PLAN_KEYS}
    out = _upsert_toml_section(text, "exit_plan", ep_updates)
    out = _upsert_toml_section(out, "params", param_updates)
    return out


class PerStrategyAutoTuner:
    """Autonomous per-strategy FineQuant tuner with graveyard, slot caps & atomic rollback."""

    def __init__(
        self,
        store: DeskStore,
        plugins_dir: Path,
        *,
        snapshots_dir: Path | None = None,
        max_challengers_per_underlying: int = 2,
    ) -> None:
        self.store = store
        self.plugins_dir = Path(plugins_dir)
        self.snapshots_dir = (
            Path(snapshots_dir)
            if snapshots_dir is not None
            else (self.plugins_dir.parent.parent / "snapshots" / "tuning_history")
        )
        self.max_challengers_per_underlying = max_challengers_per_underlying
        self.graveyard = ResearchGraveyard(store)

    def _toml_path_for(self, strategy_id: str) -> Path | None:
        p1 = self.plugins_dir / f"{strategy_id}.toml"
        if p1.is_file():
            return p1
        p2 = self.plugins_dir / strategy_id / "manifest.toml"
        if p2.is_file():
            return p2
        return None

    def count_challengers(self, underlying: str) -> int:
        """Count active auto-spawned challenger manifests for one underlying."""
        sym = underlying.strip().upper()
        count = 0
        if not self.plugins_dir.is_dir():
            return 0
        for toml in self.plugins_dir.glob("*.toml"):
            try:
                m = load_manifest_toml(toml)
                if m.underlying == sym and m.parent_strategy_id and m.enabled:
                    count += 1
            except Exception:
                continue
        return count

    def check_data_gate(
        self,
        manifest: StrategyManifest,
        *,
        sessions_available: int,
        live_trades_count: int,
        tier: str = "micro",
        sessions_since_last_tune: int | None = None,
    ) -> tuple[bool, str]:
        """Enforce MAX(sessions, trades) gate + cooldown before any tuning run."""
        t = manifest.tuning
        if not t.enabled:
            return False, "TUNING_DISABLED"
        if sessions_since_last_tune is not None and sessions_since_last_tune < t.cooldown_sessions:
            return False, f"COOLDOWN:{sessions_since_last_tune}/{t.cooldown_sessions}_SESSIONS"

        if tier == "structural":
            req_s = t.min_expiries if t.expiry_only else t.structural_min_sessions
            req_t = t.min_expiries if t.expiry_only else t.structural_min_trades
        else:
            req_s = t.min_expiries if t.expiry_only else t.micro_min_sessions
            req_t = t.min_expiries if t.expiry_only else t.micro_min_trades

        if sessions_available < req_s:
            return False, f"INSUFFICIENT_SESSIONS:{sessions_available}/{req_s}"
        if live_trades_count < req_t:
            return False, f"INSUFFICIENT_TRADES:{live_trades_count}/{req_t}"
        return True, "OK"

    def check_early_decay(
        self,
        recent_pnls: list[float],
        *,
        alpha: float = 0.01,
        min_trades: int = 8,
    ) -> tuple[bool, float]:
        """Run anytime-valid e-process to detect genuine early strategy decay."""
        proc = EarlyDecayEProcess(alpha=alpha, min_trades=min_trades, bet_fraction=0.35)
        triggered = proc.evaluate_series(recent_pnls)
        return triggered, round(proc.e_value, 2)

    def _record_tuning_run(
        self,
        decision: TuningDecision,
        *,
        incumbent_metrics: dict[str, Any],
        candidate_metrics: dict[str, Any],
        validation_info: dict[str, Any],
    ) -> None:
        self.store.execute(
            """
            INSERT INTO tuning_runs (
                run_id, strategy_id, tier, status, candidate_hash, params_json,
                incumbent_metrics_json, candidate_metrics_json, validation_json,
                snapshot_path, ts_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                decision.run_id,
                decision.strategy_id,
                decision.tier,
                decision.status,
                decision.candidate_hash,
                json.dumps(decision.proposed_params, sort_keys=True),
                json.dumps(incumbent_metrics, sort_keys=True),
                json.dumps(candidate_metrics, sort_keys=True),
                json.dumps(validation_info, sort_keys=True),
                decision.snapshot_path,
                to_epoch_ms(now_ist()),
            ),
        )

    def evaluate_candidates(
        self,
        *,
        manifest: StrategyManifest,
        current_params: dict[str, float | int],
        incumbent_result: ReplayResult,
        incumbent_stressed: ReplayResult,
        evaluator: CandidateEvaluator,
        sessions_available: int,
        live_trades_count: int,
        tier: str = "micro",
        sessions_since_last_tune: int | None = None,
        sibling_daily_pnls: dict[str, dict[str, float]] | None = None,
        apply_mode: str = "paper",
        min_dsr: float = 0.75,
        max_candidates: int = 24,
    ) -> TuningDecision:
        """Run the full 3-tier Lab pipeline: Gate -> Fast Auto-Drop -> Crucible -> Apply/Spawn."""
        run_id = f"tune_{uuid.uuid4().hex[:10]}"
        sid = manifest.strategy_id
        inc_summary = {
            "trades": incumbent_result.executed_trades_count,
            "net_pnl": incumbent_result.net_pnl,
            "pf": incumbent_result.profit_factor,
            "exp": incumbent_result.expectancy_inr,
        }

        gate_ok, gate_reason = self.check_data_gate(
            manifest,
            sessions_available=sessions_available,
            live_trades_count=live_trades_count,
            tier=tier,
            sessions_since_last_tune=sessions_since_last_tune,
        )
        if not gate_ok:
            dec = TuningDecision(
                run_id=run_id,
                strategy_id=sid,
                tier=tier,
                status="SKIPPED_GATE",
                reason=gate_reason,
            )
            self._record_tuning_run(
                dec,
                incumbent_metrics=inc_summary,
                candidate_metrics={},
                validation_info={"gate": gate_reason},
            )
            return dec

        candidates = generate_trust_region_candidates(
            current_params,
            manifest.tuning,
            tier=tier,
            max_candidates=max_candidates,
        )
        evaluated = 0
        dropped = 0
        best_tuple: tuple[float, float, str, dict[str, float | int], ReplayResult, CrucibleReport] | None = None
        prior_trials = self.graveyard.total_trials(sid)

        for cand_params in candidates:
            chash = canonical_candidate_hash(sid, cand_params)
            if self.graveyard.is_buried(sid, chash):
                continue
            evaluated += 1
            cand_res = evaluator(cand_params, 1.0)
            fast = run_fast_auto_drop(
                cand_res,
                incumbent_result,
                manifest.tuning,
                min_trades_override=min(
                    manifest.tuning.micro_min_trades,
                    max(5, incumbent_result.executed_trades_count // 2),
                ),
            )
            if not fast.passed:
                dropped += 1
                self.graveyard.record_drop(
                    strategy_id=sid,
                    candidate_hash=chash,
                    params=cand_params,
                    drop_stage="FAST_DROP",
                    drop_reason=fast.drop_reason,
                    trades_count=cand_res.executed_trades_count,
                    net_pnl=cand_res.net_pnl,
                    profit_factor=cand_res.profit_factor,
                )
                continue

            cand_2x = evaluator(cand_params, 2.0)
            crucible = run_deep_crucible(
                candidate=cand_res,
                incumbent=incumbent_result,
                candidate_stressed=cand_2x,
                incumbent_stressed=incumbent_stressed,
                cumulative_trials=prior_trials + evaluated,
                sibling_daily_pnls=sibling_daily_pnls,
                is_direct_replacement=True,
                min_dsr=min_dsr,
            )
            if not crucible.passed:
                dropped += 1
                self.graveyard.record_drop(
                    strategy_id=sid,
                    candidate_hash=chash,
                    params=cand_params,
                    drop_stage="CRUCIBLE",
                    drop_reason=";".join(crucible.reasons),
                    trades_count=cand_res.executed_trades_count,
                    net_pnl=cand_res.net_pnl,
                    profit_factor=cand_res.profit_factor,
                )
                continue

            score_key = (crucible.bootstrap_median_exp, crucible.dsr)
            if best_tuple is None or score_key > (best_tuple[0], best_tuple[1]):
                best_tuple = (
                    crucible.bootstrap_median_exp,
                    crucible.dsr,
                    chash,
                    cand_params,
                    cand_res,
                    crucible,
                )

        if best_tuple is None:
            dec = TuningDecision(
                run_id=run_id,
                strategy_id=sid,
                tier=tier,
                status="DROPPED",
                reason="NO_CANDIDATE_PASSED_CRUCIBLE",
                trials_evaluated=evaluated,
                trials_dropped=dropped,
            )
            self._record_tuning_run(
                dec,
                incumbent_metrics=inc_summary,
                candidate_metrics={},
                validation_info={"evaluated": evaluated, "dropped": dropped},
            )
            return dec

        _, _, win_hash, win_params, win_res, win_crucible = best_tuple
        cand_summary = {
            "trades": win_res.executed_trades_count,
            "net_pnl": win_res.net_pnl,
            "pf": win_res.profit_factor,
            "exp": win_res.expectancy_inr,
        }
        val_summary = {
            "dsr": win_crucible.dsr,
            "pbo": win_crucible.pbo_estimate,
            "oos_win_fold_ratio": win_crucible.oos_win_fold_ratio,
            "bootstrap_median_exp": win_crucible.bootstrap_median_exp,
            "stressed_net_pnl": win_crucible.stressed_net_pnl,
        }

        toml_path = self._toml_path_for(sid)
        snapshot_path_str = ""
        challenger_path_str = ""
        status = "DRY_RUN_PASS"
        reason = "PASSED_CRUCIBLE"

        if apply_mode != "dry_run" and toml_path is not None:
            orig_text = toml_path.read_text(encoding="utf-8")
            spawn_challenger = manifest.lifecycle_state == "LIVE" or apply_mode == "challenger"
            if spawn_challenger:
                active_ch = self.count_challengers(manifest.underlying)
                if active_ch >= self.max_challengers_per_underlying:
                    status = "DROPPED"
                    reason = f"TOURNAMENT_SLOT_CAP:{active_ch}/{self.max_challengers_per_underlying}"
                else:
                    challenger_id = f"{sid}__ch_{win_hash[:6]}"
                    challenger_toml = self.plugins_dir / f"{challenger_id}.toml"
                    ch_text = re.sub(
                        r'^strategy_id\s*=\s*"[^"]*"',
                        f'strategy_id = "{challenger_id}"',
                        orig_text,
                        count=1,
                        flags=re.MULTILINE,
                    )
                    ch_text = re.sub(
                        r'^lifecycle_state\s*=\s*"[^"]*"',
                        'lifecycle_state = "PAPER"',
                        ch_text,
                        count=1,
                        flags=re.MULTILINE,
                    )
                    if not re.search(r"^parent_strategy_id\s*=", ch_text, flags=re.MULTILINE):
                        ch_text = f'parent_strategy_id = "{sid}"\n' + ch_text
                    ch_text = _apply_params_to_toml_text(ch_text, win_params)
                    atomic_write_text(challenger_toml, ch_text)
                    challenger_path_str = str(challenger_toml)
                    status = "SPAWNED_CHALLENGER"
                    reason = f"Spawned PAPER challenger {challenger_id}"
            else:
                self.snapshots_dir.mkdir(parents=True, exist_ok=True)
                snap_file = self.snapshots_dir / f"{sid}_{to_epoch_ms(now_ist())}.toml"
                atomic_write_text(snap_file, orig_text)
                snapshot_path_str = str(snap_file)
                updated_text = _apply_params_to_toml_text(orig_text, win_params)
                atomic_write_text(toml_path, updated_text)
                status = "APPLIED_PAPER"
                reason = f"Updated {toml_path.name} with verified params"

        dec = TuningDecision(
            run_id=run_id,
            strategy_id=sid,
            tier=tier,
            status=status,
            candidate_hash=win_hash,
            proposed_params=win_params,
            reason=reason,
            snapshot_path=snapshot_path_str,
            challenger_path=challenger_path_str,
            trials_evaluated=evaluated,
            trials_dropped=dropped,
            crucible=win_crucible,
        )
        self._record_tuning_run(
            dec,
            incumbent_metrics=inc_summary,
            candidate_metrics=cand_summary,
            validation_info=val_summary,
        )
        return dec

    def rollback_strategy(self, strategy_id: str) -> dict[str, Any]:
        """Restore the latest pre-tune TOML snapshot for strategy_id."""
        rows = self.store.query(
            "SELECT run_id, snapshot_path FROM tuning_runs "
            "WHERE strategy_id = ? AND snapshot_path != '' ORDER BY ts_ms DESC LIMIT 1",
            (strategy_id,),
        )
        if not rows:
            return {"ok": False, "error": f"No tuning snapshot found for {strategy_id}"}
        snap = Path(str(rows[0]["snapshot_path"]))
        toml_path = self._toml_path_for(strategy_id)
        if not snap.is_file() or toml_path is None:
            return {"ok": False, "error": f"Snapshot or manifest missing for {strategy_id}"}
        atomic_write_text(toml_path, snap.read_text(encoding="utf-8"))
        dec = TuningDecision(
            run_id=f"rb_{uuid.uuid4().hex[:10]}",
            strategy_id=strategy_id,
            tier="rollback",
            status="ROLLED_BACK",
            reason=f"Restored snapshot {snap.name}",
            snapshot_path=str(snap),
        )
        self._record_tuning_run(
            dec,
            incumbent_metrics={},
            candidate_metrics={},
            validation_info={"restored_from": str(snap)},
        )
        return {"ok": True, "strategy_id": strategy_id, "restored_from": str(snap)}

    def check_post_tune_rollback(
        self,
        strategy_id: str,
        post_tune_pnls: list[float],
        *,
        min_trades: int = 10,
    ) -> dict[str, Any]:
        """Auto-rollback a strategy if post-tune trades trigger e-process decay with net loss."""
        if len(post_tune_pnls) < min_trades or sum(post_tune_pnls) >= 0.0:
            return {"rolled_back": False, "reason": "HEALTHY_OR_COLLECTING"}
        triggered, e_val = self.check_early_decay(post_tune_pnls, min_trades=min_trades)
        if not triggered:
            return {"rolled_back": False, "e_value": e_val, "reason": "NO_DECAY"}
        rb = self.rollback_strategy(strategy_id)
        return {"rolled_back": bool(rb.get("ok")), "e_value": e_val, **rb}

    def lab_status_snapshot(self, *, limit: int = 30) -> dict[str, Any]:
        """JSON-serializable Research Lab & Auto-Tuner status for Dashboard Tab 5."""
        runs = self.store.query(
            "SELECT * FROM tuning_runs ORDER BY ts_ms DESC LIMIT ?",
            (limit,),
        )
        gy_counts = self.store.query(
            "SELECT strategy_id, COUNT(*) AS dropped_count FROM research_graveyard "
            "GROUP BY strategy_id ORDER BY strategy_id"
        )
        recent_drops = self.graveyard.recent_drops(limit=25)
        challengers: list[dict[str, Any]] = []
        if self.plugins_dir.is_dir():
            for toml in sorted(self.plugins_dir.glob("*.toml")):
                try:
                    m = load_manifest_toml(toml)
                    if m.parent_strategy_id:
                        challengers.append(
                            {
                                "strategy_id": m.strategy_id,
                                "parent_strategy_id": m.parent_strategy_id,
                                "underlying": m.underlying,
                                "lifecycle_state": m.lifecycle_state,
                                "enabled": m.enabled,
                            }
                        )
                except Exception:
                    continue
        return {
            "runs": runs,
            "graveyard_counts": {r["strategy_id"]: r["dropped_count"] for r in gy_counts},
            "recent_drops": recent_drops,
            "challengers": challengers,
        }
