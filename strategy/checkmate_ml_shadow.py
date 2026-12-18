"""Read-only Shadow Checkmate observer for Delta Exchange India ML v6 (12h Swing).

Design contract:
- STRICTLY SHADOW-ONLY: never blocks, sizes, modifies, or routes live/paper orders.
- Explicitly tagged `ml_training_checkmate` / `CHECKMATE_ML_V6` for 10-15 day live parity
  and disagreement auditing against higher-frequency desk strategies.
- Scoped strictly to the 7 validated crypto alts (XRP, DOGE, LTC, SOL, AAVE, ETH, ZEC).
  Excludes BTCUSD (negative standalone slot contribution in v5), XAUTUSD, SLVONUSD, OILUSD.
- Auto-loads exported v6 models from `research/kaggle_delta_ml/output_v6/models_v6/` when present;
  reports the scoring source, missing inputs and reason for each fallback or skipped comparison.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import subprocess
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from core.clock import now_ms

logger = logging.getLogger(__name__)

BAR_MS = 43_200_000
CHECKMATE_SOURCE = "ml_training_checkmate"
CHECKMATE_TAG = "CHECKMATE_ML_V6"
CHECKMATE_ALTS = frozenset({"XRP", "DOGE", "LTC", "SOL", "AAVE", "ETH", "ZEC"})


@dataclass(slots=True)
class CheckmateResult:
    """Single shadow-only checkmate comparison against a desk strategy signal."""

    tag: str
    source: str
    mode: str
    model_status: str
    strategy_id: str
    underlying: str
    desk_side: str
    ml_bias: str  # BULL | BEAR | NEUTRAL
    verdict: str  # CONFIRM | DISAGREE | NEUTRAL | SKIPPED_*
    ml_score: float
    ts_ms: int
    note: str = ""
    bar_close_ms: int | None = None
    book: str = "UNKNOWN"
    desk_direction: str = "UNKNOWN"
    missing_features: tuple[str, ...] = ()
    fallback_reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class CheckmateMLShadow:
    """Lightweight, non-blocking shadow observer comparing desk entries vs ML v6 12h swing bias."""

    def __init__(
        self,
        *,
        models_dir: Path | str | None = None,
        shadow_store: Any = None,
        background: bool = False,
        jsonl_path: Path | str | None = None,
    ) -> None:
        base_dir = Path(__file__).resolve().parent.parent
        self.models_dir = Path(models_dir or (base_dir / "research" / "kaggle_delta_ml" / "output_v6" / "models_v6"))
        self.shadow_store = shadow_store
        self.jsonl_path = Path(jsonl_path or (base_dir / "data" / "checkmate_ml_v6_shadow.jsonl"))
        self._manifest: dict[str, Any] = {}
        self._scaler: Any = None
        self._lgb: Any = None
        self._cb: Any = None
        self._weights_loaded = False
        self._load_reason = "WEIGHTS_UNAVAILABLE"
        self._batch: tuple[int, dict[str, tuple[float, str]]] = (0, {})
        self._thresholds: dict[str, dict[str, float]] = {}
        self._background = background
        if background:
            self._load_reason = "WAITING_FOR_CLOSED_BAR"
        else:
            self._try_load_weights()

    def refresh(self, history: Path, ts_ms: int) -> None:
        """Score one complete bar off the trading thread. Publish all seven scores atomically."""
        root = Path(__file__).resolve().parents[1]
        python = root / "research/.venv-checkmate/bin/python"
        boundary = ts_ms // BAR_MS * BAR_MS
        if not python.is_file():
            raise FileNotFoundError("Missing Checkmate worker. See requirements-checkmate.txt")
        proc = subprocess.run(
            [
                str(python),
                "-m",
                "strategy.checkmate_worker",
                str(self.models_dir.resolve()),
                str(history.resolve()),
                str(boundary // 1000),
            ],
            cwd=root,
            capture_output=True,
            text=True,
            timeout=90,
            check=False,
        )
        if proc.returncode:
            raise RuntimeError(proc.stderr[-500:])
        batch = json.loads(proc.stdout)
        if batch["bar_close_ms"] != boundary or set(batch["scores"]) != CHECKMATE_ALTS:
            raise ValueError("Invalid V6 bar or universe")
        scores = {}
        for symbol, (value, bias) in batch["scores"].items():
            if not -1 <= value <= 1 or bias not in {"BULL", "BEAR", "NEUTRAL"}:
                raise ValueError("Invalid V6 result")
            scores[symbol] = (value, bias)
        self._thresholds = batch["thresholds"]
        if self.shadow_store is not None:
            try:
                self.shadow_store.execute(
                    "INSERT INTO events (topic, payload_json, ts_ms) SELECT 'CHECKMATE_FORECAST', ?, ? "
                    "WHERE NOT EXISTS (SELECT 1 FROM events WHERE topic='CHECKMATE_FORECAST' "
                    "AND ts_ms >= ? AND ts_ms < ?)",
                    (json.dumps({"bar_close_ms": boundary, "scores": scores}), now_ms(), boundary, boundary + BAR_MS),
                )
            except Exception:
                logger.exception("Cannot archive Checkmate forecast")
        self._batch = (boundary, scores)
        self._load_reason = "WAITING_FOR_CLOSED_BAR"
        logger.info("Checkmate V6 scored %d symbols through %d", len(scores), boundary)

    def dashboard_snapshot(self) -> dict[str, Any]:
        """Return the last batch with its own time, even during an overdue refresh."""
        boundary, scores = self._batch
        return {"bar_close_ms": boundary or None, "scores": scores, "thresholds": self._thresholds}

    async def refresh_loop(self, history: Path) -> None:
        while True:
            ts = now_ms()
            if self._batch[0] != ts // BAR_MS * BAR_MS:
                try:
                    await asyncio.to_thread(self.refresh, history, ts)
                except Exception as exc:
                    self._load_reason = "V6_WORKER_FAILED"
                    logger.warning("Checkmate V6 unavailable: %s", exc)
                    await asyncio.sleep(300)
                    continue
            await asyncio.sleep(max(1, (self._batch[0] + BAR_MS - now_ms()) / 1000))

    @property
    def model_status(self) -> str:
        if self._background:
            return "V6_LIVE_WEIGHTS" if self._batch[0] == now_ms() // BAR_MS * BAR_MS else self._load_reason
        return "V6_LIVE_WEIGHTS" if self._weights_loaded else self._load_reason

    def _try_load_weights(self) -> None:
        manifest_path = self.models_dir / "v6_manifest.json"
        scaler_path = self.models_dir / "global_scaler_12h.joblib"
        lgb_path = self.models_dir / "global_lgb_12h.joblib"
        cb_path = self.models_dir / "global_cb_12h.cbm"
        if not (manifest_path.is_file() and scaler_path.is_file() and lgb_path.is_file() and cb_path.is_file()):
            return
        try:
            import joblib

            self._manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            self._scaler = joblib.load(scaler_path)
            self._lgb = joblib.load(lgb_path)
            from catboost import CatBoostClassifier

            self._cb = CatBoostClassifier()
            self._cb.load_model(str(cb_path))
            if (
                self._manifest.get("hours_per_bar") != 12
                or self._manifest.get("horizon_bars") != 3
                or self._cb.feature_names_ != [*self._manifest["features"], "sym"]
                or list(self._cb.classes_) != [0, 1, 2]
                or list(self._lgb.classes_) != [0, 1, 2]
                or self._lgb.n_features_in_ != 17
                or self._scaler.n_features_in_ != 16
            ):
                raise ValueError("Incompatible V6 ensemble")
            self._weights_loaded = True
            logger.info("%s loaded v6 weights from %s", CHECKMATE_TAG, self.models_dir)
        except Exception as exc:
            logger.warning("%s failed loading v6 weights (%s); using shadow heuristic", CHECKMATE_TAG, exc)
            self._weights_loaded = False
            self._load_reason = "WEIGHT_LOAD_FAILED"

    def _score_heuristic(self, feats: dict[str, float]) -> tuple[float, str]:
        """Causal fallback directional bias score ([-1, +1]) while awaiting Kaggle v6 weights."""

        def _g(key: str) -> float:
            v = float(feats.get(key) or 0.0)
            return v if math.isfinite(v) else 0.0

        # Mirrors v5 12h swing mechanics: lean against extreme crowding/funding, respect BTC regime & absorption
        crowding = _g("funding_zscore") * _g("oi_zscore")
        ret_mom = _g("ret_1h") + 0.5 * _g("ret_4h")
        basis_z = _g("basis_z")
        btc_gap = _g("btc_1h_gap")
        raw = (
            (-0.30 * math.tanh(crowding * 0.4))
            + (0.25 * math.tanh(btc_gap * 120.0))
            + (0.20 * math.tanh(ret_mom * 40.0))
            - (0.15 * math.tanh(basis_z * 0.5))
        )
        score = max(-1.0, min(1.0, round(raw, 4)))
        if score >= 0.18:
            return score, "BULL"
        if score <= -0.18:
            return score, "BEAR"
        return score, "NEUTRAL"

    def _score_v6_models(self, underlying: str, feats: dict[str, float]) -> tuple[float, str] | None:
        if not self._weights_loaded or not self._manifest:
            return None
        try:
            import numpy as np

            sym = f"{underlying.upper()}USD"
            feat_cols: list[str] = list(self._manifest.get("features") or [])
            sym2id: dict[str, int] = dict(self._manifest.get("sym2id") or {})
            if not feat_cols or sym not in sym2id:
                return None
            row = np.array([[float(feats[c]) for c in feat_cols]], dtype=np.float32)
            row_sc = np.clip(self._scaler.transform(row), -5.0, 5.0).astype(np.float32)
            s_col = np.array([[float(sym2id[sym])]], dtype=np.float32)
            import pandas as pd

            p_lgb = self._lgb.predict_proba(np.hstack([row_sc, s_col]), num_threads=1)[0]
            cb_df = pd.DataFrame(row_sc, columns=feat_cols)
            cb_df["sym"] = sym
            p_cb = self._cb.predict_proba(cb_df, thread_count=1)[0]
            score = float(0.5 * (p_lgb[2] - p_lgb[0]) + 0.5 * (p_cb[2] - p_cb[0]))
            th = self._manifest["thresholds_q05_blend"][sym]
            med, hi, lo = float(th["median"]), float(th["q95_long"]), float(th["q05_short"])
            if not -1 <= score <= 1 or not lo < 0 < hi:
                return None
            sc_c = score - med
            if not math.isfinite(sc_c):
                return None
            if sc_c >= hi and hi > 0:
                bias = "BULL"
            elif sc_c <= lo and lo < 0:
                bias = "BEAR"
            else:
                bias = "NEUTRAL"
            return round(score, 4), bias
        except Exception as exc:
            logger.debug("%s v6 inference failed for %s: %s", CHECKMATE_TAG, underlying, exc)
            return None

    def observe(
        self,
        *,
        strategy_id: str,
        underlying: str,
        side: str,
        features: dict[str, float],
        ts_ms: int | None = None,
        direction: str | None = None,
        book: str = "UNKNOWN",
    ) -> CheckmateResult:
        """Record a read-only checkmate comparison without blocking or mutating any order."""
        u = underlying.upper().strip()
        desk_side = side.upper().strip()
        clean = {}
        for key, value in features.items():
            try:
                number = float(value)
            except (TypeError, ValueError, OverflowError):
                continue
            if math.isfinite(number):
                clean[key] = number
        desk_dir = (direction or "").upper().strip()
        if not desk_dir and desk_side in {"BUY", "SELL"}:
            # Option order side alone cannot distinguish a long call from a long put.
            delta = clean.get("opt_delta", 0.0) if "_opt_" in strategy_id.lower() else 1.0
            if delta and "condor" not in strategy_id.lower():
                desk_dir = "BULL" if (desk_side == "BUY") == (delta > 0) else "BEAR"
        if desk_dir not in {"BULL", "BEAR"}:
            desk_dir = "UNKNOWN"
        eval_ts = int(ts_ms if ts_ms is not None else now_ms())

        if u not in CHECKMATE_ALTS:
            return CheckmateResult(
                tag=CHECKMATE_TAG,
                source=CHECKMATE_SOURCE,
                mode="SHADOW_ONLY",
                model_status=self.model_status,
                strategy_id=strategy_id,
                underlying=u,
                desk_side=desk_side,
                ml_bias="NEUTRAL",
                verdict="SKIPPED_UNIVERSE",
                ml_score=0.0,
                ts_ms=eval_ts,
                note="Excluded from 7-alt shadow checkmate (BTC/RWA/OIL)",
            )

        heuristic_cols = ("funding_zscore", "oi_zscore", "ret_1h", "ret_4h", "basis_z", "btc_1h_gap")
        columns = self._manifest.get("features") or ()
        missing = set(columns).difference(clean)
        scored = None
        bar_close, scores = self._batch
        if self._background:
            if bar_close == eval_ts // BAR_MS * BAR_MS and u in scores:
                scored = scores[u]
                reason = ""
            else:
                reason = self._load_reason if not scores or self._load_reason == "V6_WORKER_FAILED" else "STALE_V6_BAR"
        elif not self._weights_loaded:
            reason = self._load_reason
        elif not columns:
            reason = "INVALID_MANIFEST"
        elif f"{u}USD" not in (self._manifest.get("sym2id") or {}):
            reason = "UNSUPPORTED_SYMBOL"
        elif missing:
            reason = "INCOMPLETE_MODEL_INPUT"
        else:
            scored = self._score_v6_models(u, clean)
            reason = "" if scored is not None else "INFERENCE_FAILED"

        if scored is not None:
            ml_score, ml_bias = scored
            status = "V6_LIVE_WEIGHTS"
        elif absent := set(heuristic_cols).difference(clean):
            missing.update(absent)
            ml_score, ml_bias = 0.0, "NEUTRAL"
            status = "INSUFFICIENT_FEATURES"
        else:
            ml_score, ml_bias = self._score_heuristic(clean)
            status = "SHADOW_HEURISTIC"

        if desk_dir == "UNKNOWN":
            verdict = "SKIPPED_DIRECTION"
        elif status == "INSUFFICIENT_FEATURES":
            verdict = "SKIPPED_FEATURES"
        elif ml_bias == "NEUTRAL":
            verdict = "NEUTRAL"
        elif ml_bias == desk_dir:
            verdict = "CONFIRM"
        else:
            verdict = "DISAGREE"

        res = CheckmateResult(
            tag=CHECKMATE_TAG,
            source=CHECKMATE_SOURCE,
            mode="SHADOW_ONLY",
            model_status=status,
            bar_close_ms=bar_close if scored and self._background else None,
            desk_direction=desk_dir,
            book=book,
            missing_features=tuple(sorted(missing)),
            fallback_reason=reason,
            strategy_id=strategy_id,
            underlying=u,
            desk_side=desk_side,
            ml_bias=ml_bias,
            verdict=verdict,
            ml_score=ml_score,
            ts_ms=eval_ts,
            note="Read-only checkmate by ML training (no order impact)",
        )
        self._persist(res)
        return res

    def _persist(self, res: CheckmateResult) -> None:
        payload_json = json.dumps(res.to_dict(), sort_keys=True)
        if self.shadow_store is not None:
            try:
                self.shadow_store.execute(
                    "INSERT INTO events (topic, payload_json, ts_ms) VALUES (?, ?, ?)",
                    (CHECKMATE_TAG, payload_json, res.ts_ms),
                )
            except Exception as exc:
                logger.debug("%s shadow_store event write skipped: %s", CHECKMATE_TAG, exc)
        try:
            self.jsonl_path.parent.mkdir(parents=True, exist_ok=True)
            with self.jsonl_path.open("a", encoding="utf-8") as fh:
                fh.write(payload_json + "\n")
        except Exception as exc:
            logger.debug("%s jsonl write skipped: %s", CHECKMATE_TAG, exc)
