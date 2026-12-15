"""24/7 Per-Symbol ML Meta-Labeler: Chronos-3 Excursion Quantiles + LightGBM + River ARF(ADWIN) + ACI.

CRITICAL macOS ARM64 INVARIANT:
`torch` and `chronos` MUST ALWAYS be imported BEFORE `lightgbm` to prevent OpenMP/libomp
runtime collision (`SIGSEGV` exit 139).
"""

# ruff: noqa: I001
from __future__ import annotations

import os
os.environ.setdefault("OMP_NUM_THREADS", "1")
os.environ.setdefault("KMP_DUPLICATE_LIB_OK", "TRUE")

# --- MANDATORY IMPORT ORDER: torch -> chronos -> lightgbm -> river ---
import torch
from chronos import Chronos3Pipeline
import lightgbm as lgb
from river import drift as river_drift
from river import forest as river_forest

import hashlib
import hmac
import logging
import math
import os
import pickle
import tempfile
import threading
from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np

from core.models import Candle

logger = logging.getLogger(__name__)

IMPORT_ORDER_VERIFIED: bool = True
CHRONOS_MODEL_ID: str = "amazon/chronos-3-tiny"
DEFAULT_HF_CACHE_DIR: Path = Path("/Users/raj/.cache/huggingface/hub")
STATE_FILE_MAGIC: bytes = b"C247ML01"
DESK_NAMESPACE: str = "CRYPTO_24X7"

_CHRONOS_LOCK = threading.Lock()
_CHRONOS_SINGLETON: Chronos3Pipeline | None = None
_CHRONOS_LOAD_ATTEMPTED: bool = False


class StateIntegrityError(ValueError):
    """Raised when persisted ML state fails HMAC-SHA256 verification."""


def get_chronos3_singleton(
    *,
    cache_dir: Path | str = DEFAULT_HF_CACHE_DIR,
    force_reload: bool = False,
) -> Chronos3Pipeline | None:
    """Return ONE shared read-only CPU Chronos3Pipeline singleton loaded strictly offline."""
    global _CHRONOS_SINGLETON, _CHRONOS_LOAD_ATTEMPTED
    with _CHRONOS_LOCK:
        if _CHRONOS_SINGLETON is not None and not force_reload:
            return _CHRONOS_SINGLETON
        if _CHRONOS_LOAD_ATTEMPTED and not force_reload:
            return _CHRONOS_SINGLETON
        _CHRONOS_LOAD_ATTEMPTED = True
        try:
            cache_path = Path(cache_dir)
            kwargs: dict[str, Any] = {
                "device_map": "cpu",
                "local_files_only": True,
            }
            if cache_path.exists():
                kwargs["cache_dir"] = str(cache_path)
            _CHRONOS_SINGLETON = Chronos3Pipeline.from_pretrained(CHRONOS_MODEL_ID, **kwargs)
            logger.info("Loaded offline Chronos3Pipeline singleton from %s", cache_path)
        except Exception as exc:
            logger.info("Offline Chronos3Pipeline cache unavailable (%s); using causal empirical fallback", exc)
            _CHRONOS_SINGLETON = None
        return _CHRONOS_SINGLETON


@dataclass(slots=True)
class ChronosExcursion:
    """Excursion quantile forecast on closed 1h/4h/24h bars."""

    timeframe_sec: int
    max_q10: float = 0.0
    max_q50: float = 0.0
    max_q90: float = 0.0
    min_q10: float = 0.0
    min_q50: float = 0.0
    min_q90: float = 0.0
    source: str = "empirical_fallback"


@dataclass(slots=True)
class PendingMetaTrade:
    """Delayed-horizon queue item waiting for realized net PnL after all costs + L2 slippage."""

    trade_key: str
    symbol: str
    features: dict[str, float]
    raw_prob: float
    entry_ts_ms: int
    horizon_ts_ms: int


@dataclass(slots=True)
class MetaScore:
    """Calibrated meta-labeler output and 0-100 priority score."""

    model_key: tuple[str, str]
    raw_prob: float
    conformal_lower_bound: float
    priority_score: float
    vetoed: bool
    veto_reason: str
    chronos_rr: float
    chronos_favorable_q50: float
    chronos_adverse_q90: float
    samples_seen: int
    size_multiplier: float = 1.0


@dataclass
class _SymbolMetaState:
    """Isolated per-symbol ML state keyed by ('CRYPTO_24X7', symbol)."""

    symbol: str
    feature_names: list[str] = field(default_factory=list)
    arf: Any = field(default=None)
    lgbm: Any = field(default=None)
    X_history: deque[dict[str, float]] = field(default_factory=lambda: deque(maxlen=1500))
    y_history: deque[int] = field(default_factory=lambda: deque(maxlen=1500))
    nonconformity_scores: deque[float] = field(default_factory=lambda: deque(maxlen=200))
    brier_history: deque[tuple[float, float, int]] = field(default_factory=lambda: deque(maxlen=400))
    alpha_target: float = 0.10
    alpha_t: float = 0.10
    gamma: float = 0.05
    samples_seen: int = 0
    drift_resets: int = 0

    def __post_init__(self) -> None:
        if self.arf is None:
            self.arf = river_forest.ARFClassifier(
                n_models=10,
                drift_detector=river_drift.ADWIN(),
                warning_detector=river_drift.ADWIN(),
                seed=42,
            )


class MLMetaFilter:
    """Per-symbol 24/7 ML meta-labeler with Chronos-3, LightGBM, River ARF(ADWIN), and ACI."""

    def __init__(
        self,
        *,
        state_path: Path | str | None = None,
        hmac_key: bytes | str | None = None,
        hf_cache_dir: Path | str = DEFAULT_HF_CACHE_DIR,
        veto_threshold: float = 0.42,
        min_samples_for_veto: int = 12,
        lgbm_refit_interval: int = 25,
        use_chronos: bool = True,
        veto_enabled: bool = True,
    ) -> None:
        self.state_path = Path(state_path) if state_path is not None else None
        raw_key: bytes | str | None = hmac_key if hmac_key is not None else os.environ.get("CRYPTO_DESK_ML_HMAC_KEY")
        if isinstance(raw_key, str):
            raw_key = raw_key.strip()
        self._hmac_key: bytes | None = (
            (raw_key.encode("utf-8") if isinstance(raw_key, str) else bytes(raw_key))
            if raw_key
            else None
        )
        self._warned_missing_hmac_key: bool = False
        self.hf_cache_dir = Path(hf_cache_dir)
        self.veto_threshold = float(veto_threshold)
        self.min_samples_for_veto = max(4, int(min_samples_for_veto))
        self.lgbm_refit_interval = max(10, int(lgbm_refit_interval))
        self.use_chronos = bool(use_chronos)
        self.veto_enabled = bool(veto_enabled)

        self._lock = threading.RLock()
        self._models: dict[tuple[str, str], _SymbolMetaState] = {}
        self._pending_queue: dict[str, PendingMetaTrade] = {}
        self._excursion_cache: dict[tuple[str, int, int], ChronosExcursion] = {}
        self._persist_executor: ThreadPoolExecutor | None = None
        self._persist_future: Future[Any] | None = None
        self._persist_lock = threading.Lock()

    @property
    def has_hmac_key(self) -> bool:
        return self._hmac_key is not None and len(self._hmac_key) > 0

    def _require_hmac_key(self) -> bytes:
        if not self._hmac_key:
            raise StateIntegrityError(
                "CRYPTO_DESK_ML_HMAC_KEY environment variable or explicit hmac_key is required for ML state persistence"
            )
        return self._hmac_key

    def _schedule_save_state(self, target: Path) -> None:
        """Offload atomic pickle + fsync persistence to a single background thread."""
        with self._persist_lock:
            if self._persist_executor is None:
                self._persist_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="ml-meta-persist")
            if self._persist_future is not None and not self._persist_future.done():
                return
            def _bg_save() -> None:
                try:
                    self.save_state(target)
                except Exception as exc:
                    logger.warning("Failed to persist ML meta state: %s", exc)
            self._persist_future = self._persist_executor.submit(_bg_save)

    def flush_persistence(self, timeout: float = 5.0) -> None:
        """Wait for any queued background persistence task to finish."""
        with self._persist_lock:
            fut = self._persist_future
        if fut is not None:
            fut.result(timeout=timeout)

    @staticmethod
    def model_key(symbol: str) -> tuple[str, str]:
        return (DESK_NAMESPACE, symbol.upper().strip())

    def _get_or_create_model(self, symbol: str) -> _SymbolMetaState:
        mk = self.model_key(symbol)
        st = self._models.get(mk)
        if st is None:
            st = _SymbolMetaState(symbol=mk[1])
            self._models[mk] = st
        return st

    def list_model_keys(self) -> list[tuple[str, str]]:
        with self._lock:
            return sorted(self._models.keys())

    def pending_count(self) -> int:
        with self._lock:
            return len(self._pending_queue)

    def forecast_excursion_quantiles(
        self,
        symbol: str,
        closed_bars: list[Candle],
        *,
        timeframe_sec: int,
        as_of_ts_ms: int,
        prediction_length: int = 6,
    ) -> ChronosExcursion:
        """Compute strictly causal max/min excursion quantiles from closed bars (< as_of_ts_ms)."""
        causal_bars = [b for b in closed_bars if b.ts_ms < as_of_ts_ms and b.close > 0.0]
        if len(causal_bars) < 8:
            return ChronosExcursion(timeframe_sec=timeframe_sec, source="insufficient_bars")

        last_ts = causal_bars[-1].ts_ms
        cache_key = (symbol.upper().strip(), int(timeframe_sec), int(last_ts))
        cached = self._excursion_cache.get(cache_key)
        if cached is not None:
            return cached

        ref_close = float(causal_bars[-1].close)
        closes = [float(b.close) for b in causal_bars[-96:]]
        pipeline = get_chronos3_singleton(cache_dir=self.hf_cache_dir) if self.use_chronos else None

        exc: ChronosExcursion | None = None
        if pipeline is not None:
            try:
                ctx = torch.tensor(closes, dtype=torch.float32)
                q_levels = [0.1, 0.5, 0.9]
                max_q_list, _ = pipeline.predict_quantiles(
                    [ctx],
                    prediction_length=prediction_length,
                    quantile_levels=q_levels,
                    aggregation="max",
                )
                min_q_list, _ = pipeline.predict_quantiles(
                    [ctx],
                    prediction_length=prediction_length,
                    quantile_levels=q_levels,
                    aggregation="min",
                )
                mq = max_q_list[0].detach().cpu().numpy().reshape(-1)
                nq = min_q_list[0].detach().cpu().numpy().reshape(-1)
                if len(mq) >= 3 and len(nq) >= 3:
                    exc = ChronosExcursion(
                        timeframe_sec=timeframe_sec,
                        max_q10=max(0.0, float((mq[0] - ref_close) / ref_close)),
                        max_q50=max(0.0, float((mq[1] - ref_close) / ref_close)),
                        max_q90=max(0.0, float((mq[2] - ref_close) / ref_close)),
                        min_q10=max(0.0, float((ref_close - nq[2]) / ref_close)),
                        min_q50=max(0.0, float((ref_close - nq[1]) / ref_close)),
                        min_q90=max(0.0, float((ref_close - nq[0]) / ref_close)),
                        source="chronos3_cpu_singleton",
                    )
            except Exception as exc_err:
                logger.debug("Chronos3 inference fallback for %s: %s", symbol, exc_err)

        if exc is None:
            # Strictly causal empirical forward-window excursion distribution on historical closed bars
            horizon = max(2, min(int(prediction_length), max(2, len(causal_bars) // 4)))
            ups: list[float] = []
            downs: list[float] = []
            for i in range(len(causal_bars) - horizon):
                c0 = float(causal_bars[i].close)
                if c0 <= 0.0:
                    continue
                win = causal_bars[i + 1 : i + 1 + horizon]
                hi = max(float(b.high) for b in win)
                lo = min(float(b.low) for b in win)
                ups.append(max(0.0, (hi - c0) / c0))
                downs.append(max(0.0, (c0 - lo) / c0))
            if ups and downs:
                uq = np.quantile(ups, [0.1, 0.5, 0.9])
                dq = np.quantile(downs, [0.1, 0.5, 0.9])
                exc = ChronosExcursion(
                    timeframe_sec=timeframe_sec,
                    max_q10=float(uq[0]),
                    max_q50=float(uq[1]),
                    max_q90=float(uq[2]),
                    min_q10=float(dq[0]),
                    min_q50=float(dq[1]),
                    min_q90=float(dq[2]),
                    source="empirical_fallback",
                )
            else:
                exc = ChronosExcursion(timeframe_sec=timeframe_sec, source="empirical_fallback")

        if len(self._excursion_cache) > 512:
            self._excursion_cache.clear()
        self._excursion_cache[cache_key] = exc
        return exc

    def _build_enriched_features(
        self,
        symbol: str,
        side: str,
        base_features: dict[str, float],
        *,
        as_of_ts_ms: int,
        bars_by_tf: dict[int, list[Candle]] | None = None,
    ) -> tuple[dict[str, float], float, float, float]:
        feats = {k: float(v) for k, v in base_features.items() if math.isfinite(float(v))}
        fav_list: list[float] = []
        adv_list: list[float] = []
        is_buy = side.upper() == "BUY"

        if bars_by_tf:
            for tf_sec in (3600, 14400, 86400):
                bars = bars_by_tf.get(tf_sec)
                if not bars:
                    continue
                pred_len = 6 if tf_sec == 3600 else (4 if tf_sec == 14400 else 2)
                exc = self.forecast_excursion_quantiles(
                    symbol,
                    bars,
                    timeframe_sec=tf_sec,
                    as_of_ts_ms=as_of_ts_ms,
                    prediction_length=pred_len,
                )
                tag = "1h" if tf_sec == 3600 else ("4h" if tf_sec == 14400 else "24h")
                feats[f"chronos_{tag}_max_q50"] = exc.max_q50
                feats[f"chronos_{tag}_max_q90"] = exc.max_q90
                feats[f"chronos_{tag}_min_q50"] = exc.min_q50
                feats[f"chronos_{tag}_min_q90"] = exc.min_q90
                fav = exc.max_q50 if is_buy else exc.min_q50
                adv = exc.min_q90 if is_buy else exc.max_q90
                if fav > 0.0 or adv > 0.0:
                    fav_list.append(fav)
                    adv_list.append(adv)

        fav_q50 = (sum(fav_list) / float(len(fav_list))) if fav_list else 0.015
        adv_q90 = (sum(adv_list) / float(len(adv_list))) if adv_list else 0.015
        rr = fav_q50 / max(adv_q90, 1e-4)
        feats["chronos_fav_q50"] = fav_q50
        feats["chronos_adv_q90"] = adv_q90
        feats["chronos_rr"] = min(5.0, rr)
        return feats, fav_q50, adv_q90, rr

    def _predict_raw_prob(self, st: _SymbolMetaState, feats: dict[str, float]) -> float:
        probs: list[float] = []
        weights: list[float] = []

        # 1) River ARF(ADWIN) online probability
        if st.samples_seen >= 2:
            try:
                p_dict = st.arf.predict_proba_one(feats)
                if isinstance(p_dict, dict) and p_dict:
                    p_arf = float(p_dict.get(1, p_dict.get(True, 0.5)))
                    probs.append(max(0.01, min(0.99, p_arf)))
                    weights.append(0.55 if st.lgbm is not None else 1.0)
            except Exception:
                pass

        # 2) LightGBM per-symbol offline base probability
        if st.lgbm is not None and st.feature_names:
            try:
                row = np.array([[float(feats.get(k, 0.0)) for k in st.feature_names]], dtype=np.float64)
                if hasattr(st.lgbm, "predict_proba"):
                    p_lgb = float(st.lgbm.predict_proba(row)[0, 1])
                else:
                    p_lgb = float(st.lgbm.predict(row)[0])
                probs.append(max(0.01, min(0.99, p_lgb)))
                weights.append(0.45)
            except Exception:
                pass

        if not probs:
            # Cold-start neutral prior modulated mildly by Chronos R:R
            rr = float(feats.get("chronos_rr", 1.0))
            return max(0.35, min(0.65, 0.50 + 0.05 * math.tanh(rr - 1.0)))

        tot_w = sum(weights)
        return sum(p * w for p, w in zip(probs, weights, strict=True)) / max(tot_w, 1e-9)

    @staticmethod
    def _conformal_quantile(st: _SymbolMetaState) -> float:
        if len(st.nonconformity_scores) < 5:
            return 0.05
        scores = sorted(st.nonconformity_scores)
        n = len(scores)
        q_level = max(0.0, min(1.0, 1.0 - st.alpha_t))
        idx = min(n - 1, max(0, int(math.ceil((n + 1) * q_level)) - 1))
        return float(scores[idx])

    def score_signal(
        self,
        *,
        symbol: str,
        side: str,
        base_features: dict[str, float],
        as_of_ts_ms: int,
        bars_by_tf: dict[int, list[Candle]] | None = None,
    ) -> tuple[MetaScore, dict[str, float]]:
        """Score a candidate signal and return (MetaScore, enriched_features)."""
        with self._lock:
            st = self._get_or_create_model(symbol)
            feats, fav_q50, adv_q90, rr = self._build_enriched_features(
                symbol,
                side,
                base_features,
                as_of_ts_ms=as_of_ts_ms,
                bars_by_tf=bars_by_tf,
            )
            raw_p = self._predict_raw_prob(st, feats)
            q_hat = self._conformal_quantile(st)
            # Lower bound on P(net_win) via Adaptive Conformal residual subtraction
            lb = max(0.0, min(1.0, raw_p - (q_hat * 0.5)))

            spread_bps = max(0.0, float(feats.get("spread_bps", 0.0)))
            liq_bonus = max(0.0, 1.0 - (spread_bps / 50.0))
            rr_bonus = min(1.0, rr / 2.0)
            priority = max(0.0, min(100.0, (lb * 75.0) + (rr_bonus * 15.0) + (liq_bonus * 10.0)))

            vetoed = False
            veto_reason = "OK" if self.veto_enabled else "VETO_DISABLED"
            if self.veto_enabled and st.samples_seen >= self.min_samples_for_veto and lb < self.veto_threshold:
                vetoed = True
                veto_reason = f"ML_CONFORMAL_VETO(lb={lb:.3f}<{self.veto_threshold:.2f})"

            # Continuous Kelly-fraction bet sizer (0.25x..2.0x) once per-symbol model is warmed
            size_mult = 1.0
            if st.samples_seen >= self.min_samples_for_veto:
                edge = max(-0.40, min(0.45, lb - 0.50))
                rr_adj = max(-0.30, min(0.40, (rr - 1.0) * 0.25))
                size_mult = max(0.25, min(2.0, round(1.0 + (edge * 2.5) + rr_adj, 3)))

            score = MetaScore(
                model_key=self.model_key(symbol),
                raw_prob=round(raw_p, 4),
                conformal_lower_bound=round(lb, 4),
                priority_score=round(priority, 2),
                vetoed=vetoed,
                veto_reason=veto_reason,
                chronos_rr=round(rr, 3),
                chronos_favorable_q50=round(fav_q50, 5),
                chronos_adverse_q90=round(adv_q90, 5),
                samples_seen=st.samples_seen,
                size_multiplier=size_mult,
            )
            return score, feats

    def rank_simultaneous_signals(
        self,
        items: list[tuple[Any, MetaScore]],
    ) -> list[tuple[Any, MetaScore]]:
        """Sort simultaneous candidate signals descending by 0-100 Priority Score."""
        return sorted(
            items,
            key=lambda pair: (
                0 if pair[1].vetoed else 1,
                pair[1].priority_score,
                pair[1].conformal_lower_bound,
            ),
            reverse=True,
        )

    def enqueue_pending_trade(
        self,
        *,
        trade_key: str,
        symbol: str,
        features: dict[str, float],
        raw_prob: float,
        entry_ts_ms: int,
        horizon_ts_ms: int = 0,
    ) -> None:
        """Store entry features in the delayed-horizon queue until realized net PnL settles."""
        with self._lock:
            self._pending_queue[trade_key] = PendingMetaTrade(
                trade_key=trade_key,
                symbol=symbol.upper().strip(),
                features=dict(features),
                raw_prob=float(raw_prob),
                entry_ts_ms=int(entry_ts_ms),
                horizon_ts_ms=int(horizon_ts_ms or entry_ts_ms),
            )

    def _fit_lgbm_base(self, st: _SymbolMetaState) -> None:
        if len(st.y_history) < 16 or len(set(st.y_history)) < 2:
            return
        all_keys = sorted({k for row in st.X_history for k in row})
        if not all_keys:
            return
        X = np.array([[float(row.get(k, 0.0)) for k in all_keys] for row in st.X_history], dtype=np.float64)
        y = np.array(list(st.y_history), dtype=np.int32)
        dtrain = lgb.Dataset(X, label=y, free_raw_data=True)
        params = {
            "objective": "binary",
            "max_depth": 3,
            "num_leaves": 7,
            "learning_rate": 0.08,
            "min_data_in_leaf": max(3, min(10, len(y) // 4)),
            "bin_construct_sample_cnt": 200,
            "seed": 42,
            "verbose": -1,
            "num_threads": 1,
        }
        booster = lgb.train(params, dtrain, num_boost_round=24)
        st.feature_names = all_keys
        st.lgbm = booster

    def fit_offline_base(
        self,
        symbol: str,
        X_rows: list[dict[str, float]],
        y_net_wins: list[int],
    ) -> None:
        """Fit an isolated per-symbol LightGBM base + River ARF warm start from offline net-PnL labels."""
        with self._lock:
            st = self._get_or_create_model(symbol)
            for row, y in zip(X_rows, y_net_wins, strict=True):
                clean = {k: float(v) for k, v in row.items() if math.isfinite(float(v))}
                label = 1 if int(y) > 0 else 0
                st.X_history.append(clean)
                st.y_history.append(label)
                st.arf.learn_one(clean, label)
                st.samples_seen += 1
            self._fit_lgbm_base(st)

    def resolve_trade_outcome(
        self,
        *,
        trade_key: str,
        net_pnl_inr: float,
        resolved_ts_ms: int,
    ) -> bool:
        """Update per-symbol ARF(ADWIN), ACI conformal calibration, and LGBM ONLY after realized net PnL."""
        with self._lock:
            pending = self._pending_queue.get(trade_key)
            if pending is None:
                return False
            if int(resolved_ts_ms) < pending.entry_ts_ms:
                raise ValueError(
                    f"Lookahead violation: resolved_ts_ms ({resolved_ts_ms}) < entry_ts_ms ({pending.entry_ts_ms})"
                )
            self._pending_queue.pop(trade_key, None)

            st = self._get_or_create_model(pending.symbol)
            y_win = 1 if float(net_pnl_inr) > 0.0 else 0

            # Adaptive Conformal Inference (ACI) residual update
            nonconf = max(0.0, min(1.0, pending.raw_prob - float(y_win)))
            q_prev = self._conformal_quantile(st)
            err_t = 1.0 if nonconf > q_prev else 0.0
            st.alpha_t = max(0.01, min(0.50, st.alpha_t + st.gamma * (st.alpha_target - err_t)))
            st.nonconformity_scores.append(nonconf)

            # Brier calibration tracking against causal Beta(4, 4) baseline over prior outcomes
            hist_y = list(st.y_history)[-60:]
            base_p = (4.0 + float(sum(hist_y))) / (8.0 + float(len(hist_y)))
            brier_buf = getattr(st, "brier_history", None)
            if brier_buf is None:
                brier_buf = deque(maxlen=400)
                st.brier_history = brier_buf
            brier_buf.append((float(pending.raw_prob), float(base_p), int(y_win)))

            # Online River ARF(ADWIN) update
            st.arf.learn_one(pending.features, y_win)
            st.X_history.append(pending.features)
            st.y_history.append(y_win)
            st.samples_seen += 1

            if st.samples_seen % self.lgbm_refit_interval == 0:
                self._fit_lgbm_base(st)

            if self.state_path is not None:
                if self.has_hmac_key:
                    self._schedule_save_state(self.state_path)
                elif not self._warned_missing_hmac_key:
                    self._warned_missing_hmac_key = True
                    logger.warning(
                        "ML state persistence skipped: CRYPTO_DESK_ML_HMAC_KEY is not configured"
                    )
            return True

    def save_state(self, path: Path | str | None = None) -> Path:
        """Atomically persist all per-symbol model states with HMAC-SHA256 authentication."""
        hmac_key = self._require_hmac_key()
        target = Path(path or self.state_path or "")
        if not str(target):
            raise ValueError("No state_path configured for MLMetaFilter.save_state")
        target.parent.mkdir(parents=True, exist_ok=True)
        with self._lock:
            payload = pickle.dumps(
                {
                    "version": 1,
                    "models": self._models,
                    "pending_queue": self._pending_queue,
                },
                protocol=pickle.HIGHEST_PROTOCOL,
            )
        digest = hmac.new(hmac_key, payload, hashlib.sha256).digest()
        blob = STATE_FILE_MAGIC + digest + payload

        fd, tmp_name = tempfile.mkstemp(prefix=".ml_state_", suffix=".tmp", dir=str(target.parent))
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(blob)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_name, target)
        except Exception:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
        return target

    def load_state(self, path: Path | str | None = None) -> bool:
        """Verify HMAC-SHA256 before unpickling persisted per-symbol model states."""
        hmac_key = self._require_hmac_key()
        target = Path(path or self.state_path or "")
        if not str(target) or not target.is_file():
            return False
        raw = target.read_bytes()
        header_len = len(STATE_FILE_MAGIC) + 32
        if len(raw) <= header_len or not raw.startswith(STATE_FILE_MAGIC):
            raise StateIntegrityError("ML state header corrupted or invalid magic")
        stored_digest = raw[len(STATE_FILE_MAGIC) : header_len]
        payload = raw[header_len:]
        expected_digest = hmac.new(hmac_key, payload, hashlib.sha256).digest()
        if not hmac.compare_digest(stored_digest, expected_digest):
            raise StateIntegrityError("ML state HMAC-SHA256 verification failed")
        obj = pickle.loads(payload)
        if not isinstance(obj, dict) or "models" not in obj:
            raise StateIntegrityError("ML state payload schema invalid")
        with self._lock:
            self._models = obj["models"]
            self._pending_queue = obj.get("pending_queue") or {}
        return True

    def calibration_summary(self) -> dict[str, Any]:
        """Return pooled and per-symbol Brier score vs causal Beta(4,4) baseline."""
        with self._lock:
            per_symbol: dict[str, dict[str, Any]] = {}
            all_rows: list[tuple[float, float, int]] = []
            for (_ns, sym), st in sorted(self._models.items()):
                rows = list(getattr(st, "brier_history", ()))
                all_rows.extend(rows)
                n = len(rows)
                if n > 0:
                    model_brier = sum((pr - y) ** 2 for pr, _b, y in rows) / n
                    base_brier = sum((b - y) ** 2 for _pr, b, y in rows) / n
                    edge = base_brier - model_brier
                else:
                    model_brier = None
                    base_brier = None
                    edge = None
                per_symbol[sym] = {
                    "samples": n,
                    "samples_seen": int(st.samples_seen),
                    "model_brier": round(model_brier, 4) if model_brier is not None else None,
                    "beta44_brier": round(base_brier, 4) if base_brier is not None else None,
                    "brier_edge": round(edge, 4) if edge is not None else None,
                    "beats_baseline": bool(edge is not None and edge > 0.0 and n >= 15),
                }
            n_all = len(all_rows)
            if n_all > 0:
                pooled_model = sum((pr - y) ** 2 for pr, _b, y in all_rows) / n_all
                pooled_base = sum((b - y) ** 2 for _pr, b, y in all_rows) / n_all
                pooled_edge = pooled_base - pooled_model
            else:
                pooled_model = None
                pooled_base = None
                pooled_edge = None
            return {
                "pooled_samples": n_all,
                "pooled_model_brier": round(pooled_model, 4) if pooled_model is not None else None,
                "pooled_beta44_brier": round(pooled_base, 4) if pooled_base is not None else None,
                "pooled_brier_edge": round(pooled_edge, 4) if pooled_edge is not None else None,
                "beats_baseline": bool(pooled_edge is not None and pooled_edge > 0.0 and n_all >= 20),
                "veto_enabled": bool(self.veto_enabled),
                "pending_count": len(self._pending_queue),
                "per_symbol": per_symbol,
            }
