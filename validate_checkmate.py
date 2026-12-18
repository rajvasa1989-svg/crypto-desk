"""Validate saved out-of-sample folds separately from the current fitted V6 models.

Run with research/.venv-checkmate/bin/python validate_checkmate.py. No live events are written.
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

from core.clock import now_ms
from strategy.checkmate_ml_shadow import CHECKMATE_ALTS
from strategy.checkmate_worker import BAR, score_batch

ROOT = Path(__file__).resolve().parent
EXPORT = ROOT / "research/kaggle_delta_ml/output_v6"


def evaluate_folds(df):
    """Use only earlier fold scores to set thresholds and disallow overlapping 36h windows per symbol."""
    df = df.sort_values("ts")
    if df.ts.duplicated().any() or not df.fold_id.is_monotonic_increasing:
        raise ValueError("Overlapping or unordered validation folds")
    if not np.allclose(df.s_blend, (df.s_lgb + df.s_cb) / 2, atol=1e-6):
        raise ValueError("Saved blend differs from component scores")
    available = 0
    results = []
    for fold, rows in df.groupby("fold_id"):
        prev = df[df.fold_id < fold]
        if prev.fold_id.nunique() < 2:
            continue
        med = prev.s_blend.median()
        lo, hi = np.quantile(prev.s_blend - med, [0.05, 0.95])
        for row in rows.itertuples():
            if row.ts < available:
                continue
            side = 1 if row.s_blend - med >= hi > 0 else (-1 if row.s_blend - med <= lo < 0 else 0)
            if side and np.isfinite(row.fwd_ret_open):
                results.append(side * row.fwd_ret_open)
                available = row.ts + 3 * BAR
    return results


def metrics(values):
    return {
        "signals": len(values),
        "correct_direction": sum(v > 0 for v in values),
        "directional_pct": round(100 * np.mean(np.array(values) > 0), 2) if values else None,
        "mean_signed_gross_bps": round(10000 * np.mean(values), 2) if values else None,
    }


if __name__ == "__main__":
    scores = score_batch(EXPORT / "models_v6", ROOT / "data/market_history", now_ms() // 1000 // BAR * BAR)
    outcomes = {
        u: evaluate_folds(pd.read_parquet(EXPORT / f"data_v6/{u}USD_12h_v6_oos.parquet"))
        for u in sorted(CHECKMATE_ALTS)
    }
    report = {
        "current_model": scores,
        "historical_out_of_sample": {
            "method": "Prior folds only, 5% tails, no overlapping calls within symbol, signed 36h open-to-close return",
            "limitations": "Gross direction only. Symbols can overlap. No fees, funding or live agreement inferred.",
            "overall": metrics([v for series in outcomes.values() for v in series]),
            "by_symbol": {u: metrics(v) for u, v in outcomes.items()},
        },
    }
    text = json.dumps(report, indent=2, allow_nan=False)
    (ROOT / "research/checkmate_validation.json").write_text(text + "\n")
    print(text)
