"""Isolated 12-hour V6 scorer. Run as a module in the Checkmate Python 3.12 environment."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

from strategy.checkmate_ml_shadow import CHECKMATE_ALTS, CheckmateMLShadow

BAR = 43200
COLS = ["open", "high", "low", "close", "open_interest", "mark_close", "spot_close", "funding_rate"]


def recorded_hours(history: Path, start: int, end: int, contracts: dict):
    """Use complete hourly candles and the last contemporaneous quote for each 12h close."""
    if start >= end:
        return {}
    candles, ticks = [], []
    for day in range(start // 86400, (end - 1) // 86400 + 1):
        prefix = pd.Timestamp(day * 86400, unit="s", tz="UTC").date().isoformat()
        for kind, frames, cols in (
            ("candles", candles, ["timeframe_sec", "open", "high", "low", "close"]),
            ("snapshots", ticks, ["oi", "funding_rate", "mark_price", "spot_price"]),
        ):
            path = history / f"{prefix}_{kind}.parquet"
            if path.is_file():
                frames.append(
                    pd.read_parquet(
                        path,
                        columns=["instrument_key", "ts_ms", *cols],
                        filters=[("ts_ms", ">=", start * 1000), ("ts_ms", "<", end * 1000)],
                    )
                )
    if not candles or not ticks:
        raise ValueError("Missing recorded hourly candles or quotes")
    c = pd.concat(candles).query("timeframe_sec == 3600").copy()
    q = pd.concat(ticks).sort_values("ts_ms")
    c["ts"] = c.ts_ms // 1000
    q["ts"] = q.ts_ms // 3600000 * 3600
    q = q.drop_duplicates(["instrument_key", "ts"], keep="last")
    q = q[(q.ts_ms >= (q.ts + 3300) * 1000) & (q.oi > 0) & (q.mark_price > 0) & (q.spot_price > 0)]
    merged = c.merge(q, on=["instrument_key", "ts"], how="left")
    result = {}
    for sym, cv in contracts.items():
        d = merged[merged.instrument_key == "DELTA_PERP:" + sym].copy()
        d["open_interest"] = d.oi * cv
        d["funding_rate"] = d.funding_rate * 100
        result[sym] = d.rename(columns={"mark_price": "mark_close", "spot_price": "spot_close"})[["ts", *COLS]]
    return result


def build_inputs(root: Path, history: Path, end: int):
    """Replicate the training features on 73 aligned closed bars, including BTC in the rank."""
    symbols = sorted({s + "USD" for s in CHECKMATE_ALTS} | {"BTCUSD"})
    start = end - 73 * BAR
    contracts = pd.read_csv(root / "delta_v6_metadata.csv").set_index("symbol").contract_value
    hours = {
        s: pd.read_parquet(
            root / "data_v6" / f"{s}_1h.parquet", columns=["ts", *COLS], filters=[("ts", ">=", start), ("ts", "<", end)]
        )
        for s in symbols
    }
    # The export's last hour may still have been forming. Use only complete export blocks.
    cutoff = min(start if d.empty else (int(d.ts.max()) + 3600) // BAR * BAR for d in hours.values())
    recorded = recorded_hours(history, cutoff, end, contracts.loc[symbols].to_dict())
    eps = 1e-8
    rows = {}
    for sym, d in hours.items():
        if cutoff < end:
            d = pd.concat([d[d.ts < cutoff], recorded[sym]])
        d = d.sort_values("ts")
        if not np.array_equal(d.ts.to_numpy(), np.arange(start, end, 3600)):
            raise ValueError(f"{sym} hourly coverage incomplete or duplicated through {end}")
        x = d[COLS].to_numpy(dtype=np.float32).astype(np.float64).reshape(73, 12, -1)
        o, h, lows, c = x[-1, 0, 0], x[:, :, 1].max(1), x[:, :, 2].min(1), x[:, -1, 3]
        oi, mark, spot, fr = x[:, -1, 4:].T
        if (
            not np.isfinite(x[:, :, :4]).all()
            or not np.isfinite(x[:, -1, 4:]).all()
            or min(lows.min(), oi.min(), spot.min(), mark.min()) <= 0
        ):
            raise ValueError(f"{sym} invalid or stale 12h close data")
        lc = np.log(c)
        lr = np.diff(lc)
        rng = h[-1] - lows[-1] + eps

        def z(a):
            a = a[-48:]
            return np.clip((a[-1] - a.mean()) / (a.std(ddof=1) + eps), -5, 5)

        oz, fz = z(oi), z(fr)
        rows[sym] = {
            **{f"log_ret_{k}": lc[-1] - lc[-1 - k] for k in (1, 4, 16)},
            "parkinson_vol_12": np.sqrt(np.mean(np.log(h[-12:] / lows[-12:]) ** 2) / (4 * np.log(2))),
            "vol_ratio_6_72": np.clip(lr[-6:].std(ddof=1) / (lr.std(ddof=1) + eps), 0, 5),
            "clv": ((c[-1] - lows[-1]) - (h[-1] - c[-1])) / rng,
            "upper_wick_ratio": np.clip((h[-1] - max(o, c[-1])) / rng, 0, 1),
            "lower_wick_ratio": np.clip((min(o, c[-1]) - lows[-1]) / rng, 0, 1),
            "oi_pct_chg_4": np.clip(oi[-1] / oi[-5] - 1, -1, 1),
            "oi_zscore": oz,
            "funding_level": np.clip(fr[-1] * 0.01, -0.005, 0.005) * 1000,
            "funding_zscore": fz,
            "crowding_fund_oi": np.clip(oz * fz, -10, 10),
            "mark_index_basis_z": z(np.clip((mark - spot) / spot, -0.05, 0.05)),
        }
    rank = pd.Series({s: v["log_ret_4"] for s, v in rows.items()}).rank(pct=True) - 0.5
    for sym, row in rows.items():
        row.update(btc_ret_4=rows["BTCUSD"]["log_ret_4"], cs_ret4_rank=rank[sym])
    return rows


def score_batch(models: Path, history: Path, end: int):
    if end % BAR:
        raise ValueError("Expected a closed UTC 12h boundary")
    model = CheckmateMLShadow(models_dir=models)
    if not model._weights_loaded:
        raise RuntimeError(model._load_reason)
    inputs = build_inputs(models.parent, history, end)
    scores = {}
    for u in sorted(CHECKMATE_ALTS):
        features = inputs[u + "USD"]
        if set(features) != set(model._manifest["features"]):
            raise ValueError("V6 feature mismatch")
        result = model._score_v6_models(u, features)
        if result is None:
            raise RuntimeError(f"V6 inference failed for {u}")
        scores[u] = result
    return {
        "bar_close_ms": end * 1000,
        "scores": scores,
        "thresholds": {u: model._manifest["thresholds_q05_blend"][u + "USD"] for u in scores},
    }


if __name__ == "__main__":
    print(json.dumps(score_batch(Path(sys.argv[1]), Path(sys.argv[2]), int(sys.argv[3])), allow_nan=False))
