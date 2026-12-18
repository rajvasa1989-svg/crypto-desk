import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from core.store import DeskStore
from dashboard.app import _DashboardRuntime
from strategy.checkmate_ml_shadow import BAR_MS, CHECKMATE_ALTS, CheckmateMLShadow


def test_closed_batch_validity_and_dashboard_isolation(tmp_path):
    shadow = DeskStore(tmp_path / "shadow_desk.db")
    paper = DeskStore(tmp_path / "crypto_desk.db")
    cm = CheckmateMLShadow(background=True, shadow_store=shadow, jsonl_path=tmp_path / "observations.jsonl")
    end = BAR_MS * 40000
    cm._batch = (end, {"ETH": (-0.2, "BEAR")})
    args = dict(strategy_id="eth_opt_momentum", underlying="ETH", side="BUY", direction="BEAR", features={})
    res = cm.observe(**args, ts_ms=end)
    assert res.verdict == "CONFIRM" and res.bar_close_ms == end
    assert cm.observe(**args, ts_ms=end - 1).verdict == "SKIPPED_FEATURES"
    assert cm.observe(**args, ts_ms=end + BAR_MS).fallback_reason == "STALE_V6_BAR"
    args["features"] = dict(ret_1h=-0.1, ret_4h=0, funding_zscore=0, oi_zscore=0, basis_z=0, btc_1h_gap=0)
    assert cm.observe(**args, ts_ms=end + BAR_MS + 1).model_status == "SHADOW_HEURISTIC"
    assert not paper.query("select * from events")
    dash = _DashboardRuntime(paper, plugins_dir=tmp_path / "plugins", state_provider=None, command_handler=None)
    stats = dash.query_checkmate_ml_v6()
    assert stats["total"] == 4 and stats["scored"] == 1 and stats["heuristic"] == 1 and stats["skipped"] == 2
    assert stats["counts"] == {"CONFIRM": 1, "DISAGREE": 0, "NEUTRAL": 0}


def test_reject_partial_worker_batch(tmp_path, monkeypatch):
    cm = CheckmateMLShadow(background=True)
    monkeypatch.setattr(Path, "is_file", lambda self: True)
    payload = {"bar_close_ms": BAR_MS, "scores": {"SOL": [0.1, "BULL"]}}
    monkeypatch.setattr("subprocess.run", lambda *a, **kw: SimpleNamespace(returncode=0, stdout=json.dumps(payload)))
    with pytest.raises(ValueError):
        cm.refresh(tmp_path, BAR_MS)
    assert cm._batch == (0, {})


def test_real_v6_export_if_available(tmp_path):
    root = Path(__file__).resolve().parents[1]
    cm = CheckmateMLShadow(background=True, jsonl_path=tmp_path / "test.jsonl")
    if (
        not (root / "research/.venv-checkmate/bin/python").is_file()
        or not (cm.models_dir / "v6_manifest.json").is_file()
    ):
        pytest.skip("Optional V6 research bundle is absent")
    end = 1797508800000
    cm.refresh(tmp_path, end)
    assert set(cm._batch[1]) == CHECKMATE_ALTS
    snapshot = cm.dashboard_snapshot()
    assert snapshot["bar_close_ms"] == end
    assert set(snapshot["scores"]) == set(snapshot["thresholds"]) == CHECKMATE_ALTS
    for limits in snapshot["thresholds"].values():
        assert {"median", "q05_short", "q95_long"} <= limits.keys()
    for symbol in CHECKMATE_ALTS:
        r = cm.observe(strategy_id="test", underlying=symbol, side="BUY", features={}, ts_ms=end)
        assert r.model_status == "V6_LIVE_WEIGHTS" and not r.missing_features
        assert r.verdict in {"CONFIRM", "NEUTRAL", "DISAGREE"}


def test_forward_scorecard_matching_and_prices(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    from dashboard.checkmate_scorecard import HORIZON, MINUTE, scorecard

    start = BAR_MS + MINUTE
    due = start + HORIZON
    for name, ts, values in (("1970-01-01", start, [100, 100, 100]), ("1970-01-03", due - MINUTE, [95, 100, 110])):
        pq.write_table(
            pa.Table.from_pylist(
                [
                    dict(instrument_key=f"DELTA_PERP:{u}USD", timeframe_sec=60, ts_ms=ts, open=px, close=px)
                    for u, px in zip(["SOL", "ETH", "XRP"], values, strict=True)
                ]
            ),
            tmp_path / f"{name}_candles.parquet",
        )
    batch = dict(bar_close_ms=BAR_MS, ts_ms=BAR_MS + 5000, scores={"SOL": [-0.2, "BEAR"], "ETH": [0, "NEUTRAL"]})
    # Use a real (non-zero) 12h boundary for the comparison.
    base = dict(
        bar_close_ms=BAR_MS,
        ts_ms=BAR_MS + 5000,
        desk_direction="BULL",
        ml_bias="BEAR",
        verdict="DISAGREE",
        model_status="V6_LIVE_WEIGHTS",
        book="PAPER",
        underlying="SOL",
    )
    rows = [
        base,
        dict(base, underlying="ETH"),
        dict(base, underlying="XRP", ml_bias="NEUTRAL", verdict="NEUTRAL"),
        dict(base, book="SHADOW", desk_direction="BEAR", verdict="CONFIRM"),
        dict(base, underlying="DOGE"),
        dict(base, model_status="SHADOW_HEURISTIC"),
    ]
    assert scorecard(rows, [batch], tmp_path, due - 1)["standalone"]["pending"] == 1
    out = scorecard(rows, [batch, batch], tmp_path, due)
    assert out["standalone"]["right"] == out["neutral"] == 1
    assert out["recent"][0]["last"] == 95
    paper = out["groups"]["PAPER"]
    assert paper["paired_model"]["accuracy"] == 100
    assert paper["paired_desk"]["accuracy"] == 0
    assert paper["desk"]["accuracy"] == 50
    assert paper["paired_model"]["flat"] == paper["paired_model"]["missing"] == 1
    assert paper["model_wins"] == 1 and out["groups"]["SHADOW"]["desk"]["right"] == 1


def test_forecast_saved_once_per_bar(tmp_path, monkeypatch):
    shadow = DeskStore(tmp_path / "shadow_desk.db")
    cm = CheckmateMLShadow(background=True, shadow_store=shadow)
    monkeypatch.setattr(Path, "is_file", lambda self: True)
    monkeypatch.setattr("strategy.checkmate_ml_shadow.now_ms", lambda: BAR_MS + 1000)
    payload = {"bar_close_ms": BAR_MS, "scores": {u: [0, "NEUTRAL"] for u in CHECKMATE_ALTS}, "thresholds": {}}
    monkeypatch.setattr("subprocess.run", lambda *a, **kw: SimpleNamespace(returncode=0, stdout=json.dumps(payload)))
    cm.refresh(tmp_path, BAR_MS)
    cm.refresh(tmp_path, BAR_MS)
    assert len(shadow.query("select * from events where topic='CHECKMATE_FORECAST'")) == 1


def test_legacy_signal_requires_unique_gate(tmp_path):
    from dashboard.checkmate_scorecard import label_legacy_events

    paper, shadow = DeskStore(tmp_path / "crypto_desk.db"), DeskStore(tmp_path / "shadow_desk.db")
    signal = dict(ts_ms=200, desk_side="SELL", strategy_id="example", underlying="SOL")
    for db, book in ((paper, "PAPER"), (shadow, "SHADOW")):
        db.execute(
            "INSERT INTO events(topic, payload_json, ts_ms) VALUES ('gate_pass', ?, 300)",
            (json.dumps(dict(signal, side="SELL", book=book)),),
        )
        row = signal.copy()
        label_legacy_events([row], paper, shadow)
        assert row.get("book") == ("PAPER" if book == "PAPER" else None)


def _write_1m_bars(tmp_path: Path, bars_by_day: dict[str, list[dict]]) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    for day_str, rows in bars_by_day.items():
        pq.write_table(pa.Table.from_pylist(rows), tmp_path / f"{day_str}_candles.parquet")


def test_triple_barrier_stopped_out_then_recovered(tmp_path):
    from dashboard.checkmate_scorecard import HORIZON, HOUR, MINUTE, scorecard

    # 1970-01-01 12:00 UTC -> start 12:01 UTC, due 1970-01-03 00:01 UTC
    start = BAR_MS + MINUTE
    due = start + HORIZON
    bar_2h = start + 2 * HOUR
    bar_due = due - MINUTE

    _write_1m_bars(
        tmp_path,
        {
            "1970-01-01": [
                dict(
                    instrument_key="DELTA_PERP:SOLUSD",
                    timeframe_sec=60,
                    ts_ms=start,
                    open=100.0,
                    high=100.2,
                    low=99.9,
                    close=100.1,
                ),
                # Hits -2% stop (98.0) intrabar at hour 2
                dict(
                    instrument_key="DELTA_PERP:SOLUSD",
                    timeframe_sec=60,
                    ts_ms=bar_2h,
                    open=99.0,
                    high=99.1,
                    low=97.5,
                    close=98.2,
                ),
            ],
            "1970-01-03": [
                # Recovers to +5% by hour 36
                dict(
                    instrument_key="DELTA_PERP:SOLUSD",
                    timeframe_sec=60,
                    ts_ms=bar_due,
                    open=104.5,
                    high=105.5,
                    low=104.0,
                    close=105.0,
                ),
            ],
        },
    )
    batch = dict(bar_close_ms=BAR_MS, ts_ms=BAR_MS + 5000, scores={"SOL": [0.35, "BULL"]})
    out = scorecard([], [batch], tmp_path, due)
    solo = out["standalone"]
    # Legacy raw 36h still sees 100 -> 105 as 100% right for continuity
    assert solo["raw_36h_direction_accuracy"] == 100.0
    # Path-aware Triple-Barrier scores it as a STOPPED_OUT_LOSS
    assert solo["unique_episode_accuracy"] == 0.0
    assert solo["net_after_cost_win_rate"] == 0.0
    assert solo["net_expectancy_pct"] < -2.0
    assert solo["stopped_out_count"] == 1
    assert solo["stopped_then_recovered_count"] == 1
    assert out["forecasts"][0]["model_eval"]["path_outcome"] == "STOPPED_OUT_LOSS"
    assert out["forecasts"][0]["model_eval"]["stopped_then_recovered"] is True


def test_delta_india_cost_hurdle_rejects_tiny_green_move(tmp_path):
    from dashboard.checkmate_scorecard import HORIZON, MINUTE, scorecard

    start = BAR_MS + MINUTE
    due = start + HORIZON
    bar_due = due - MINUTE

    _write_1m_bars(
        tmp_path,
        {
            "1970-01-01": [
                dict(
                    instrument_key="DELTA_PERP:SOLUSD",
                    timeframe_sec=60,
                    ts_ms=start,
                    open=100.0,
                    high=100.05,
                    low=99.95,
                    close=100.0,
                ),
            ],
            "1970-01-03": [
                # Tiny +0.01% green move
                dict(
                    instrument_key="DELTA_PERP:SOLUSD",
                    timeframe_sec=60,
                    ts_ms=bar_due,
                    open=100.0,
                    high=100.02,
                    low=99.99,
                    close=100.01,
                ),
            ],
        },
    )
    batch = dict(bar_close_ms=BAR_MS, ts_ms=BAR_MS + 5000, scores={"SOL": [0.2, "BULL"]})
    out = scorecard([], [batch], tmp_path, due)
    solo = out["standalone"]
    ev = out["forecasts"][0]["model_eval"]
    assert solo["raw_36h_direction_accuracy"] == 100.0
    assert solo["net_after_cost_win_rate"] == 0.0
    assert solo["net_expectancy_pct"] < 0.0
    # Taker RT w/ 18% GST (0.118%) + Alt slippage (0.16%) + 4x 8h funding (0.04%) >= 0.31%
    assert ev["total_cost_pct"] >= 0.30
    assert ev["funding_slots"] >= 4
    assert ev["path_outcome"] == "TIMEOUT_LOSS"


def test_episode_deduplication_and_multi_horizon(tmp_path):
    from dashboard.checkmate_scorecard import HORIZON, HOUR, MINUTE, scorecard

    start = BAR_MS + MINUTE
    due = start + HORIZON
    t_3h = start + 3 * HOUR
    bar_due = due - MINUTE

    _write_1m_bars(
        tmp_path,
        {
            "1970-01-01": [
                dict(
                    instrument_key="DELTA_PERP:SOLUSD",
                    timeframe_sec=60,
                    ts_ms=start,
                    open=100.0,
                    high=100.2,
                    low=99.9,
                    close=100.1,
                ),
                # Hits +3% target at hour 3 (so 4h/12h/36h are TARGET_WIN)
                dict(
                    instrument_key="DELTA_PERP:SOLUSD",
                    timeframe_sec=60,
                    ts_ms=t_3h,
                    open=102.0,
                    high=103.5,
                    low=101.8,
                    close=103.2,
                ),
                dict(
                    instrument_key="DELTA_PERP:ETHUSD",
                    timeframe_sec=60,
                    ts_ms=start,
                    open=100.0,
                    high=100.1,
                    low=97.5,
                    close=98.0,
                ),
            ],
            "1970-01-03": [
                dict(
                    instrument_key="DELTA_PERP:SOLUSD",
                    timeframe_sec=60,
                    ts_ms=bar_due,
                    open=103.0,
                    high=103.5,
                    low=102.5,
                    close=103.2,
                ),
                dict(
                    instrument_key="DELTA_PERP:ETHUSD",
                    timeframe_sec=60,
                    ts_ms=bar_due,
                    open=97.0,
                    high=97.5,
                    low=96.5,
                    close=97.0,
                ),
            ],
        },
    )
    # 3 strategies share the same winning SOL BULL forecast + 1 losing ETH BULL forecast
    base = dict(
        bar_close_ms=BAR_MS,
        ts_ms=BAR_MS + 5000,
        desk_direction="BULL",
        ml_bias="BULL",
        verdict="CONFIRM",
        model_status="V6_LIVE_WEIGHTS",
        book="PAPER",
    )
    events = [
        dict(base, underlying="SOL", strategy_id="sol_strat_a"),
        dict(base, underlying="SOL", strategy_id="sol_strat_b"),
        dict(base, underlying="SOL", strategy_id="sol_strat_c"),
        dict(base, underlying="ETH", strategy_id="eth_strat_a"),
    ]
    batch = dict(bar_close_ms=BAR_MS, ts_ms=BAR_MS + 5000, scores={"SOL": [0.4, "BULL"], "ETH": [0.3, "BULL"]})
    paired_trade = dict(
        trade_id="t1",
        strategy_id="sol_strat_a",
        underlying="SOL",
        side="BUY",
        entry_price=100.0,
        exit_price=103.0,
        gross_pnl=150.0,
        charges=6.0,
        funding_paid=0.0,
        net_pnl=144.0,
        exit_reason="TARGET",
        opened_ts_ms=BAR_MS + 10_000,
        closed_ts_ms=t_3h,
    )
    out = scorecard(events, [batch], tmp_path, due, trades=[paired_trade])
    pm = out["groups"]["PAPER"]["paired_model"]
    # Per-strategy signal accuracy is inflated by 3 duplicate SOL wins: 3/4 = 75%
    assert pm["per_strategy_signal_accuracy"] == 75.0
    # Independent Episode accuracy deduplicates the 3 SOL signals into 1 episode: 1/2 = 50%
    assert pm["episode_count"] == 2
    assert pm["raw_signal_count"] == 4
    assert pm["unique_episode_accuracy"] == 50.0
    assert pm["uniqueness_weighted_accuracy"] == 50.0
    # Multi-horizon alignment keys present and 4h/12h/36h/actual_exit populated
    assert set(out["horizons"].keys()) == {"1h", "4h", "12h", "36h", "actual_exit"}
    assert out["horizons"]["4h"]["settled_episodes"] == 2
    assert out["horizons"]["actual_exit"]["settled_episodes"] == 1
    assert out["horizons"]["actual_exit"]["net_after_cost_win_rate"] == 100.0


def test_analytics_edge_exposes_model_prediction_and_forecast_eval(tmp_path):
    from fastapi.testclient import TestClient

    from dashboard.app import create_app

    paper = DeskStore(tmp_path / "crypto_desk.db")
    shadow = DeskStore(tmp_path / "shadow_desk.db")
    plugins = tmp_path / "plugins"
    plugins.mkdir()

    # Insert one SOL trade (in Checkmate 7-alt universe) and one BTC trade (outside)
    for tid, sid, und in (("t_sol", "sol_fut_mom", "SOL"), ("t_btc", "btc_fut_mom", "BTC")):
        paper.execute(
            "INSERT INTO trades(trade_id, position_id, strategy_id, underlying, instrument_type, instrument_key, "
            "side, qty, entry_price, exit_price, gross_pnl, charges, funding_paid, net_pnl, r_multiple, mfe_pct, "
            "mae_pct, exit_reason, slippage_bps, opened_ts_ms, closed_ts_ms) "
            "VALUES (?, ?, ?, ?, 'FUTURES', ?, 'BUY', 1, 100, 102, 100, 5, 0, 95, "
            "1.0, 2.0, 0.5, 'TARGET', 4.0, 1000, 2000)",
            (tid, f"pos_{tid}", sid, und, f"DELTA_PERP:{und}USD"),
        )
    # Record a Checkmate forecast batch in shadow_desk.db
    shadow.execute(
        "INSERT INTO events(topic, payload_json, ts_ms) VALUES ('CHECKMATE_FORECAST', ?, ?)",
        (json.dumps({"bar_close_ms": BAR_MS, "scores": {"SOL": [0.3, "BULL"]}}), BAR_MS + 5000),
    )

    app = create_app(
        paper,
        plugins_dir=plugins,
        state_provider=lambda: {"checkmate_batch": {"bar_close_ms": BAR_MS, "scores": {"SOL": [0.3, "BULL"]}}},
    )
    client = TestClient(app)
    res = client.get("/api/analytics/edge?dim=by_strategy&underlying=ALL")
    assert res.status_code == 200
    body = res.json()
    assert {"dim", "underlying", "total_trades", "rows", "forecast_eval"} <= set(body.keys())
    rows_by_sid = {r["strategy_id"]: r for r in body["rows"]}
    assert rows_by_sid["sol_fut_mom"]["model_prediction"] is not None
    assert rows_by_sid["sol_fut_mom"]["model_prediction"]["current_bias"] == "BULL"
    assert rows_by_sid["btc_fut_mom"]["model_prediction"] is None
