"""Regression tests for the 4-stage UI Authority Refactor (UI_Authority_Audit_2026-12-16.md)."""

from __future__ import annotations

import re
import sqlite3
from pathlib import Path

from fastapi.testclient import TestClient

from config import ROOT_DIR
from core.clock import now_ms
from core.store import DeskStore
from dashboard.app import CSRF_HEADER, _enrich_position_metrics, create_app


def _extract_csrf(client: TestClient) -> str:
    m = re.search(r'<meta name="desk-token" content="([^"]+)"', client.get("/").text)
    assert m is not None
    return m.group(1)


def test_stage2_all_12_orphan_routes_pruned_and_canonical_routes_live(tmp_path: Path) -> None:
    store = DeskStore(tmp_path / "orphans.db")
    app = create_app(
        store,
        plugins_dir=ROOT_DIR / "strategy" / "plugins",
        command_handler=lambda cmd, payload: {"status": "ok"},
    )
    client = TestClient(app)
    headers = {CSRF_HEADER: _extract_csrf(client)}

    # All 12 pruned orphan routes must return 404
    pruned_get = (
        "/api/quant-decisions",
        "/api/paper-brain",
        "/api/shadow-condors",
        "/api/scorecard",
        "/api/strategies",
        "/api/strategies/btc_fut_trend_breakout/toml",
    )
    for path in pruned_get:
        assert client.get(path).status_code == 404, f"Expected 404 for GET {path}"

    pruned_post = (
        "/api/paper-brain/toggle",
        "/api/strategies/btc_fut_trend_breakout/toml",
        "/api/strategies/btc_fut_trend_breakout/params",
        "/api/strategies/btc_fut_trend_breakout/freeze",
        "/api/research/rollback",
        "/api/control/test-paper-trade",
    )
    for path in pruned_post:
        assert client.post(path, json={}, headers=headers).status_code == 404, f"Expected 404 for POST {path}"

    # Canonical routes return 200
    for path in ("/api/health", "/api/state", "/api/trades/summary", "/api/analytics/edge", "/api/gate-funnel"):
        assert client.get(path).status_code == 200, f"Expected 200 for GET {path}"


def test_stage1_550_trades_zero_limit_500_drift_and_canonical_schema(tmp_path: Path) -> None:
    store = DeskStore(tmp_path / "drift550.db")
    base_ts = now_ms() - 600 * 60_000
    rows = []
    expected_net = 0.0
    for i in range(550):
        net = 10.0 if (i % 3 != 0) else -5.0
        gross = net + 2.36
        chg = 2.36
        expected_net += net
        und = "BTC" if i % 2 == 0 else "ETH"
        strat = "btc_fut_trend_breakout" if und == "BTC" else "eth_fut_trend_breakout"
        rows.append(
            (
                f"t_{i:04d}",
                f"p_{i:04d}",
                strat,
                und,
                "FUTURES",
                f"DELTA_PERP:{und}USD",
                "BUY",
                1,
                50_000.0,
                50_100.0,
                gross,
                chg,
                0.0,
                net,
                1.0 if net > 0 else -0.5,
                1.2,
                0.3,
                "TARGET" if net > 0 else "STOP_LOSS",
                4.0,
                f"oe_{i:04d}",
                f"ox_{i:04d}",
                base_ts + i * 60_000,
                base_ts + i * 60_000 + 30_000,
            )
        )
    with sqlite3.connect(store.db_path) as conn:
        conn.executemany(
            "INSERT INTO trades (trade_id, position_id, strategy_id, underlying, instrument_type, "
            "instrument_key, side, qty, entry_price, exit_price, gross_pnl, charges, funding_paid, "
            "net_pnl, r_multiple, mfe_pct, mae_pct, exit_reason, slippage_bps, entry_order_id, "
            "exit_order_id, opened_ts_ms, closed_ts_ms) VALUES "
            "(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            rows,
        )

    app = create_app(store, plugins_dir=ROOT_DIR / "strategy" / "plugins")
    client = TestClient(app)

    snap = client.get("/api/state").json()
    assert snap["schema_version"] == 2
    assert isinstance(snap["snapshot_seq"], int) and snap["snapshot_seq"] >= 1
    assert len(snap["trades"]) == 500
    assert snap["kpis"]["total_trades_all_time"] == 550
    assert snap["kpis"]["trades_count"] == 550
    assert abs(snap["risk"]["cumulative_realized_pnl"] - round(expected_net, 2)) < 0.01

    # Canonical Stage 1 derived fields
    assert "desk_streak" in snap["kpis"]
    assert "universe_counts" in snap["kpis"]
    assert snap["kpis"]["universe_counts"]["total"] == 11
    assert "return_pct" in snap["risk"]
    assert "margin_alert" in snap["risk"]
    assert "scale_ratio_label" in snap["mirror"]
    assert "diagnostics_summary_counts" in snap["attribution"]
    assert all("win_rate_pct" in c for c in snap["attribution"]["daily_calendar"])

    # Zero drift on /api/trades/summary
    summary = client.get("/api/trades/summary?book=PAPER&range=ALL").json()
    assert summary["trades_count"] == 550
    assert abs(summary["net_pnl"] - round(expected_net, 2)) < 0.01

    # Zero drift on /api/analytics/edge
    edge = client.get("/api/analytics/edge?dim=by_strategy&underlying=ALL").json()
    assert edge["total_trades"] == 550
    assert sum(r["trades"] for r in edge["rows"]) == 550
    assert abs(sum(r["net_pnl"] for r in edge["rows"]) - round(expected_net, 2)) < 0.05

    # Canonical base_fee_inr + gst_inr on /api/trade/{trade_id}
    td = client.get("/api/trade/t_0000").json()["trade"]
    assert td["base_fee_inr"] == 2.0
    assert td["gst_inr"] == 0.36

    # Canonical price_rail on enriched open position
    enriched = _enrich_position_metrics(
        {
            "position_id": "p_rail",
            "side": "BUY",
            "instrument_type": "FUTURES",
            "qty": 2,
            "contract_value": 0.001,
            "entry_price": 50_000.0,
            "last_price": 50_800.0,
            "stop_price": 49_500.0,
            "initial_stop_price": 49_500.0,
            "target_price": 52_000.0,
            "entry_charges": 5.0,
            "funding_accrued": 0.0,
            "trail_activate_pct": 0.02,
            "trail_step_pct": 0.005,
        },
        usd_inr_rate=85.0,
    )
    rail = enriched["price_rail"]
    assert rail["state_badge"] == "ARMED"
    assert 2.0 <= rail["entry_pct"] <= 98.0
    assert 2.0 <= rail["mark_pct"] <= 98.0
    assert rail["lock_net_floor_inr"] is not None

    # Monotonic snapshot_seq increments when DB changes
    seq1 = snap["snapshot_seq"]
    store.execute(
        "INSERT INTO events (topic, payload_json, ts_ms) VALUES (?, ?, ?)",
        ("gate_pass", "{}", now_ms()),
    )
    seq2 = client.get("/api/state").json()["snapshot_seq"]
    assert seq2 > seq1


def test_stage4_fail_closed_503_when_command_handler_missing(tmp_path: Path) -> None:
    store = DeskStore(tmp_path / "fail503.db")
    app = create_app(store, plugins_dir=ROOT_DIR / "strategy" / "plugins", command_handler=None)
    client = TestClient(app)
    headers = {CSRF_HEADER: _extract_csrf(client)}

    for path in (
        "/api/control/halt",
        "/api/control/flatten",
        "/api/control/restart",
        "/api/positions/pos_1/close",
        "/api/instrument/BTC/pause",
        "/api/plugins/reconcile",
        "/api/mirror/toggle",
        "/api/mirror/sync-wallet",
    ):
        resp = client.post(path, json={}, headers=headers)
        assert resp.status_code == 503, f"Expected 503 fail-closed for POST {path}, got {resp.status_code}"


def test_stage3_dumb_glass_static_guardrails() -> None:
    js = (ROOT_DIR / "dashboard" / "static" / "dashboard.js").read_text(encoding="utf-8")
    charts = (ROOT_DIR / "dashboard" / "static" / "charts.js").read_text(encoding="utf-8")

    # Zero banned M_front calculations or dead chart functions
    assert "/ 1.18" not in js, "GST split math must live on backend /api/trade/{id}"
    assert "|| 85" not in js, "Hardcoded FX fallback must not exist in dashboard.js"
    assert "profit_factor: b.gl" not in js, "Edge Explorer PF math must live on backend /api/analytics/edge"
    assert "drawIntradayPnlCurve" not in charts, "Dead chart function should stay pruned"

    # Strategy toggle & instrument pause must be gated by openSafetyModal
    assert "openSafetyModal" in js
    assert "data-toggle-strat" in js
    assert "data-pause-und" in js

    # Monotonic snapshot_seq staleness guard present
    assert "snapshot_seq" in js


def test_completed_position_alignment_across_state_summary_and_edge(tmp_path: Path) -> None:
    """Partial exits must never inflate trades_count, wins, win_rate_pct, or desk_streak."""
    store = DeskStore(tmp_path / "partial_align.db")
    base_ts = now_ms() - 10 * 60_000
    rows = [
        # 1. Prior losing completed position (BTC)
        (
            "t_loss",
            "pos_loss",
            "btc_fut_trend_breakout_sh_tight",
            "BTC",
            "FUTURES",
            "DELTA_PERP:BTCUSD",
            "BUY",
            1,
            50_000.0,
            49_500.0,
            -400.0,
            5.09,
            0.0,
            -405.09,
            -1.0,
            0.1,
            1.0,
            "STOP_LOSS",
            4.0,
            "oe_1",
            "ox_1",
            base_ts,
            base_ts + 60_000,
        ),
        # 2a. Partial TP1 leg of winning BTC position
        (
            "t_btc_p",
            "pos_btc_win:partial",
            "btc_fut_trend_breakout_sh_tight",
            "BTC",
            "FUTURES",
            "DELTA_PERP:BTCUSD",
            "BUY",
            1,
            50_000.0,
            50_600.0,
            535.0,
            4.11,
            0.0,
            530.89,
            1.2,
            1.2,
            0.1,
            "PARTIAL_TP1",
            3.0,
            "oe_2",
            "ox_2p",
            base_ts + 120_000,
            base_ts + 180_000,
        ),
        # 3. Winning DOGE position
        (
            "t_doge",
            "pos_doge_win",
            "doge_fut_vol_squeeze",
            "DOGE",
            "FUTURES",
            "DELTA_PERP:DOGEUSD",
            "BUY",
            10,
            0.15,
            0.16,
            165.0,
            4.03,
            0.0,
            160.97,
            0.8,
            0.9,
            0.2,
            "TRAIL_SL",
            5.0,
            "oe_3",
            "ox_3",
            base_ts + 180_000,
            base_ts + 240_000,
        ),
        # 4. Winning ETH position
        (
            "t_eth",
            "pos_eth_win",
            "eth_fut_trend_breakout_sh_v1",
            "ETH",
            "FUTURES",
            "DELTA_PERP:ETHUSD",
            "BUY",
            1,
            3_000.0,
            3_030.0,
            166.0,
            4.06,
            0.0,
            161.94,
            0.9,
            1.0,
            0.1,
            "TRAIL_SL",
            4.0,
            "oe_4",
            "ox_4",
            base_ts + 240_000,
            base_ts + 300_000,
        ),
        # 2b. Final runner exit of winning BTC position
        (
            "t_btc_f",
            "pos_btc_win",
            "btc_fut_trend_breakout_sh_tight",
            "BTC",
            "FUTURES",
            "DELTA_PERP:BTCUSD",
            "BUY",
            1,
            50_000.0,
            50_800.0,
            652.0,
            3.68,
            0.0,
            648.32,
            1.6,
            1.7,
            0.1,
            "RUNNER_TRAIL_EXIT",
            3.0,
            "oe_2",
            "ox_2f",
            base_ts + 120_000,
            base_ts + 360_000,
        ),
        # 5. Open SOL position with only a PARTIAL_TP1 fill so far (no final exit)
        (
            "t_sol_open_p",
            "pos_sol_open:partial",
            "sol_fut_climax_spike_fade_5m",
            "SOL",
            "FUTURES",
            "DELTA_PERP:SOLUSD",
            "BUY",
            1,
            150.0,
            155.0,
            105.0,
            5.0,
            0.0,
            100.0,
            1.0,
            1.0,
            0.0,
            "PARTIAL_TP1",
            2.0,
            "oe_5",
            "ox_5p",
            base_ts + 360_000,
            base_ts + 420_000,
        ),
    ]
    with sqlite3.connect(store.db_path) as conn:
        conn.executemany(
            "INSERT INTO trades (trade_id, position_id, strategy_id, underlying, instrument_type, "
            "instrument_key, side, qty, entry_price, exit_price, gross_pnl, charges, funding_paid, "
            "net_pnl, r_multiple, mfe_pct, mae_pct, exit_reason, slippage_bps, entry_order_id, "
            "exit_order_id, opened_ts_ms, closed_ts_ms) VALUES "
            "(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            rows,
        )

    expected_cash_net = round(-405.09 + 530.89 + 160.97 + 161.94 + 648.32 + 100.0, 2)
    app = create_app(store, plugins_dir=ROOT_DIR / "strategy" / "plugins")
    client = TestClient(app)

    snap = client.get("/api/state").json()
    assert snap["kpis"]["desk_streak"]["type"] == "W"
    assert snap["kpis"]["desk_streak"]["count"] == 3
    assert snap["kpis"]["trades_count"] == 4
    assert snap["kpis"]["total_trades_all_time"] == 4
    assert snap["kpis"]["win_rate_pct"] == 75.0
    assert snap["kpis"]["day_wins"] == 3
    assert snap["kpis"]["day_losses"] == 1
    assert abs(snap["risk"]["cumulative_realized_pnl"] - expected_cash_net) < 0.01

    summary = client.get("/api/trades/summary?book=PAPER&range=ALL").json()
    assert summary["trades_count"] == 4
    assert summary["fills_count"] == 6
    assert summary["wins"] == 3
    assert summary["win_rate_pct"] == 75.0
    assert abs(summary["net_pnl"] - expected_cash_net) < 0.01
    assert summary["by_underlying"]["BTC"]["trades"] == 2
    assert summary["by_underlying"]["BTC"]["wins"] == 1
    assert summary["by_underlying"]["BTC"]["losses"] == 1

    edge_strat = client.get("/api/analytics/edge?dim=by_strategy&underlying=ALL").json()
    assert edge_strat["total_trades"] == 4
    assert sum(r["trades"] for r in edge_strat["rows"]) == 4
    assert sum(r["wins"] for r in edge_strat["rows"]) == 3
    assert abs(sum(r["net_pnl"] for r in edge_strat["rows"]) - expected_cash_net) < 0.01

    edge_exit = client.get("/api/analytics/edge?dim=by_exit&underlying=ALL").json()
    assert edge_exit["total_trades"] == 6
    partial_row = next(r for r in edge_exit["rows"] if r["reason"] == "PARTIAL_TP1")
    assert partial_row["trades"] == 2

