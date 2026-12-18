"""Exercise real fills and distinct stores, without live subscriptions."""

import pytest

from config import Settings
from core.clock import now_ms
from core.models import ExitPlan, Order, Tick
from daemon import CryptoDeskDaemon
from tests._factories import make_btc_signal, make_perp_spec


def open_pair(tmp_path, staged, side="BUY"):
    desk = CryptoDeskDaemon(
        settings=Settings(use_staged_trade_manager=staged), data_dir=tmp_path, cache_dir=tmp_path / "cache"
    )
    spec = make_perp_spec()
    ts = now_ms()
    signal = make_btc_signal(
        side=side,
        direction="BULL" if side == "BUY" else "BEAR",
        ts_ms=ts,
        ref_price=50000,
        qty=10,
        exit_plan=ExitPlan(sl_pct=0.01, target_pct=0.05, partial_tp_r=None if staged else 1.5, partial_tp_frac=0.4),
    )
    for book in (desk.position_book, desk.shadow_book):
        book.open_position(
            signal, Order("entry", "s1", spec.instrument_key, side, 10, 50000, 10, "FILLED", ts), spec=spec
        )
    return desk, spec, ts


@pytest.mark.parametrize("staged", [False, True])
@pytest.mark.parametrize("side,sign", [("BUY", 1), ("SELL", -1)])
def test_both_books_book_one_partial_and_preserve_runner(tmp_path, staged, side, sign):
    desk, spec, ts = open_pair(tmp_path, staged, side)
    price = 50000 + sign * 800
    for i in range(2):
        tick = Tick(spec.instrument_key, ts + i, price, 1, 1)
        desk._run_tick_mtm_and_exits(tick, price, None, None, spec)
    rows = []
    for book in (desk.position_book, desk.shadow_book):
        [pos] = book.all_positions()
        [leg] = book.store.query("select qty,mfe_pct,net_pnl,exit_reason from trades")
        assert pos.qty == 10 - leg["qty"] and pos.partial_taken
        assert leg["qty"] == (5 if staged else 4)
        assert leg["mfe_pct"] == pytest.approx(1.6)
        assert book.store.query("select ref_price from orders where order_id!='entry'") == [{"ref_price": price}]
        assert pos.last_price == price and pos.high_water_price == price
        rows.append(leg)
    assert rows[0] == rows[1]
    assert desk._shadow_cumulative_pnl == pytest.approx(rows[1]["net_pnl"])
    assert desk.risk_gate.rolling_capital == pytest.approx(
        desk.risk_gate.initial_capital + rows[0]["net_pnl"], abs=0.01
    )


@pytest.mark.parametrize("side,price", [("BUY", 49400), ("SELL", 50600)])
def test_staged_stop_records_current_tick_before_close(tmp_path, side, price):
    desk, spec, ts = open_pair(tmp_path, True, side)
    desk._run_tick_mtm_and_exits(Tick(spec.instrument_key, ts, price, 1, 1), price, None, None, spec)
    for book in (desk.position_book, desk.shadow_book):
        assert not book.all_positions()
        [trade] = book.store.query(
            "select mae_pct,exit_reason,ref_price from trades join orders on exit_order_id=order_id"
        )
        assert trade == {"mae_pct": 1.2, "exit_reason": "STOP_LOSS", "ref_price": price}
    assert not desk._staged_runner_state


def test_staged_failure_still_runs_basic_stops_in_both_books(tmp_path, monkeypatch):
    desk, spec, ts = open_pair(tmp_path, True)

    def fault(*args, **kwargs):
        raise RuntimeError("regime unavailable")

    monkeypatch.setattr(desk, "_evaluate_staged_exits_for_tick", fault)
    desk._run_tick_mtm_and_exits(Tick(spec.instrument_key, ts, 49400, 1, 1), 49400, None, None, spec)
    for book in (desk.position_book, desk.shadow_book):
        assert not book.all_positions()
        assert book.store.query("select exit_reason from trades") == [{"exit_reason": "STOP_LOSS"}]


@pytest.mark.parametrize("sign", [1, -1])
def test_replay_requires_a_later_quote_and_respects_favourable_path(sign):
    from replay_exit_review import overlay_exit

    def simulate(moves):
        return overlay_exit([(n, 100 + sign * x) for n, x in enumerate(moves)], 100, sign, 10, early=True, retain=True)

    assert simulate([-6]) is None
    assert simulate([-6, -7]) == (1, 100 - sign * 7, "early")
    assert simulate([4.6, -6, -7]) is None
    assert simulate([6, 3, 2]) == (2, 100 + sign * 2, "retain")


@pytest.mark.parametrize("side,price", [("BUY", 52600), ("SELL", 47400)])
def test_gap_through_both_targets_closes_entire_position(tmp_path, side, price):
    desk, spec, ts = open_pair(tmp_path, True, side)
    desk._run_tick_mtm_and_exits(Tick(spec.instrument_key, ts, price, 1, 1), price, None, None, spec)
    for book in (desk.position_book, desk.shadow_book):
        assert not book.all_positions()
        assert book.store.query("select qty,exit_reason from trades") == [{"qty": 10, "exit_reason": "TARGET"}]
