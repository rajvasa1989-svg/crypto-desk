import sqlite3
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from core.clock import now_ms
from core.store import DeskStore
from daemon import CryptoDeskDaemon
from execution.paper_broker import PaperBroker
from execution.position_book import PositionBook
from tests._factories import make_btc_signal, make_perp_spec


def test_two_writers_one_fill_even_after_close_and_restart(tmp_path):
    path = tmp_path / "race.db"
    books = [PositionBook(DeskStore(path)) for _ in range(2)]
    barrier = Barrier(2)
    spec = make_perp_spec()
    broker = PaperBroker(usd_inr_rate=85)
    sigs = [make_btc_signal(ref_price=50000, ts_ms=10000, signal_id=f"s{i}") for i in range(2)]

    def submit(i):
        order = broker.execute_signal(sigs[i], spec=spec)
        barrier.wait(timeout=5)
        try:
            return books[i].open_position(sigs[i], order, spec=spec)
        except sqlite3.IntegrityError:
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(submit, range(2)))
    assert results.count(None) == 1
    assert sum(len(book.all_positions()) for book in books) == 1
    assert books[0].store.query("SELECT idempotency_key FROM orders") == [
        {"idempotency_key": CryptoDeskDaemon._signal_idempotency_key(sigs[0])}
    ]
    winner = next(i for i, pos in enumerate(results) if pos)
    exit_order = broker.execute_exit(
        instrument_key=spec.instrument_key, side="SELL", qty=1, ref_price=50100, ts_ms=12000, spec=spec
    )
    assert books[winner].close_position(results[winner].position_id, exit_order, "TARGET")
    restarted = PositionBook(DeskStore(path))
    retry = sigs[1 - winner]
    with pytest.raises(sqlite3.IntegrityError):
        restarted.open_position(retry, broker.execute_signal(retry, spec=spec), spec=spec)
    assert not restarted.all_positions()
    assert len(restarted.store.query("SELECT order_id FROM orders")) == 2


def test_duplicate_checks_are_independent_and_fail_closed(tmp_path):
    desk = CryptoDeskDaemon.__new__(CryptoDeskDaemon)
    desk.store = DeskStore(tmp_path / "paper.db")
    desk.shadow_store = DeskStore(tmp_path / "shadow.db")
    sig = make_btc_signal(ref_price=50000, ts_ms=10000)
    desk._last_entry_key_ts = {("PAPER", sig.strategy_id, sig.instrument_key, "BULL"): now_ms()}
    assert desk._duplicate_entry_block(desk.store, sig, "BULL") == "DUPLICATE_ENTRY_COOLDOWN"
    assert desk._duplicate_entry_block(desk.shadow_store, sig, "BULL") is None
    desk.shadow_store.execute("DROP TABLE orders")
    assert desk._duplicate_entry_block(desk.shadow_store, sig, "BULL") == "DUPLICATE_CHECK_UNAVAILABLE"
