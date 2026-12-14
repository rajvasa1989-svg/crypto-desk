"""Standalone deterministic day-replay engine for recorded Parquet L2 + candles."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from core.clock import FUNDING_HOURS_UTC
from core.models import BookSnapshot, Candle, Tick
from core.store import DeskStore
from execution.paper_broker import PaperBroker
from execution.position_book import PositionBook
from execution.risk_gate import RiskGate
from feed.delta_resolver import DeltaProductResolver
from strategy.base import StrategyRegistry
from strategy.loader import DynamicPluginManager


def replay_recorded_day(
    *,
    market_dir: Path,
    utc_day: str,
    plugins_dir: Path,
    work_dir: Path,
    capital_pool: float = 50_000.0,
) -> dict[str, Any]:
    """Deterministically replay a recorded Parquet day (candles + ticks/L2 spreads) across all plugins."""
    c_path = Path(market_dir) / f"{utc_day}_candles.parquet"
    s_path = Path(market_dir) / f"{utc_day}_snapshots.parquet"
    candles = pq.read_table(c_path).to_pylist() if c_path.is_file() else []
    snaps = pq.read_table(s_path).to_pylist() if s_path.is_file() else []

    timeline: list[tuple[int, int, dict[str, Any]]] = []
    for r in snaps:
        timeline.append((int(r["ts_ms"]), 0, r))
    for r in candles:
        timeline.append((int(r["ts_ms"]), 1, r))
    timeline.sort(key=lambda item: (item[0], item[1]))

    work_dir.mkdir(parents=True, exist_ok=True)
    store = DeskStore(work_dir / "replay.db")
    resolver = DeltaProductResolver()
    registry = StrategyRegistry()
    broker = PaperBroker()
    book_mgr = PositionBook(store)
    gate = RiskGate(initial_capital=capital_pool)
    gate.sync_utc_day(utc_day)
    pm = DynamicPluginManager(registry, plugins_dir=plugins_dir, has_open_position=book_mgr.has_open_for_strategy)
    for spec in resolver.all_perpetuals().values():
        pm.bind_underlying(
            spec.underlying,
            perp_key=spec.instrument_key,
            qty=1,
            perp_qty=1,
        )

    latest_spreads: dict[str, float] = {}
    latest_books: dict[str, BookSnapshot] = {}
    latest_funding_rates: dict[str, float] = {}
    last_funding_slot_by_key: dict[str, str] = {}
    for ts_ms, kind, row in timeline:
        dt_utc = datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC)
        gate.sync_utc_day(dt_utc.date().isoformat())
        if kind == 0:
            tick = Tick(
                instrument_key=str(row["instrument_key"]),
                ts_ms=ts_ms,
                ltp=float(row["ltp"]),
                volume=int(row["volume"]),
                oi=int(row["oi"]),
                bid=float(row["bid"]),
                ask=float(row["ask"]),
                funding_rate=float(row["funding_rate"]),
                mark_price=float(row["mark_price"]) or None,
                spot_price=float(row["spot_price"]) or None,
                iv=float(row["iv"]) or None,
                delta=float(row["delta"]) or None,
                gamma=float(row.get("gamma") or 0.0) or None,
                theta=float(row.get("theta") or 0.0) or None,
                vega=float(row.get("vega") or 0.0) or None,
            )
            latest_spreads[tick.instrument_key] = float(row.get("spread_bps") or 4.0)
            if tick.funding_rate:
                latest_funding_rates[tick.instrument_key] = float(tick.funding_rate)
        if dt_utc.hour in FUNDING_HOURS_UTC and dt_utc.minute == 0:
            slot = f"{dt_utc.date().isoformat()}T{dt_utc.hour:02d}"
            for open_pos in book_mgr.all_positions():
                if open_pos.instrument_type != "FUTURES":
                    continue
                ikey = open_pos.instrument_key
                if last_funding_slot_by_key.get(ikey) == slot:
                    continue
                fr = latest_funding_rates.get(ikey, 0.0)
                if fr != 0.0:
                    book_mgr.apply_funding_settlement(ikey, fr)
                    last_funding_slot_by_key[ikey] = slot
        if kind == 0:
            raw_bids = row.get("l2_bids_json")
            raw_asks = row.get("l2_asks_json")
            if raw_bids and raw_asks and raw_bids != "[]" and raw_asks != "[]":
                try:
                    b_lvls = json.loads(str(raw_bids))
                    a_lvls = json.loads(str(raw_asks))
                    if b_lvls and a_lvls:
                        latest_books[tick.instrument_key] = BookSnapshot(
                            instrument_key=tick.instrument_key,
                            ts_ms=ts_ms,
                            bid_prices=tuple(float(lv[0]) for lv in b_lvls),
                            bid_qtys=tuple(int(lv[1]) for lv in b_lvls),
                            ask_prices=tuple(float(lv[0]) for lv in a_lvls),
                            ask_qtys=tuple(int(lv[1]) for lv in a_lvls),
                        )
                except Exception:
                    pass
            for pos, reason in book_mgr.mark_to_market(tick.instrument_key, tick.ltp, ts_ms):
                tr = book_mgr.close_position(
                    pos.position_id,
                    broker.execute_exit(
                        instrument_key=pos.instrument_key,
                        side=pos.side,
                        qty=pos.qty,
                        ref_price=tick.ltp,
                        ts_ms=ts_ms,
                        spec=resolver.get_spec(pos.instrument_key),
                        book=latest_books.get(pos.instrument_key),
                    ),
                    reason,
                )
                if tr is not None:
                    gate.record_realized_pnl(tr.net_pnl, strategy_id=tr.strategy_id)
            registry.dispatch_tick(tick)
        else:
            candle = Candle(
                instrument_key=str(row["instrument_key"]),
                timeframe_sec=int(row["timeframe_sec"]),
                ts_ms=ts_ms,
                open=float(row["open"]),
                high=float(row["high"]),
                low=float(row["low"]),
                close=float(row["close"]),
                volume=int(row["volume"]),
                oi=int(row["oi"]),
            )
            for pos, reason in book_mgr.mark_to_market(candle.instrument_key, candle.close, ts_ms):
                tr = book_mgr.close_position(
                    pos.position_id,
                    broker.execute_exit(
                        instrument_key=pos.instrument_key,
                        side=pos.side,
                        qty=pos.qty,
                        ref_price=candle.close,
                        ts_ms=ts_ms,
                        spec=resolver.get_spec(pos.instrument_key),
                        book=latest_books.get(pos.instrument_key),
                    ),
                    reason,
                )
                if tr is not None:
                    gate.record_realized_pnl(tr.net_pnl, strategy_id=tr.strategy_id)
            for sig in registry.dispatch_candle(candle):
                spec = resolver.get_spec(sig.instrument_key)
                dec = gate.evaluate(
                    sig,
                    open_positions=book_mgr.all_positions(),
                    contract_value=spec.contract_value if spec else 1.0,
                    spread_bps=latest_spreads.get(sig.instrument_key),
                )
                if dec.allowed:
                    order = broker.execute_signal(sig, spec=spec, book=latest_books.get(sig.instrument_key))
                    book_mgr.open_position(sig, order, spec=spec)

    trades = store.query("SELECT * FROM trades ORDER BY closed_ts_ms ASC")
    net_pnl = round(sum(float(t["net_pnl"]) for t in trades), 2)
    wins = sum(1 for t in trades if float(t["net_pnl"]) > 0.0)
    return {
        "utc_day": utc_day,
        "events_replayed": len(timeline),
        "trades": len(trades),
        "wins": wins,
        "losses": len(trades) - wins,
        "net_pnl_inr": net_pnl,
    }
