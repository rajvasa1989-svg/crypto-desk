"""Layer 2: Daily compressed zstd Parquet recorder (L2 spreads, option Greeks, candles) & replay."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from core.models import BookSnapshot, Candle, Tick

logger = logging.getLogger(__name__)
_PARQUET_IO_LOCK = threading.Lock()
_FLUSH_EXECUTOR = ThreadPoolExecutor(max_workers=1, thread_name_prefix="parquet-flush")

SNAPSHOT_SCHEMA = pa.schema(
    [
        ("ts_ms", pa.int64()),
        ("instrument_key", pa.string()),
        ("ltp", pa.float64()),
        ("bid", pa.float64()),
        ("ask", pa.float64()),
        ("spread_bps", pa.float64()),
        ("volume", pa.int64()),
        ("oi", pa.int64()),
        ("funding_rate", pa.float64()),
        ("mark_price", pa.float64()),
        ("spot_price", pa.float64()),
        ("iv", pa.float64()),
        ("delta", pa.float64()),
        ("gamma", pa.float64()),
        ("theta", pa.float64()),
        ("vega", pa.float64()),
        ("mark_basis", pa.float64()),
        ("oi_change_6h_usd", pa.float64()),
        ("bid_iv", pa.float64()),
        ("ask_iv", pa.float64()),
        ("best_bid_qty", pa.int64()),
        ("best_ask_qty", pa.int64()),
        ("top5_bid_qty", pa.int64()),
        ("top5_ask_qty", pa.int64()),
        ("l2_bids_json", pa.string()),
        ("l2_asks_json", pa.string()),
    ]
)

CANDLE_SCHEMA = pa.schema(
    [
        ("ts_ms", pa.int64()),
        ("instrument_key", pa.string()),
        ("timeframe_sec", pa.int64()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("volume", pa.int64()),
        ("oi", pa.int64()),
    ]
)


def _utc_day(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC).date().isoformat()


def _append_parquet_rows(path: Path, schema: pa.Schema, rows: list[dict[str, Any]]) -> None:
    """Append a batch into a zstd Parquet file atomically with I/O lock and corruption quarantine."""
    if not rows:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    new_table = pa.Table.from_pylist(rows, schema=schema)
    with _PARQUET_IO_LOCK:
        if path.is_file():
            try:
                existing = pq.read_table(path)
                combined = pa.concat_tables([existing, new_table], promote_options="default")
            except Exception as exc:
                quarantine = path.with_name(f"{path.stem}.corrupt_{int(time.time() * 1000)}{path.suffix}")
                try:
                    os.replace(path, quarantine)
                    logger.error(
                        "Quarantined unreadable Parquet archive %s -> %s (%s)",
                        path,
                        quarantine,
                        exc,
                    )
                except OSError as q_exc:
                    logger.error("Failed to quarantine unreadable Parquet %s: %s (orig: %s)", path, q_exc, exc)
                combined = new_table
        else:
            combined = new_table
        fd, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix=f".{path.name}.", suffix=".tmp")
        os.close(fd)
        try:
            pq.write_table(combined, tmp_name, compression="zstd")
            os.replace(tmp_name, path)
        except Exception:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise


class MarketDataRecorder:
    """Records throttled 15s L2 + ticker/Greeks snapshots and all closed candles for faithful replay."""

    def __init__(
        self,
        base_dir: Path,
        *,
        min_snap_interval_ms: int = 60_000,
        batch_size: int = 120,
        auto_flush: bool = True,
    ) -> None:
        self.base_dir = Path(base_dir)
        self.base_dir.mkdir(parents=True, exist_ok=True)
        self.min_snap_interval_ms = int(min_snap_interval_ms)
        self.batch_size = max(1, int(batch_size))
        self.auto_flush = bool(auto_flush)
        self._lock = threading.Lock()
        self._last_snap_ts: dict[str, int] = {}
        self._last_books: dict[str, BookSnapshot] = {}
        self._snap_buf: list[tuple[str, dict[str, Any]]] = []
        self._candle_buf: list[tuple[str, dict[str, Any]]] = []

    def hourly_context(self, instruments: set[str], as_of_ms: int) -> dict[tuple[str, int], Tick]:
        """Last local observation within two minutes BEFORE each completed UTC hour."""
        result: dict[tuple[str, int], Tick] = {}
        day = datetime.fromtimestamp(as_of_ms / 1000, UTC).date()
        columns = ["instrument_key", "ts_ms", "ltp", "oi", "funding_rate", "mark_price", "spot_price"]
        for offset in range(13):
            path = self.base_dir / f"{day - timedelta(days=offset)}_snapshots.parquet"
            if not path.is_file():
                continue
            try:
                parquet = pq.ParquetFile(path)
                for batch in parquet.iter_batches(columns=columns, batch_size=8192):
                    for row in batch.to_pylist():
                        key, ts = row["instrument_key"], row["ts_ms"]
                        end = (ts // 3_600_000 + 1) * 3_600_000
                        if key not in instruments or end > as_of_ms or end - ts > 120_000:
                            continue
                        old = result.get((key, end))
                        if old is None or ts > old.ts_ms:
                            result[key, end] = Tick(
                                key, ts, row["ltp"], oi=int(row.get("oi") or 0),
                                funding_rate=row.get("funding_rate"), mark_price=row.get("mark_price"),
                                spot_price=row.get("spot_price"),
                            )
            except (OSError, ValueError, KeyError, TypeError):
                logging.getLogger(__name__).warning("Incomplete hourly history in %s", path, exc_info=True)
        return result

    def record_book(self, book: BookSnapshot) -> None:
        with self._lock:
            self._last_books[book.instrument_key] = book

    def record_tick(self, tick: Tick) -> None:
        with self._lock:
            prev_ts = self._last_snap_ts.get(tick.instrument_key, 0)
            if (tick.ts_ms - prev_ts) < self.min_snap_interval_ms:
                return
            self._last_snap_ts[tick.instrument_key] = tick.ts_ms
            book = self._last_books.get(tick.instrument_key)
            bid = float(tick.bid or 0.0)
            ask = float(tick.ask or 0.0)
            best_bid_qty = 0
            best_ask_qty = 0
            top5_bid_qty = 0
            top5_ask_qty = 0
            l2_bids_json = "[]"
            l2_asks_json = "[]"
            if book is not None and book.bid_prices and book.ask_prices:
                bid = float(book.bid_prices[0]) if bid <= 0.0 else bid
                ask = float(book.ask_prices[0]) if ask <= 0.0 else ask
                best_bid_qty = int(book.bid_qtys[0]) if book.bid_qtys else 0
                best_ask_qty = int(book.ask_qtys[0]) if book.ask_qtys else 0
                top5_bid_qty = int(sum(book.bid_qtys[:5]))
                top5_ask_qty = int(sum(book.ask_qtys[:5]))
                l2_bids_json = json.dumps(
                    [[round(p, 6), int(q)] for p, q in zip(book.bid_prices[:5], book.bid_qtys[:5], strict=False)],
                    separators=(",", ":"),
                )
                l2_asks_json = json.dumps(
                    [[round(p, 6), int(q)] for p, q in zip(book.ask_prices[:5], book.ask_qtys[:5], strict=False)],
                    separators=(",", ":"),
                )
            mid = 0.5 * (bid + ask) if (bid > 0.0 and ask > bid) else 0.0
            spread_bps = round(((ask - bid) / mid) * 10_000.0, 2) if mid > 0.0 else 0.0
            row = {
                "ts_ms": int(tick.ts_ms),
                "instrument_key": tick.instrument_key,
                "ltp": float(tick.ltp),
                "bid": bid,
                "ask": ask,
                "spread_bps": spread_bps,
                "volume": int(tick.volume),
                "oi": int(tick.oi),
                "funding_rate": float(tick.funding_rate or 0.0),
                "mark_price": float(tick.mark_price or 0.0),
                "spot_price": float(tick.spot_price or 0.0),
                "iv": float(tick.iv or 0.0),
                "delta": float(tick.delta) if tick.delta is not None else 0.0,
                "gamma": float(tick.gamma) if tick.gamma is not None else 0.0,
                "theta": float(tick.theta) if tick.theta is not None else 0.0,
                "vega": float(tick.vega) if tick.vega is not None else 0.0,
                "mark_basis": float(tick.mark_basis) if tick.mark_basis is not None else 0.0,
                "oi_change_6h_usd": float(tick.oi_change_6h_usd) if tick.oi_change_6h_usd is not None else 0.0,
                "bid_iv": float(tick.bid_iv) if tick.bid_iv is not None else 0.0,
                "ask_iv": float(tick.ask_iv) if tick.ask_iv is not None else 0.0,
                "best_bid_qty": best_bid_qty,
                "best_ask_qty": best_ask_qty,
                "top5_bid_qty": top5_bid_qty,
                "top5_ask_qty": top5_ask_qty,
                "l2_bids_json": l2_bids_json,
                "l2_asks_json": l2_asks_json,
            }
            self._snap_buf.append((_utc_day(tick.ts_ms), row))
            need_flush = self.auto_flush and len(self._snap_buf) >= self.batch_size
        if need_flush:
            self._schedule_flush()

    def record_candle(self, candle: Candle) -> None:
        row = {
            "ts_ms": int(candle.ts_ms),
            "instrument_key": candle.instrument_key,
            "timeframe_sec": int(candle.timeframe_sec),
            "open": float(candle.open),
            "high": float(candle.high),
            "low": float(candle.low),
            "close": float(candle.close),
            "volume": int(candle.volume),
            "oi": int(candle.oi),
        }
        with self._lock:
            self._candle_buf.append((_utc_day(candle.ts_ms), row))
            need_flush = self.auto_flush and len(self._candle_buf) >= 24
        if need_flush:
            self._schedule_flush()

    def _schedule_flush(self) -> None:
        """Offload Parquet flush off the asyncio event loop when a loop is running."""
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            self.flush()
            return
        _FLUSH_EXECUTOR.submit(self.flush)

    def flush(self) -> int:
        with self._lock:
            snaps = list(self._snap_buf)
            candles = list(self._candle_buf)
            self._snap_buf.clear()
            self._candle_buf.clear()
        written = 0
        if snaps:
            by_day: dict[str, list[dict[str, Any]]] = {}
            for day, row in snaps:
                by_day.setdefault(day, []).append(row)
            for day, batch in by_day.items():
                _append_parquet_rows(self.base_dir / f"{day}_snapshots.parquet", SNAPSHOT_SCHEMA, batch)
                written += len(batch)
        if candles:
            by_day_c: dict[str, list[dict[str, Any]]] = {}
            for day, row in candles:
                by_day_c.setdefault(day, []).append(row)
            for day, batch in by_day_c.items():
                _append_parquet_rows(self.base_dir / f"{day}_candles.parquet", CANDLE_SCHEMA, batch)
                written += len(batch)
        return written
