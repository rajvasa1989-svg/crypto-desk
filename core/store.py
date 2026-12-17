"""Layer 1: SQLite WAL transactional store and thread-safe zstd Parquet recorder."""

from __future__ import annotations

import sqlite3
import threading
from collections.abc import Generator, Iterable
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS positions (
    position_id TEXT PRIMARY KEY,
    instrument_key TEXT NOT NULL,
    side TEXT NOT NULL,
    qty INTEGER NOT NULL,
    entry_price REAL NOT NULL,
    opened_ts_ms INTEGER NOT NULL,
    last_price REAL NOT NULL DEFAULT 0.0,
    stop_price REAL,
    target_price REAL,
    unrealized_pnl REAL NOT NULL DEFAULT 0.0,
    strategy_id TEXT NOT NULL DEFAULT '',
    underlying TEXT NOT NULL DEFAULT '',
    direction TEXT NOT NULL DEFAULT '',
    instrument_type TEXT NOT NULL DEFAULT 'FUTURES',
    contract_value REAL NOT NULL DEFAULT 1.0,
    high_water_price REAL NOT NULL DEFAULT 0.0,
    low_water_price REAL NOT NULL DEFAULT 0.0,
    trail_active INTEGER NOT NULL DEFAULT 0,
    funding_accrued REAL NOT NULL DEFAULT 0.0,
    initial_risk_inr REAL NOT NULL DEFAULT 0.0,
    initial_margin_pct REAL NOT NULL DEFAULT 0.0,
    maintenance_margin_pct REAL NOT NULL DEFAULT 0.0,
    entry_order_id TEXT NOT NULL DEFAULT '',
    entry_context_json TEXT NOT NULL DEFAULT '',
    exit_plan_json TEXT NOT NULL DEFAULT '',
    entry_charges REAL NOT NULL DEFAULT 0.0,
    entry_slippage_bps REAL NOT NULL DEFAULT 0.0,
    partial_taken INTEGER NOT NULL DEFAULT 0
) STRICT;

CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY,
    signal_id TEXT NOT NULL,
    instrument_key TEXT NOT NULL,
    side TEXT NOT NULL,
    qty INTEGER NOT NULL,
    price REAL NOT NULL,
    charges REAL NOT NULL,
    status TEXT NOT NULL,
    ts_ms INTEGER NOT NULL,
    ref_price REAL NOT NULL DEFAULT 0.0,
    slippage_bps REAL NOT NULL DEFAULT 0.0,
    idempotency_key TEXT NOT NULL DEFAULT ''
) STRICT;

CREATE TABLE IF NOT EXISTS trades (
    trade_id TEXT PRIMARY KEY,
    instrument_key TEXT NOT NULL,
    side TEXT NOT NULL,
    qty INTEGER NOT NULL,
    entry_price REAL NOT NULL,
    exit_price REAL NOT NULL,
    gross_pnl REAL NOT NULL,
    charges REAL NOT NULL,
    net_pnl REAL NOT NULL,
    exit_reason TEXT NOT NULL,
    opened_ts_ms INTEGER NOT NULL,
    closed_ts_ms INTEGER NOT NULL,
    strategy_id TEXT NOT NULL DEFAULT '',
    underlying TEXT NOT NULL DEFAULT '',
    instrument_type TEXT NOT NULL DEFAULT 'FUTURES',
    slippage_bps REAL NOT NULL DEFAULT 0.0,
    funding_paid REAL NOT NULL DEFAULT 0.0,
    mfe_pct REAL NOT NULL DEFAULT 0.0,
    mae_pct REAL NOT NULL DEFAULT 0.0,
    r_multiple REAL NOT NULL DEFAULT 0.0,
    trail_activated INTEGER NOT NULL DEFAULT 0,
    position_id TEXT NOT NULL DEFAULT '',
    entry_order_id TEXT NOT NULL DEFAULT '',
    exit_order_id TEXT NOT NULL DEFAULT '',
    entry_context_json TEXT NOT NULL DEFAULT '',
    exit_context_json TEXT NOT NULL DEFAULT ''
) STRICT;

CREATE TABLE IF NOT EXISTS delta_orders (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    paper_ref_id TEXT NOT NULL DEFAULT '',
    broker_order_id TEXT NOT NULL DEFAULT '',
    instrument_key TEXT NOT NULL,
    underlying TEXT NOT NULL DEFAULT '',
    instrument_type TEXT NOT NULL DEFAULT 'FUTURES',
    strategy_id TEXT NOT NULL DEFAULT '',
    side TEXT NOT NULL,
    qty INTEGER NOT NULL,
    paper_qty INTEGER NOT NULL DEFAULT 0,
    scale_factor REAL NOT NULL DEFAULT 1.0,
    price REAL NOT NULL DEFAULT 0.0,
    status TEXT NOT NULL,
    message TEXT NOT NULL DEFAULT '',
    ts_ms INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    topic TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    ts_ms INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS research_graveyard (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    strategy_id TEXT NOT NULL,
    candidate_hash TEXT NOT NULL,
    params_json TEXT NOT NULL,
    drop_stage TEXT NOT NULL,
    drop_reason TEXT NOT NULL,
    trades_count INTEGER NOT NULL DEFAULT 0,
    net_pnl REAL NOT NULL DEFAULT 0.0,
    profit_factor REAL NOT NULL DEFAULT 0.0,
    ts_ms INTEGER NOT NULL
) STRICT;

CREATE INDEX IF NOT EXISTS idx_graveyard_sid_hash
    ON research_graveyard (strategy_id, candidate_hash);

CREATE TABLE IF NOT EXISTS tuning_runs (
    run_id TEXT PRIMARY KEY,
    strategy_id TEXT NOT NULL,
    tier TEXT NOT NULL,
    status TEXT NOT NULL,
    candidate_hash TEXT NOT NULL DEFAULT '',
    params_json TEXT NOT NULL DEFAULT '{}',
    incumbent_metrics_json TEXT NOT NULL DEFAULT '{}',
    candidate_metrics_json TEXT NOT NULL DEFAULT '{}',
    validation_json TEXT NOT NULL DEFAULT '{}',
    snapshot_path TEXT NOT NULL DEFAULT '',
    ts_ms INTEGER NOT NULL
) STRICT;

CREATE INDEX IF NOT EXISTS idx_tuning_runs_sid_ts
    ON tuning_runs (strategy_id, ts_ms DESC);

CREATE TABLE IF NOT EXISTS exit_marks (
    trade_id TEXT PRIMARY KEY,
    instrument_key TEXT NOT NULL,
    closed_ms INTEGER NOT NULL,
    side TEXT NOT NULL,
    exit_price REAL NOT NULL,
    observed_ms INTEGER,
    move_bps REAL
) STRICT;
CREATE INDEX IF NOT EXISTS idx_exit_marks_time ON exit_marks(closed_ms);

CREATE TABLE IF NOT EXISTS blocked_marks (
    signal_id TEXT NOT NULL,
    blocked_ms INTEGER NOT NULL,
    instrument_key TEXT NOT NULL,
    strategy_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    side TEXT NOT NULL,
    ref_price REAL NOT NULL,
    observed_ms INTEGER,
    move_bps REAL,
    PRIMARY KEY (signal_id, blocked_ms)
) STRICT;
CREATE INDEX IF NOT EXISTS idx_blocked_marks_time ON blocked_marks(blocked_ms);

CREATE TABLE IF NOT EXISTS risk_state (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL,
    updated_ts_ms INTEGER NOT NULL
) STRICT;
"""


class DeskStore:
    """SQLite WAL connection manager and schema initializer."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self.init_schema()

    @contextmanager
    def connect(self) -> Generator[sqlite3.Connection, None, None]:
        conn = sqlite3.connect(self.db_path, timeout=5.0)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
            conn.execute("PRAGMA foreign_keys=ON;")
            yield conn
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    def init_schema(self) -> None:
        migrations: dict[str, list[tuple[str, str]]] = {
            "positions": [
                ("strategy_id", "TEXT NOT NULL DEFAULT ''"),
                ("underlying", "TEXT NOT NULL DEFAULT ''"),
                ("direction", "TEXT NOT NULL DEFAULT ''"),
                ("instrument_type", "TEXT NOT NULL DEFAULT 'FUTURES'"),
                ("contract_value", "REAL NOT NULL DEFAULT 1.0"),
                ("high_water_price", "REAL NOT NULL DEFAULT 0.0"),
                ("low_water_price", "REAL NOT NULL DEFAULT 0.0"),
                ("trail_active", "INTEGER NOT NULL DEFAULT 0"),
                ("funding_accrued", "REAL NOT NULL DEFAULT 0.0"),
                ("initial_risk_inr", "REAL NOT NULL DEFAULT 0.0"),
                ("initial_margin_pct", "REAL NOT NULL DEFAULT 0.0"),
                ("maintenance_margin_pct", "REAL NOT NULL DEFAULT 0.0"),
                ("entry_order_id", "TEXT NOT NULL DEFAULT ''"),
                ("entry_context_json", "TEXT NOT NULL DEFAULT ''"),
                ("exit_plan_json", "TEXT NOT NULL DEFAULT ''"),
                ("entry_charges", "REAL NOT NULL DEFAULT 0.0"),
                ("entry_slippage_bps", "REAL NOT NULL DEFAULT 0.0"),
                ("partial_taken", "INTEGER NOT NULL DEFAULT 0"),
            ],
            "orders": [
                ("ref_price", "REAL NOT NULL DEFAULT 0.0"),
                ("slippage_bps", "REAL NOT NULL DEFAULT 0.0"),
                ("idempotency_key", "TEXT NOT NULL DEFAULT ''"),
            ],
            "trades": [
                ("strategy_id", "TEXT NOT NULL DEFAULT ''"),
                ("underlying", "TEXT NOT NULL DEFAULT ''"),
                ("instrument_type", "TEXT NOT NULL DEFAULT 'FUTURES'"),
                ("slippage_bps", "REAL NOT NULL DEFAULT 0.0"),
                ("funding_paid", "REAL NOT NULL DEFAULT 0.0"),
                ("mfe_pct", "REAL NOT NULL DEFAULT 0.0"),
                ("mae_pct", "REAL NOT NULL DEFAULT 0.0"),
                ("r_multiple", "REAL NOT NULL DEFAULT 0.0"),
                ("trail_activated", "INTEGER NOT NULL DEFAULT 0"),
                ("position_id", "TEXT NOT NULL DEFAULT ''"),
                ("entry_order_id", "TEXT NOT NULL DEFAULT ''"),
                ("exit_order_id", "TEXT NOT NULL DEFAULT ''"),
                ("entry_context_json", "TEXT NOT NULL DEFAULT ''"),
                ("exit_context_json", "TEXT NOT NULL DEFAULT ''"),
            ],
        }
        with self._lock, self.connect() as conn:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.executescript(SCHEMA_SQL)
            for table, cols_to_add in migrations.items():
                existing = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
                for col_name, col_def in cols_to_add:
                    if col_name not in existing:
                        conn.execute(f"ALTER TABLE {table} ADD COLUMN {col_name} {col_def}")
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_trades_position_id "
                "ON trades (position_id) WHERE position_id != ''"
            )
            conn.execute("DROP INDEX IF EXISTS idx_positions_unique_strategy")
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_positions_unique_strategy_inst_dir "
                "ON positions (strategy_id, instrument_key, direction) WHERE strategy_id != ''"
            )
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_orders_idempotency "
                "ON orders (idempotency_key) WHERE idempotency_key != ''"
            )

    def execute(self, sql: str, params: Iterable[Any] = ()) -> int:
        with self._lock, self.connect() as conn:
            cur = conn.execute(sql, tuple(params))
            return cur.rowcount

    def query(self, sql: str, params: Iterable[Any] = ()) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
            return [dict(row) for row in rows]


class ParquetRecorder:
    """Thread-safe zstd Parquet writer for streaming market data or telemetry batches."""

    def __init__(self, file_path: Path, schema: pa.Schema) -> None:
        self.file_path = Path(file_path)
        self.file_path.parent.mkdir(parents=True, exist_ok=True)
        self.schema = schema
        self._lock = threading.Lock()
        self._writer: pq.ParquetWriter | None = None

    def _ensure_writer(self) -> pq.ParquetWriter:
        if self._writer is None:
            self._writer = pq.ParquetWriter(
                where=str(self.file_path),
                schema=self.schema,
                compression="zstd",
            )
        return self._writer

    def write_rows(self, rows: list[dict[str, Any]]) -> int:
        if not rows:
            return 0
        table = pa.Table.from_pylist(rows, schema=self.schema)
        with self._lock:
            writer = self._ensure_writer()
            writer.write_table(table)
        return len(rows)

    def close(self) -> None:
        with self._lock:
            if self._writer is not None:
                self._writer.close()
                self._writer = None

    def __enter__(self) -> ParquetRecorder:
        return self

    def __exit__(self, _exc_type: object, _exc: object, _tb: object) -> None:
        self.close()
