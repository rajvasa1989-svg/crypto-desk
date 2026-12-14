"""Layer 4: DuckDB 2.0 single-strategy Parquet replay engine with per-filter block attribution."""

from __future__ import annotations

import tempfile
from collections.abc import Callable
from pathlib import Path

import duckdb
import msgspec

from core.clock import from_epoch_ms
from core.models import BookSnapshot, Candle, ExitPlan, Signal, Tick, Trade
from core.store import DeskStore
from execution.paper_broker import FeeSchedule
from execution.position_book import PositionBook
from strategy.base import Strategy

FilterPredicate = Callable[[Signal, BookSnapshot | None], bool]


class ReplayResult(msgspec.Struct, frozen=True):
    """Deterministic single-strategy replay summary over recorded Parquet sessions."""

    strategy_id: str
    sessions_count: int
    raw_signals_count: int
    executed_trades_count: int
    wins: int
    losses: int
    win_rate_pct: float
    gross_pnl: float
    total_charges: float
    net_pnl: float
    profit_factor: float
    expectancy_inr: float
    max_dd_inr: float
    avg_slippage_bps: float
    trade_pnls: tuple[float, ...] = ()
    daily_pnl: dict[str, float] = msgspec.field(default_factory=dict)
    filter_blocks: dict[str, tuple[str, ...]] = msgspec.field(default_factory=dict)


def compute_vol_scaled_exit_plan(
    base: ExitPlan,
    *,
    current_vix: float,
    baseline_vix: float = 14.0,
    min_mult: float = 0.75,
    max_mult: float = 1.40,
) -> ExitPlan:
    """Tier-1 deterministic regime scaling: scale SL/target/trail to live India VIX."""
    if current_vix <= 0.0 or baseline_vix <= 0.0:
        return base
    mult = max(min_mult, min(max_mult, current_vix / baseline_vix))
    return ExitPlan(
        sl_pct=round(base.sl_pct * mult, 4),
        target_pct=round(base.target_pct * mult, 4),
        trail_activate_pct=(round(base.trail_activate_pct * mult, 4) if base.trail_activate_pct is not None else None),
        trail_step_pct=(round(base.trail_step_pct * mult, 4) if base.trail_step_pct is not None else None),
        max_hold_min=base.max_hold_min,
        max_spread_bps=round(base.max_spread_bps * max(1.0, mult), 2),
    )


def _scaled_fee_schedule(base: FeeSchedule | None, multiplier: float) -> FeeSchedule:
    ref = base or FeeSchedule()
    if multiplier == 1.0:
        return ref
    return FeeSchedule(
        brokerage_per_order=ref.brokerage_per_order * multiplier,
        stt_sell_rate=ref.stt_sell_rate * multiplier,
        exchange_txn_rate=ref.exchange_txn_rate * multiplier,
        stamp_duty_buy_rate=ref.stamp_duty_buy_rate * multiplier,
        sebi_turnover_rate=ref.sebi_turnover_rate * multiplier,
        gst_rate=ref.gst_rate,
    )


def _summarize_replay_trades(
    *,
    strategy_id: str,
    sessions_count: int,
    raw_signals_count: int,
    trades: list[Trade],
    filter_blocks: dict[str, list[str]],
) -> ReplayResult:
    ordered = sorted(trades, key=lambda t: t.closed_ts_ms)
    pnls = [float(t.net_pnl) for t in ordered]
    n = len(pnls)
    wins = sum(1 for x in pnls if x > 0.0)
    losses = n - wins
    gross_wins = sum(x for x in pnls if x > 0.0)
    gross_losses = sum(abs(x) for x in pnls if x <= 0.0)
    gross_pnl = sum(float(t.gross_pnl) for t in ordered)
    charges = sum(float(t.charges) for t in ordered)
    net_pnl = sum(pnls)
    avg_slip = sum(float(t.slippage_bps) for t in ordered) / n if n else 0.0

    run = 0.0
    peak = 0.0
    max_dd = 0.0
    daily: dict[str, float] = {}
    for tr in ordered:
        x = float(tr.net_pnl)
        run += x
        if run > peak:
            peak = run
        dd = run - peak
        if dd < max_dd:
            max_dd = dd
        day_iso = from_epoch_ms(tr.closed_ts_ms).date().isoformat()
        daily[day_iso] = round(daily.get(day_iso, 0.0) + x, 2)

    pf = round(gross_wins / gross_losses, 3) if gross_losses > 0.0 else (99.0 if gross_wins > 0.0 else 0.0)
    return ReplayResult(
        strategy_id=strategy_id,
        sessions_count=sessions_count,
        raw_signals_count=raw_signals_count,
        executed_trades_count=n,
        wins=wins,
        losses=losses,
        win_rate_pct=round((wins / n) * 100.0, 2) if n else 0.0,
        gross_pnl=round(gross_pnl, 2),
        total_charges=round(charges, 2),
        net_pnl=round(net_pnl, 2),
        profit_factor=pf,
        expectancy_inr=round(net_pnl / n, 2) if n else 0.0,
        max_dd_inr=round(max_dd, 2),
        avg_slippage_bps=round(avg_slip, 2),
        trade_pnls=tuple(round(x, 2) for x in pnls),
        daily_pnl=daily,
        filter_blocks={k: tuple(v) for k, v in filter_blocks.items()},
    )


class ParquetReplayEngine:
    """Streams recorded daily zstd Parquet ticks & bars via DuckDB 2.0 into an isolated strategy."""

    def __init__(self, parquet_dir: Path, *, fee_schedule: FeeSchedule | None = None) -> None:
        self.parquet_dir = Path(parquet_dir)
        self.fee_schedule = fee_schedule or FeeSchedule()

    @staticmethod
    def _is_valid_parquet(path: Path) -> bool:
        try:
            if path.stat().st_size < 12:
                return False
            with path.open("rb") as fh:
                if fh.read(4) != b"PAR1":
                    return False
                fh.seek(-4, 2)
                return fh.read(4) == b"PAR1"
        except OSError:
            return False

    def list_session_dirs(self, *, lookback_sessions: int | None = None) -> list[Path]:
        """Return sorted YYYY-MM-DD session directories containing valid Parquet files."""
        if not self.parquet_dir.is_dir():
            return []
        dirs = sorted(
            p
            for p in self.parquet_dir.iterdir()
            if p.is_dir()
            and (self._is_valid_parquet(p / "bars.parquet") or self._is_valid_parquet(p / "ticks.parquet"))
        )
        if lookback_sessions is not None and lookback_sessions > 0:
            return dirs[-lookback_sessions:]
        return dirs

    def load_events(
        self,
        *,
        session_dirs: list[Path],
        instrument_keys: set[str] | None = None,
    ) -> list[tuple[int, str, Tick | Candle]]:
        """Read ticks and bars for selected sessions via DuckDB 2.0 in chronological order."""
        tick_paths = [str(d / "ticks.parquet") for d in session_dirs if self._is_valid_parquet(d / "ticks.parquet")]
        bar_paths = [str(d / "bars.parquet") for d in session_dirs if self._is_valid_parquet(d / "bars.parquet")]
        events: list[tuple[int, str, Tick | Candle]] = []
        con = duckdb.connect(":memory:")
        try:
            if tick_paths:
                rows = con.execute(
                    "SELECT instrument_key, ts_ms, ltp, ltq, volume, oi, bid, ask, "
                    "iv, delta, gamma, theta, vega FROM read_parquet(?) ORDER BY ts_ms ASC",
                    [tick_paths],
                ).fetchall()
                for r in rows:
                    ikey = str(r[0])
                    if instrument_keys and ikey not in instrument_keys:
                        continue
                    tick = Tick(
                        instrument_key=ikey,
                        ts_ms=int(r[1]),
                        ltp=float(r[2]),
                        ltq=int(r[3]),
                        volume=int(r[4]),
                        oi=int(r[5]),
                        bid=float(r[6]),
                        ask=float(r[7]),
                        iv=float(r[8]),
                        delta=float(r[9]),
                        gamma=float(r[10]),
                        theta=float(r[11]),
                        vega=float(r[12]),
                    )
                    events.append((tick.ts_ms, "0_tick", tick))
            if bar_paths:
                rows = con.execute(
                    "SELECT instrument_key, timeframe_sec, ts_ms, open, high, low, close, "
                    "volume, oi FROM read_parquet(?) ORDER BY ts_ms ASC",
                    [bar_paths],
                ).fetchall()
                for r in rows:
                    ikey = str(r[0])
                    if instrument_keys and ikey not in instrument_keys:
                        continue
                    candle = Candle(
                        instrument_key=ikey,
                        timeframe_sec=int(r[1]),
                        ts_ms=int(r[2]),
                        open=float(r[3]),
                        high=float(r[4]),
                        low=float(r[5]),
                        close=float(r[6]),
                        volume=int(r[7]),
                        oi=int(r[8]),
                    )
                    events.append((candle.ts_ms, "1_bar", candle))
        finally:
            con.close()
        events.sort(key=lambda item: (item[0], item[1]))
        return events

    def replay_strategy(
        self,
        strategy: Strategy,
        *,
        lookback_sessions: int | None = None,
        session_dirs: list[Path] | None = None,
        instrument_keys: set[str] | None = None,
        filter_predicates: dict[str, FilterPredicate] | None = None,
        cost_multiplier: float = 1.0,
        tick_size: float = 0.05,
    ) -> ReplayResult:
        """Replay one isolated strategy across recorded Parquet sessions and attribute filters."""
        chosen_dirs = (
            session_dirs if session_dirs is not None else self.list_session_dirs(lookback_sessions=lookback_sessions)
        )
        events = self.load_events(session_dirs=chosen_dirs, instrument_keys=instrument_keys)
        return self.replay_events(
            strategy,
            events=events,
            sessions_count=len(chosen_dirs),
            filter_predicates=filter_predicates,
            cost_multiplier=cost_multiplier,
            tick_size=tick_size,
        )

    def replay_events(
        self,
        strategy: Strategy,
        *,
        events: list[tuple[int, str, Tick | Candle]],
        sessions_count: int,
        filter_predicates: dict[str, FilterPredicate] | None = None,
        cost_multiplier: float = 1.0,
        tick_size: float = 0.05,
    ) -> ReplayResult:
        """Replay preloaded chronological tick/candle events into an isolated PositionBook."""
        preds = filter_predicates or {}
        filter_blocks: dict[str, list[str]] = {name: [] for name in preds}
        trades: list[Trade] = []
        raw_signals = 0
        books: dict[str, BookSnapshot] = {}

        with tempfile.TemporaryDirectory(prefix="replay_") as tmpdir:
            store = DeskStore(Path(tmpdir) / "replay.db")
            schedule = _scaled_fee_schedule(self.fee_schedule, cost_multiplier)
            book_mgr = PositionBook(store, schedule=schedule, require_book=False)
            book_mgr._on_position_closed = lambda _pid, tr: trades.append(tr)

            def _dispatch_signal(sig: Signal) -> None:
                nonlocal raw_signals
                raw_signals += 1
                snap = books.get(sig.instrument_key)
                blocked_any = False
                # Evaluate EVERY filter independently so Jaccard overlap is exact
                for fname, pred in preds.items():
                    if not pred(sig, snap):
                        filter_blocks[fname].append(sig.signal_id)
                        blocked_any = True
                if blocked_any:
                    return
                if not book_mgr.open_positions(sig.strategy_id):
                    book_mgr.open_from_signal(sig, book=snap, tick_size=tick_size)

            last_ts_ms = 0
            for ts_ms, kind, obj in events:
                last_ts_ms = ts_ms
                if kind == "0_tick" and isinstance(obj, Tick):
                    if obj.bid > 0.0 and obj.ask > 0.0:
                        books[obj.instrument_key] = BookSnapshot(
                            instrument_key=obj.instrument_key,
                            ts_ms=obj.ts_ms,
                            bid_prices=(obj.bid,),
                            bid_qtys=(max(1, obj.ltq or 100),),
                            ask_prices=(obj.ask,),
                            ask_qtys=(max(1, obj.ltq or 100),),
                        )
                    book_mgr.on_tick(obj, book=books.get(obj.instrument_key), tick_size=tick_size)
                    sig = strategy.on_tick(obj)
                    if sig is not None:
                        _dispatch_signal(sig)
                elif isinstance(obj, Candle):
                    sig = strategy.on_candle(obj)
                    if sig is not None:
                        _dispatch_signal(sig)

            if last_ts_ms > 0 and book_mgr.open_positions():
                book_mgr.flatten_all(ts_ms=last_ts_ms, exit_reason="REPLAY_EOD")

        return _summarize_replay_trades(
            strategy_id=strategy.strategy_id,
            sessions_count=sessions_count,
            raw_signals_count=raw_signals,
            trades=trades,
            filter_blocks=filter_blocks,
        )
