"""Layer 3: Plug-and-play Strategy Protocol and isolated StrategyRegistry."""

from __future__ import annotations

import logging
from collections import deque
from typing import Protocol, runtime_checkable

from core.models import BookSnapshot, Candle, Signal, Tick

logger = logging.getLogger(__name__)


@runtime_checkable
class Strategy(Protocol):
    """Minimal pure contract every plug-and-play strategy implements.

    Strategies must remain side-effect-free: they consume market structs and
    return Signal objects tagged with their own strategy_id.
    """

    @property
    def strategy_id(self) -> str: ...

    def on_tick(self, tick: Tick) -> Signal | None: ...

    def on_candle(self, candle: Candle) -> Signal | None: ...

    def on_book(self, book: BookSnapshot) -> Signal | None: ...


@runtime_checkable
class OptionStrategy(Strategy, Protocol):
    """Strategy with mutable ATM option contract bindings and lot size."""

    ce_key: str
    pe_key: str
    qty: int


class BaseStrategy:
    """Optional convenience base class with no-op hooks for plug-and-play strategies."""

    strategy_id: str
    ce_key: str = ""
    pe_key: str = ""
    qty: int = 1

    def __init__(self, strategy_id: str) -> None:
        if not strategy_id.strip():
            raise ValueError("strategy_id must be non-empty")
        self.strategy_id = strategy_id

    def on_tick(self, tick: Tick) -> Signal | None:
        return None

    def on_candle(self, candle: Candle) -> Signal | None:
        return None

    def on_book(self, book: BookSnapshot) -> Signal | None:
        return None


class StrategyRegistry:
    """Isolated runtime container for registering, toggling, and dispatching strategies."""

    def __init__(self) -> None:
        self._strategies: dict[str, Strategy] = {}
        self._enabled: set[str] = set()
        self.candle_counts: dict[str, tuple[int, int, int]] = {}
        self.dispatch_errors: deque[tuple[str, str, str]] = deque(maxlen=500)

    def register(self, strategy: Strategy, *, enabled: bool = True) -> None:
        sid = strategy.strategy_id
        if sid in self._strategies:
            raise ValueError(f"Strategy already registered: {sid}")
        self._strategies[sid] = strategy
        if enabled:
            self._enabled.add(sid)

    def unregister(self, strategy_id: str) -> None:
        self.candle_counts.pop(strategy_id, None)
        self._strategies.pop(strategy_id, None)
        self._enabled.discard(strategy_id)

    def set_enabled(self, strategy_id: str, enabled: bool) -> None:
        if strategy_id not in self._strategies:
            raise KeyError(f"Unknown strategy: {strategy_id}")
        if enabled:
            self._enabled.add(strategy_id)
        else:
            self._enabled.discard(strategy_id)

    def list_ids(self, *, only_enabled: bool = False) -> list[str]:
        if only_enabled:
            return sorted(self._enabled)
        return sorted(self._strategies.keys())

    def get(self, strategy_id: str) -> Strategy | None:
        return self._strategies.get(strategy_id)

    def dispatch_tick(self, tick: Tick) -> list[Signal]:
        signals: list[Signal] = []
        for sid in sorted(self._enabled):
            try:
                sig = self._strategies[sid].on_tick(tick)
            except Exception as exc:
                logger.exception("Strategy %s failed in on_tick", sid)
                self.dispatch_errors.append((sid, "on_tick", str(exc)))
                continue
            if sig is not None:
                signals.append(sig)
        return signals

    def warm_candle(self, candle: Candle, snapshot: Tick | None = None) -> None:
        for sid in sorted(self._enabled):
            strategy = self._strategies[sid]
            try:
                warm = getattr(strategy, "warm_candle", None)
                if warm:
                    warm(candle, snapshot)
                else:
                    strategy.on_candle(candle)
            except Exception as exc:
                logger.exception("Strategy %s failed in warm_candle", sid)
                self.dispatch_errors.append((sid, "warm_candle", str(exc)))

    def dispatch_candle(self, candle: Candle) -> list[Signal]:
        signals: list[Signal] = []
        for sid in sorted(self._enabled):
            try:
                strategy = self._strategies[sid]
                sig = strategy.on_candle(candle)
                if (candle.instrument_key == getattr(strategy, "perp_key", None)
                        and candle.timeframe_sec == getattr(strategy, "timeframe_sec", None)):
                    bars, emitted, _ = self.candle_counts.get(sid, (0, 0, 0))
                    self.candle_counts[sid] = (bars + 1, emitted + int(sig is not None), candle.ts_ms)
            except Exception as exc:
                logger.exception("Strategy %s failed in on_candle", sid)
                self.dispatch_errors.append((sid, "on_candle", str(exc)))
                continue
            if sig is not None:
                signals.append(sig)
        return signals

    def dispatch_book(self, book: BookSnapshot) -> list[Signal]:
        signals: list[Signal] = []
        for sid in sorted(self._enabled):
            try:
                sig = self._strategies[sid].on_book(book)
            except Exception as exc:
                logger.exception("Strategy %s failed in on_book", sid)
                self.dispatch_errors.append((sid, "on_book", str(exc)))
                continue
            if sig is not None:
                signals.append(sig)
        return signals
