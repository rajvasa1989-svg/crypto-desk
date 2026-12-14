"""Layer 1: Lightweight, fault-isolated typed in-process Event Bus."""

from __future__ import annotations

import inspect
from collections import defaultdict
from collections.abc import Callable
from typing import Any

import msgspec


class EventTopic:
    """Canonical event topics emitted across engine layers."""

    TICK = "TICK"
    CANDLE = "CANDLE"
    BOOK = "BOOK"
    SIGNAL = "SIGNAL"
    RISK_DECISION = "RISK_DECISION"
    POSITION_OPENED = "POSITION_OPENED"
    POSITION_CLOSED = "POSITION_CLOSED"
    PLUGIN_RECONCILED = "PLUGIN_RECONCILED"
    SUBSCRIPTION_DIFF = "SUBSCRIPTION_DIFF"
    DRIFT_ALERT = "DRIFT_ALERT"
    SEBI_GUARD = "SEBI_GUARD"


class BusEvent(msgspec.Struct, frozen=True):
    """Immutable envelope published onto EventBus."""

    topic: str
    payload: Any
    ts_ms: int = 0


EventHandler = Callable[[BusEvent], Any]


class EventBus:
    """Zero-dependency typed pub/sub bus with strict handler fault isolation."""

    def __init__(self) -> None:
        self._subscribers: dict[str, list[EventHandler]] = defaultdict(list)
        self._counts: dict[str, int] = defaultdict(int)
        self.handler_errors: list[tuple[str, str]] = []

    def subscribe(self, topic: str, handler: EventHandler) -> Callable[[], None]:
        """Register a handler for `topic` (or '*' for all topics); returns an unsubscribe fn."""
        self._subscribers[topic].append(handler)

        def _unsubscribe() -> None:
            handlers = self._subscribers.get(topic)
            if handlers and handler in handlers:
                handlers.remove(handler)

        return _unsubscribe

    def publish(self, topic: str, payload: Any, *, ts_ms: int = 0) -> int:
        """Publish an event to matching subscribers; returns count of successful deliveries."""
        event = BusEvent(topic=topic, payload=payload, ts_ms=ts_ms)
        self._counts[topic] += 1
        delivered = 0
        targets = [*self._subscribers.get(topic, ()), *self._subscribers.get("*", ())]
        for handler in targets:
            try:
                handler(event)
                delivered += 1
            except Exception as exc:
                self.handler_errors.append((topic, str(exc)))
        return delivered

    async def publish_async(self, topic: str, payload: Any) -> int:
        """Async publish delivering raw `payload` to async or sync subscribers."""
        self._counts[topic] += 1
        delivered = 0
        targets = [*self._subscribers.get(topic, ()), *self._subscribers.get("*", ())]
        for handler in targets:
            try:
                res = handler(payload)
                if inspect.isawaitable(res):
                    await res
                delivered += 1
            except Exception as exc:
                self.handler_errors.append((topic, str(exc)))
        return delivered

    def published_count(self, topic: str | None = None) -> int:
        if topic is None:
            return sum(self._counts.values())
        return self._counts.get(topic, 0)
