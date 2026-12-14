"""Layer 2: Capability-driven WebSocket subscription reconciler."""

from __future__ import annotations

import msgspec


class SubscriptionDiff(msgspec.Struct, frozen=True):
    """Exact subscribe/unsubscribe diff against currently active feed keys."""

    to_subscribe: tuple[str, ...] = ()
    to_unsubscribe: tuple[str, ...] = ()
    active: tuple[str, ...] = ()

    @property
    def has_changes(self) -> bool:
        return bool(self.to_subscribe or self.to_unsubscribe)


class SubscriptionReconciler:
    """Computes minimal WebSocket subscribe/unsubscribe diffs as cartridges come and go."""

    def __init__(self, *, pinned_keys: set[str] | None = None) -> None:
        self._pinned: set[str] = set(pinned_keys or ())
        self._active: set[str] = set()

    @property
    def active_keys(self) -> set[str]:
        return set(self._active)

    def pin(self, keys: set[str] | list[str] | tuple[str, ...]) -> None:
        """Pin core keys (e.g., spot indices, India VIX) so they are never unsubscribed."""
        self._pinned.update(k for k in keys if k)

    def reconcile(self, desired_keys: set[str]) -> SubscriptionDiff:
        """Diff `desired_keys | pinned` against active keys and update active state."""
        target = {k for k in desired_keys if k} | self._pinned
        to_sub = tuple(sorted(target - self._active))
        to_unsub = tuple(sorted(self._active - target))
        self._active = target
        return SubscriptionDiff(
            to_subscribe=to_sub,
            to_unsubscribe=to_unsub,
            active=tuple(sorted(self._active)),
        )
