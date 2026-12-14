"""Layer 1: 24/7 UTC + IST timezone and epoch-millisecond clock utilities."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30), name="IST")
FUNDING_HOURS_UTC: tuple[int, ...] = (0, 8, 16)


def now_utc() -> datetime:
    """Return the current timezone-aware UTC datetime."""
    return datetime.now(tz=UTC)


def now_ist() -> datetime:
    """Return the current timezone-aware IST datetime."""
    return datetime.now(tz=IST)


def now_ms() -> int:
    """Return current UTC epoch milliseconds."""
    return int(datetime.now(tz=UTC).timestamp() * 1000)


def to_epoch_ms(dt: datetime) -> int:
    """Convert a timezone-aware datetime to epoch milliseconds."""
    if dt.tzinfo is None:
        raise ValueError("Naive datetime is not allowed; attach UTC or IST tzinfo")
    return int(dt.timestamp() * 1000)


def from_epoch_ms(ts_ms: int) -> datetime:
    """Convert epoch milliseconds to a timezone-aware IST datetime."""
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=IST)


def from_epoch_ms_utc(ts_ms: int) -> datetime:
    """Convert epoch milliseconds to a timezone-aware UTC datetime."""
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC)


def utc_day_iso(dt: datetime | None = None) -> str:
    """Return the YYYY-MM-DD UTC trading day used for 24/7 daily P&L/SL rollover."""
    ref = dt.astimezone(UTC) if dt is not None else now_utc()
    return ref.date().isoformat()


def epoch_minute_floor(ts_ms: int, timeframe_sec: int) -> int:
    """Floor an epoch-ms timestamp to the start of its timeframe bucket."""
    bucket_ms = timeframe_sec * 1000
    return (ts_ms // bucket_ms) * bucket_ms


def is_funding_settlement_window(dt: datetime | None = None, *, window_min: int = 5) -> bool:
    """Return True within +/- window_min of an 8-hour UTC perpetual funding settlement."""
    ref = dt.astimezone(UTC) if dt is not None else now_utc()
    if ref.hour in FUNDING_HOURS_UTC and ref.minute < window_min:
        return True
    next_hr = (ref.hour + 1) % 24
    return next_hr in FUNDING_HOURS_UTC and ref.minute >= (60 - window_min)


def is_market_session_window(dt: datetime | None = None) -> bool:
    """Crypto and tokenized RWA perpetuals on Delta Exchange trade 24/7."""
    _ = dt
    return True


def is_live_market_hours(dt: datetime | None = None) -> bool:
    """Crypto and tokenized RWA perpetuals on Delta Exchange trade 24/7."""
    _ = dt
    return True
