"""Layer 1: Canonical utilities (tick rounding, atomic writes, Numba depth sweep, logging)."""

from __future__ import annotations

import fcntl
import json
import logging
import math
import os
import re
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import IO

import numpy as np
from numba import njit

from config import DEFAULT_FUTURES_MIN_MARGIN_PCT

_DOTENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def compute_isolated_margin_pct(
    *,
    instrument_type: str = "FUTURES",
    sl_pct: float = 0.0,
    initial_margin_pct: float = 0.0,
    maintenance_margin_pct: float = 0.0,
    min_margin_pct: float = DEFAULT_FUTURES_MIN_MARGIN_PCT,
    sl_safety_mult: float = 2.0,
) -> float:
    """Compute effective isolated initial margin fraction for Futures (1.0 for Options).

    Enforces:
      1. Desk max-leverage ceiling (`min_margin_pct`, e.g. 0.05 = 20x).
      2. Exchange minimum initial margin (`initial_margin_pct` from Delta /v2/products).
      3. Stop-loss liquidation buffer (`sl_pct * sl_safety_mult + maintenance_margin_pct`)
         so isolated liquidation stays safely beyond the stop-loss.
    """
    if str(instrument_type or "FUTURES").upper() == "OPTIONS":
        return 1.0
    floor_pct = max(0.01, float(min_margin_pct or DEFAULT_FUTURES_MIN_MARGIN_PCT))
    exch_pct = max(0.0, float(initial_margin_pct or 0.0))
    maint_pct = max(0.0, float(maintenance_margin_pct or 0.0))
    sl = max(0.0, float(sl_pct or 0.0))
    sl_safe_pct = (sl * max(1.0, float(sl_safety_mult)) + maint_pct) if sl > 0.0 else 0.0
    return min(1.0, max(floor_pct, exch_pct, sl_safe_pct))


def round_tick(price: float, tick_size: float) -> float:
    """Round a finite price to the nearest positive finite exchange tick_size."""
    if isinstance(price, bool) or isinstance(tick_size, bool):
        raise ValueError("price and tick_size must be numeric, not bool")
    if not math.isfinite(price):
        raise ValueError("price must be finite")
    if not math.isfinite(tick_size) or tick_size <= 0.0:
        raise ValueError("tick_size must be finite and positive")
    return round(round(price / tick_size) * tick_size, 10)


def atomic_write_text(target: Path, content: str, encoding: str = "utf-8") -> None:
    """Atomically write text to target using a same-directory temp file + os.replace."""
    target = Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.", suffix=".tmp")
    tmp_path = Path(tmp_name)
    fd_owned = True
    try:
        handle = os.fdopen(fd, "w", encoding=encoding)
        fd_owned = False
        with handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target)
    except BaseException:
        if fd_owned:
            try:
                os.close(fd)
            except OSError:
                pass
        tmp_path.unlink(missing_ok=True)
        raise


@njit(cache=False)
def numba_sweep_depth(
    prices: np.ndarray,
    qtys: np.ndarray,
    target_qty: int,
) -> tuple[float, int]:
    """Simulate sweeping an order book side for target_qty; returns (vwap, filled_qty)."""
    if target_qty <= 0 or len(prices) == 0:
        return 0.0, 0
    remaining = target_qty
    filled = 0
    notional = 0.0
    n = min(len(prices), len(qtys))
    for i in range(n):
        avail = int(qtys[i])
        if avail <= 0:
            continue
        take = avail if avail < remaining else remaining
        notional += float(prices[i]) * take
        filled += take
        remaining -= take
        if remaining <= 0:
            break
    if filled == 0:
        return 0.0, 0
    return notional / filled, filled


class _JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)


def acquire_exclusive_lock(lock_path: Path, *, record_pid: bool = False) -> IO[str]:
    """Acquire a non-blocking exclusive fcntl lock on `lock_path` and optionally record PID."""
    path = Path(lock_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = path.open("a+", encoding="utf-8")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        handle.close()
        raise RuntimeError(f"Another instance already holds {path}") from exc
    if record_pid:
        handle.seek(0)
        handle.truncate()
        handle.write(f"{os.getpid()}\n")
        handle.flush()
    return handle


def setup_logger(name: str, level: str | None = None) -> logging.Logger:
    """Create or retrieve a structured JSON logger."""
    logger = logging.getLogger(name)
    resolved = getattr(logging, (level or "INFO").upper(), logging.INFO)
    logger.setLevel(resolved)
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(_JsonLogFormatter())
        logger.addHandler(handler)
        logger.propagate = False
    return logger


def upsert_dotenv_key(env_path: Path, key: str, value: str) -> None:
    """Atomically update or append KEY=VALUE in a .env file with injection guards."""
    if not isinstance(key, str) or not _DOTENV_KEY_RE.fullmatch(key):
        raise ValueError(f"Invalid .env key: {key!r}")
    if not isinstance(value, str) or any(ch in value for ch in ("\n", "\r", "\x00")):
        raise ValueError("Invalid .env value: control/newline characters are not permitted")
    lines = env_path.read_text(encoding="utf-8").splitlines() if env_path.is_file() else []
    key_pattern = re.compile(rf"^\s*{re.escape(key)}\s*=")
    replaced = False
    out_lines: list[str] = []
    for line in lines:
        if key_pattern.match(line):
            out_lines.append(f"{key}={value}")
            replaced = True
        else:
            out_lines.append(line)
    if not replaced:
        out_lines.append(f"{key}={value}")
    atomic_write_text(env_path, "\n".join(out_lines) + "\n")
