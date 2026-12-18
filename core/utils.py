"""Layer 1: Canonical utilities (tick rounding, atomic writes, locks, dotenv)."""

from __future__ import annotations

import fcntl
import math
import os
import re
import tempfile
from pathlib import Path
from typing import IO, Any

from config import DEFAULT_FUTURES_MIN_MARGIN_PCT

_DOTENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def to_finite_float(val: Any, default: float = 0.0) -> float:
    """Convert value to a finite float, rejecting booleans, NaN, and Inf."""
    if isinstance(val, bool):
        return default
    try:
        out = float(val)
        return out if math.isfinite(out) else default
    except (TypeError, ValueError, OverflowError):
        return default


def to_finite_int(val: Any, default: int = 0) -> int:
    """Convert value to an int via finite float, rejecting booleans, NaN, and Inf."""
    if isinstance(val, bool):
        return default
    try:
        out = float(val)
        if not math.isfinite(out):
            return default
        return int(out)
    except (TypeError, ValueError, OverflowError):
        return default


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


def atomic_write_bytes(target: Path, content: bytes) -> None:
    """Atomically write raw bytes to target using a same-directory temp file + os.replace."""
    target = Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.", suffix=".tmp")
    tmp_path = Path(tmp_name)
    fd_owned = True
    try:
        handle = os.fdopen(fd, "wb")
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


def atomic_write_text(target: Path, content: str, encoding: str = "utf-8") -> None:
    """Atomically write text to target using a same-directory temp file + os.replace."""
    atomic_write_bytes(target, content.encode(encoding))


def atomic_replace_via_temp(target: Path, writer: Any) -> None:
    """Create a same-directory temp file, invoke writer(tmp_path), and atomically replace target."""
    target = Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=str(target.parent), prefix=f".{target.name}.", suffix=".tmp")
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        writer(tmp_path)
        os.replace(tmp_path, target)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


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
