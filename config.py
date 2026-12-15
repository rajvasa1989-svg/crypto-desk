"""Layer 0: Environment-backed configuration and Delta Exchange India endpoints.

24/7 Crypto + Metals/RWA desk (Port 8503), INR-settled, ₹50,000 shared rolling capital pool,
₹5,000 (10%) rolling daily max loss across all instruments and Futures/Options strategies.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

ROOT_DIR: Path = Path(__file__).resolve().parent

DELTA_REST_BASE_URL: str = "https://api.india.delta.exchange"
DELTA_WS_PUBLIC_URL: str = "wss://public-socket.india.delta.exchange"

# Canonical 11-instrument basket (8 Crypto Perpetuals + 3 Metals/Macro RWAs)
CRYPTO_UNDERLYINGS: tuple[str, ...] = ("BTC", "ETH", "SOL", "XRP", "DOGE", "ZEC", "LTC", "AAVE")
RWA_UNDERLYINGS: tuple[str, ...] = ("XAUT", "SLVON", "CRUDE")
SUPPORTED_UNDERLYINGS: tuple[str, ...] = CRYPTO_UNDERLYINGS + RWA_UNDERLYINGS
OPTIONS_ENABLED_UNDERLYINGS: tuple[str, ...] = ("BTC", "ETH", "XAUT")

UNDERLYING_GROUP: dict[str, str] = {
    **{u: "CRYPTO" for u in CRYPTO_UNDERLYINGS},
    **{u: "RWA_METALS" for u in RWA_UNDERLYINGS},
}

DEFAULT_DASHBOARD_HOST: str = "127.0.0.1"
DEFAULT_DASHBOARD_PORT: int = 8503
DEFAULT_CAPITAL_POOL: float = 50_000.0
DEFAULT_MAX_CAPITAL_UTIL_PCT: float = 0.95
DEFAULT_DAILY_LOSS_LIMIT_PCT: float = 0.10
DEFAULT_OPEN_RISK_PCT_OF_DAILY_SL: float = 0.80
DEFAULT_FUTURES_RISK_PCT: float = 0.020
DEFAULT_OPTIONS_RISK_PCT: float = 0.0075
DEFAULT_MAX_FUTURES_NOTIONAL_MULT: float = 1.5
DEFAULT_FUTURES_MIN_MARGIN_PCT: float = 0.05
DEFAULT_MAINTENANCE_MARGIN_PCT: float = 0.005
DEFAULT_USD_INR_RATE: float = 85.0


@dataclass(frozen=True, slots=True)
class Settings:
    """Environment-backed runtime settings with single-source defaults."""

    delta_api_key: str | None = None
    delta_api_secret: str | None = None
    delta_rest_url: str = DELTA_REST_BASE_URL
    delta_ws_url: str = DELTA_WS_PUBLIC_URL
    usd_inr_rate: float = DEFAULT_USD_INR_RATE
    data_dir: str | None = None
    cache_dir: str | None = None
    logs_dir: str | None = None
    dashboard_host: str | None = None
    dashboard_port: str | None = None
    log_level: str | None = None
    paper_capital_pool: float = DEFAULT_CAPITAL_POOL
    max_capital_util_pct: float = DEFAULT_MAX_CAPITAL_UTIL_PCT
    daily_loss_limit_pct: float = DEFAULT_DAILY_LOSS_LIMIT_PCT
    open_risk_pct_of_daily_sl: float = DEFAULT_OPEN_RISK_PCT_OF_DAILY_SL
    futures_risk_pct: float = DEFAULT_FUTURES_RISK_PCT
    options_risk_pct: float = DEFAULT_OPTIONS_RISK_PCT
    max_futures_notional_mult: float = DEFAULT_MAX_FUTURES_NOTIONAL_MULT
    futures_min_margin_pct: float = DEFAULT_FUTURES_MIN_MARGIN_PCT
    paper_allocation_trial: bool = False
    paper_lenient_mode: bool = False
    max_strategy_loss_streak: int = 2
    ml_veto_enabled: bool = True
    shadow_capital_pool: float = DEFAULT_CAPITAL_POOL
    use_thesis_arbitrator: bool = False
    use_staged_trade_manager: bool = False


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def load_dotenv_file(env_path: Path | None = None) -> None:
    """Load KEY=VALUE pairs from a local .env file without overriding existing env vars."""
    path = env_path or (ROOT_DIR / ".env")
    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def load_settings(env_path: Path | None = None) -> Settings:
    """Read runtime settings from environment variables."""
    load_dotenv_file(env_path)
    return Settings(
        delta_api_key=os.getenv("DELTA_API_KEY") or None,
        delta_api_secret=os.getenv("DELTA_API_SECRET") or None,
        delta_rest_url=os.getenv("DELTA_REST_URL") or DELTA_REST_BASE_URL,
        delta_ws_url=os.getenv("DELTA_WS_URL") or DELTA_WS_PUBLIC_URL,
        usd_inr_rate=_env_float("DELTA_USD_INR_RATE", DEFAULT_USD_INR_RATE),
        data_dir=os.getenv("CRYPTO_DATA_DIR") or None,
        cache_dir=os.getenv("CRYPTO_CACHE_DIR") or None,
        logs_dir=os.getenv("CRYPTO_LOGS_DIR") or None,
        dashboard_host=os.getenv("DASHBOARD_HOST") or None,
        dashboard_port=os.getenv("DASHBOARD_PORT") or None,
        log_level=os.getenv("LOG_LEVEL") or None,
        paper_capital_pool=_env_float("PAPER_CAPITAL_POOL", DEFAULT_CAPITAL_POOL),
        max_capital_util_pct=_env_float("MAX_CAPITAL_UTIL_PCT", DEFAULT_MAX_CAPITAL_UTIL_PCT),
        daily_loss_limit_pct=_env_float("DAILY_LOSS_LIMIT_PCT", DEFAULT_DAILY_LOSS_LIMIT_PCT),
        open_risk_pct_of_daily_sl=_env_float(
            "OPEN_RISK_PCT_OF_DAILY_SL", DEFAULT_OPEN_RISK_PCT_OF_DAILY_SL
        ),
        futures_risk_pct=_env_float("FUTURES_RISK_PCT", DEFAULT_FUTURES_RISK_PCT),
        options_risk_pct=_env_float("OPTIONS_RISK_PCT", DEFAULT_OPTIONS_RISK_PCT),
        max_futures_notional_mult=_env_float(
            "MAX_FUTURES_NOTIONAL_MULT", DEFAULT_MAX_FUTURES_NOTIONAL_MULT
        ),
        futures_min_margin_pct=_env_float(
            "FUTURES_MIN_MARGIN_PCT", DEFAULT_FUTURES_MIN_MARGIN_PCT
        ),
        paper_allocation_trial=_env_bool("PAPER_ALLOCATION_TRIAL", False),
        paper_lenient_mode=_env_bool("PAPER_LENIENT_MODE", False),
        max_strategy_loss_streak=_env_int("MAX_STRATEGY_LOSS_STREAK", 2),
        ml_veto_enabled=_env_bool("ML_VETO_ENABLED", True),
        shadow_capital_pool=_env_float("SHADOW_CAPITAL_POOL", DEFAULT_CAPITAL_POOL),
        use_thesis_arbitrator=_env_bool("USE_THESIS_ARBITRATOR", False),
        use_staged_trade_manager=_env_bool("USE_STAGED_TRADE_MANAGER", False),
    )
