"""Layer 2: Delta Exchange India product & ATM options resolver with offline fallback.

Resolves the 11-instrument perpetual futures basket (BTC, ETH, SOL, XRP, DOGE, ZEC, LTC, AAVE, XAUT, SLVON, CRUDE)
plus active nearest-expiry ATM options (CE/PE) on options-enabled underlyings (BTC, ETH, XAUT).
"""

from __future__ import annotations

import json
import logging
import math
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from config import (
    DELTA_REST_BASE_URL,
    OPTIONS_ENABLED_UNDERLYINGS,
    SUPPORTED_UNDERLYINGS,
)
from core.models import ContractSpec
from core.utils import atomic_write_text

logger = logging.getLogger(__name__)
MAX_REST_RESPONSE_BYTES = 16 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class UnderlyingProfile:
    underlying: str
    perp_symbol: str
    spot_index_symbol: str
    group: str  # "CRYPTO" | "RWA_METALS"
    contract_value: float
    tick_size: float
    maker_fee_rate: float
    taker_fee_rate: float
    options_enabled: bool
    option_strike_step: float
    fallback_ref_price: float


# Delta Exchange India fee schedule (Nov-Dec 2026):
# - Crypto Perpetuals: 0.02% maker / 0.05% taker
# - Gold & Silver (XAUTUSD, SLVONUSD): 0.01% maker / 0.01% taker (promotional)
# - RWA Tokens excl. Gold/Silver (OILUSD): 0.02% maker / 0.02% taker (promotional)
# - Options (BTC, ETH, XAUT): 0.01% maker / 0.01% taker, capped at 3.5% of option premium
# Note: 18% GST applies on trading fees in PaperBroker.
UNDERLYING_PROFILES: dict[str, UnderlyingProfile] = {
    "BTC": UnderlyingProfile(
        underlying="BTC",
        perp_symbol="BTCUSD",
        spot_index_symbol=".DEBTCUSD",
        group="CRYPTO",
        contract_value=0.001,
        tick_size=0.5,
        maker_fee_rate=0.0002,
        taker_fee_rate=0.0005,
        options_enabled=True,
        option_strike_step=200.0,
        fallback_ref_price=48_000.0,
    ),
    "ETH": UnderlyingProfile(
        underlying="ETH",
        perp_symbol="ETHUSD",
        spot_index_symbol=".DEETHUSD",
        group="CRYPTO",
        contract_value=0.01,
        tick_size=0.05,
        maker_fee_rate=0.0002,
        taker_fee_rate=0.0005,
        options_enabled=True,
        option_strike_step=20.0,
        fallback_ref_price=1_460.0,
    ),
    "SOL": UnderlyingProfile(
        underlying="SOL",
        perp_symbol="SOLUSD",
        spot_index_symbol=".DESOLUSD",
        group="CRYPTO",
        contract_value=1.0,
        tick_size=0.01,
        maker_fee_rate=0.0002,
        taker_fee_rate=0.0005,
        options_enabled=False,
        option_strike_step=0.0,
        fallback_ref_price=58.0,
    ),
    "XRP": UnderlyingProfile(
        underlying="XRP",
        perp_symbol="XRPUSD",
        spot_index_symbol=".DEXRPUSD",
        group="CRYPTO",
        contract_value=1.0,
        tick_size=0.0001,
        maker_fee_rate=0.0002,
        taker_fee_rate=0.0005,
        options_enabled=False,
        option_strike_step=0.0,
        fallback_ref_price=0.78,
    ),
    "DOGE": UnderlyingProfile(
        underlying="DOGE",
        perp_symbol="DOGEUSD",
        spot_index_symbol=".DEDOGEUSD",
        group="CRYPTO",
        contract_value=100.0,
        tick_size=0.00001,
        maker_fee_rate=0.0002,
        taker_fee_rate=0.0005,
        options_enabled=False,
        option_strike_step=0.0,
        fallback_ref_price=0.048,
    ),
    "ZEC": UnderlyingProfile(
        underlying="ZEC",
        perp_symbol="ZECUSD",
        spot_index_symbol=".DEZECUSD",
        group="CRYPTO",
        contract_value=0.1,
        tick_size=0.01,
        maker_fee_rate=0.0002,
        taker_fee_rate=0.0005,
        options_enabled=False,
        option_strike_step=0.0,
        fallback_ref_price=746.0,
    ),
    "LTC": UnderlyingProfile(
        underlying="LTC",
        perp_symbol="LTCUSD",
        spot_index_symbol=".DELTCUSD",
        group="CRYPTO",
        contract_value=0.1,
        tick_size=0.01,
        maker_fee_rate=0.0002,
        taker_fee_rate=0.0005,
        options_enabled=False,
        option_strike_step=0.0,
        fallback_ref_price=39.0,
    ),
    "AAVE": UnderlyingProfile(
        underlying="AAVE",
        perp_symbol="AAVEUSD",
        spot_index_symbol=".DEAAVEUSD",
        group="CRYPTO",
        contract_value=1.0,
        tick_size=0.001,
        maker_fee_rate=0.0002,
        taker_fee_rate=0.0005,
        options_enabled=False,
        option_strike_step=0.0,
        fallback_ref_price=88.0,
    ),
    "XAUT": UnderlyingProfile(
        underlying="XAUT",
        perp_symbol="XAUTUSD",
        spot_index_symbol=".DEXAUTUSD",
        group="RWA_METALS",
        contract_value=0.001,
        tick_size=0.1,
        maker_fee_rate=0.0001,
        taker_fee_rate=0.0001,
        options_enabled=True,
        option_strike_step=10.0,
        fallback_ref_price=3_710.0,
    ),
    "SLVON": UnderlyingProfile(
        underlying="SLVON",
        perp_symbol="SLVONUSD",
        spot_index_symbol=".DESLVONUSD",
        group="RWA_METALS",
        contract_value=0.1,
        tick_size=0.01,
        maker_fee_rate=0.0001,
        taker_fee_rate=0.0001,
        options_enabled=False,
        option_strike_step=0.0,
        fallback_ref_price=39.6,
    ),
    "CRUDE": UnderlyingProfile(
        underlying="CRUDE",
        perp_symbol="OILUSD",
        spot_index_symbol=".DEOILUSD",
        group="RWA_METALS",
        contract_value=0.1,
        tick_size=0.01,
        maker_fee_rate=0.0002,
        taker_fee_rate=0.0002,
        options_enabled=False,
        option_strike_step=0.0,
        fallback_ref_price=129.0,
    ),
}

# Alias symbols Delta Exchange India may list for RWA commodities/metals
PERP_SYMBOL_ALIASES: dict[str, tuple[str, ...]] = {
    "XAUT": ("XAUTUSD", "PAXGUSD", "XAUUSD"),
    "SLVON": ("SLVONUSD", "XAGUSD", "SLVUSD"),
    "CRUDE": ("OILUSD", "CRUDEUSD", "USOILUSD", "WTIUSD", "CLUSD"),
}


def nearest_atm_strike(spot_price: float, step: float) -> float:
    if step <= 0.0:
        return round(spot_price, 2)
    return round(spot_price / step) * step


def _parse_float(value: Any, default: float) -> float:
    if isinstance(value, bool):
        return default
    try:
        out = float(value)
        return out if math.isfinite(out) else default
    except (TypeError, ValueError):
        return default


def _parse_int(value: Any, default: int) -> int:
    if isinstance(value, bool):
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


class DeltaProductResolver:
    """Resolves Delta Exchange India perpetuals and ATM options via /v2/products."""

    def __init__(
        self,
        rest_base_url: str = DELTA_REST_BASE_URL,
        cache_dir: Path | None = None,
        timeout_sec: float = 10.0,
    ) -> None:
        self.rest_base_url = rest_base_url.rstrip("/")
        self.cache_dir = Path(cache_dir) if cache_dir is not None else None
        self.timeout_sec = float(timeout_sec)
        self._products_by_symbol: dict[str, dict[str, Any]] = {}
        self._specs_by_key: dict[str, ContractSpec] = {}
        self._options_by_underlying: dict[str, list[ContractSpec]] = {}

    def _fetch_json(self, url: str) -> dict[str, Any]:
        parsed = urllib.parse.urlsplit(url)
        if parsed.scheme.lower() != "https" or not parsed.netloc:
            raise ValueError(f"Delta REST URL must use https:// scheme, got {url!r}")
        req = urllib.request.Request(
            url,
            headers={"Accept": "application/json", "User-Agent": "CryptoDeskV2/1.0"},
        )
        with urllib.request.urlopen(req, timeout=self.timeout_sec) as resp:
            raw = resp.read(MAX_REST_RESPONSE_BYTES + 1)
        if len(raw) > MAX_REST_RESPONSE_BYTES:
            raise ValueError(f"Delta REST response exceeded {MAX_REST_RESPONSE_BYTES} bytes")
        payload = json.loads(raw.decode("utf-8"))
        return payload if isinstance(payload, dict) else {}

    def fetch_products(self) -> list[dict[str, Any]]:
        """Read exchange status without mutating the active contract registry."""
        url = f"{self.rest_base_url}/v2/products?states=live"
        payload = self._fetch_json(url)
        rows = payload.get("result") or []
        return rows if isinstance(rows, list) else []

    def refresh_from_api(self) -> int:
        rows = self.fetch_products()
        if not rows:
            return 0
        self.ingest_products(rows)
        if self.cache_dir is not None:
            self.cache_dir.mkdir(parents=True, exist_ok=True)
            cache_file = self.cache_dir / "delta_products.json"
            atomic_write_text(cache_file, json.dumps(rows))
        return len(rows)

    def load_from_cache(self) -> int:
        """Load previously cached /v2/products if present."""
        if self.cache_dir is None:
            return 0
        cache_file = self.cache_dir / "delta_products.json"
        if not cache_file.is_file():
            return 0
        rows = json.loads(cache_file.read_text(encoding="utf-8"))
        if not isinstance(rows, list):
            return 0
        self.ingest_products(rows)
        return len(rows)

    def fetch_live_tickers(self, symbols: set[str] | None = None) -> dict[str, dict[str, Any]]:
        """Fetch live /v2/tickers snapshot keyed by uppercase trading symbol."""
        url = f"{self.rest_base_url}/v2/tickers"
        payload = self._fetch_json(url)
        rows = payload.get("result") or []
        if not isinstance(rows, list):
            return {}
        wanted = {s.upper() for s in symbols} if symbols else None
        out: dict[str, dict[str, Any]] = {}
        for row in rows:
            if not isinstance(row, dict):
                continue
            sym = str(row.get("symbol") or "").upper().strip()
            if not sym:
                continue
            if wanted is not None and sym not in wanted:
                continue
            out[sym] = row
        return out

    def fetch_history_candles(
        self,
        symbol: str,
        *,
        resolution: str = "5m",
        lookback_sec: int = 14_400,
    ) -> list[dict[str, Any]]:
        """Fetch recent OHLCV candles from Delta /v2/history/candles sorted ascending by time."""
        end_sec = int(time.time())
        start_sec = end_sec - max(300, int(lookback_sec))
        qs = urllib.parse.urlencode(
            {
                "resolution": str(resolution),
                "symbol": str(symbol).upper().strip(),
                "start": start_sec,
                "end": end_sec,
            }
        )
        url = f"{self.rest_base_url}/v2/history/candles?{qs}"
        payload = self._fetch_json(url)
        rows = payload.get("result") or []
        if not isinstance(rows, list):
            return []
        valid = [r for r in rows if isinstance(r, dict) and r.get("time") is not None]
        valid.sort(key=lambda r: int(r["time"]))
        return valid

    def ingest_products(self, rows: list[dict[str, Any]]) -> None:
        """Index raw Delta /v2/products records into ContractSpecs."""
        self._products_by_symbol.clear()
        self._specs_by_key.clear()
        self._options_by_underlying.clear()

        for row in rows:
            if not isinstance(row, dict):
                continue
            sym = str(row.get("symbol") or "").upper().strip()
            if not sym:
                continue
            self._products_by_symbol[sym] = row
            ctype = str(row.get("contract_type") or "").lower()
            underlying_raw = str(
                (row.get("underlying_asset") or {}).get("symbol")
                if isinstance(row.get("underlying_asset"), dict)
                else row.get("underlying_asset_symbol") or ""
            ).upper()
            if ctype in {"call_options", "put_options"} and underlying_raw in OPTIONS_ENABLED_UNDERLYINGS:
                opt_type = "CE" if ctype == "call_options" else "PE"
                raw_ps = row.get("product_specs")
                ps: dict[str, Any] = raw_ps if isinstance(raw_ps, dict) else {}
                spec = ContractSpec(
                    instrument_key=f"DELTA_OPT:{sym}",
                    exchange="DELTA_INDIA",
                    underlying=underlying_raw,
                    trading_symbol=sym,
                    instrument_type="OPTIONS",
                    product_id=_parse_int(row.get("id"), 0),
                    option_type=opt_type,
                    strike=_parse_float(row.get("strike_price"), 0.0),
                    expiry_iso=str(row.get("settlement_time") or "").strip(),
                    lot_size=1,
                    contract_value=_parse_float(
                        row.get("contract_value"),
                        UNDERLYING_PROFILES[underlying_raw].contract_value,
                    ),
                    tick_size=_parse_float(row.get("tick_size"), 0.1),
                    maker_fee_rate=_parse_float(row.get("maker_commission_rate"), 0.0001),
                    taker_fee_rate=_parse_float(row.get("taker_commission_rate"), 0.0001),
                    premium_commission_rate=_parse_float(ps.get("premium_commission_rate"), 0.035),
                    funding_interval_sec=_parse_int(ps.get("rate_exchange_interval"), 28_800),
                    price_band_pct=_parse_float(row.get("price_band"), 0.0),
                    impact_size=_parse_int(row.get("impact_size"), 0),
                    position_size_limit=_parse_int(row.get("position_size_limit"), 0),
                    initial_margin_pct=_parse_float(row.get("initial_margin"), 0.0) / 100.0,
                    maintenance_margin_pct=_parse_float(row.get("maintenance_margin"), 0.0) / 100.0,
                    trading_status=str(row.get("trading_status") or "operational").lower().strip(),
                    only_reduce_only=bool(ps.get("only_reduce_only_orders_allowed", False)),
                )
                self._specs_by_key[spec.instrument_key] = spec
                self._options_by_underlying.setdefault(underlying_raw, []).append(spec)

        for underlying in SUPPORTED_UNDERLYINGS:
            spec = self.resolve_perpetual(underlying)
            self._specs_by_key[spec.instrument_key] = spec

    def resolve_perpetual(self, underlying: str) -> ContractSpec:
        """Resolve canonical perpetual futures ContractSpec for an underlying."""
        u = underlying.upper().strip()
        profile = UNDERLYING_PROFILES[u]
        candidates = PERP_SYMBOL_ALIASES.get(u, (profile.perp_symbol,))
        matched: dict[str, Any] | None = None
        matched_sym = profile.perp_symbol
        for cand in candidates:
            if cand in self._products_by_symbol:
                matched = self._products_by_symbol[cand]
                matched_sym = cand
                break

        if matched is not None:
            raw_ps = matched.get("product_specs")
            ps: dict[str, Any] = raw_ps if isinstance(raw_ps, dict) else {}
            spec = ContractSpec(
                instrument_key=f"DELTA_PERP:{matched_sym}",
                exchange="DELTA_INDIA",
                underlying=u,
                trading_symbol=matched_sym,
                instrument_type="FUTURES",
                product_id=_parse_int(matched.get("id"), 0),
                lot_size=1,
                contract_value=_parse_float(matched.get("contract_value"), profile.contract_value),
                tick_size=_parse_float(matched.get("tick_size"), profile.tick_size),
                maker_fee_rate=_parse_float(matched.get("maker_commission_rate"), profile.maker_fee_rate),
                taker_fee_rate=_parse_float(matched.get("taker_commission_rate"), profile.taker_fee_rate),
                premium_commission_rate=_parse_float(ps.get("premium_commission_rate"), 0.035),
                funding_interval_sec=_parse_int(ps.get("rate_exchange_interval"), 28_800),
                price_band_pct=_parse_float(matched.get("price_band"), 0.0),
                impact_size=_parse_int(matched.get("impact_size"), 0),
                position_size_limit=_parse_int(matched.get("position_size_limit"), 0),
                initial_margin_pct=_parse_float(matched.get("initial_margin"), 0.0) / 100.0,
                maintenance_margin_pct=_parse_float(matched.get("maintenance_margin"), 0.0) / 100.0,
                trading_status=str(matched.get("trading_status") or "operational").lower().strip(),
                only_reduce_only=bool(ps.get("only_reduce_only_orders_allowed", False)),
            )
            self._specs_by_key[spec.instrument_key] = spec
            return spec

        spec = ContractSpec(
            instrument_key=f"DELTA_PERP:{profile.perp_symbol}",
            exchange="DELTA_INDIA",
            underlying=u,
            trading_symbol=profile.perp_symbol,
            instrument_type="FUTURES",
            product_id=0,
            lot_size=1,
            contract_value=profile.contract_value,
            tick_size=profile.tick_size,
            maker_fee_rate=profile.maker_fee_rate,
            taker_fee_rate=profile.taker_fee_rate,
        )
        self._specs_by_key[spec.instrument_key] = spec
        return spec

    def resolve_atm_option(
        self,
        underlying: str,
        option_type: str,
        spot_price: float | None = None,
        strike_offset_steps: int = 0,
        min_dte_hours: float = 2.0,
    ) -> ContractSpec:
        """Resolve nearest-expiry ATM/OTM option ContractSpec for BTC, ETH, or XAUT.

        Skips contracts within `min_dte_hours` of settlement (`12:00 UTC`) to avoid terminal
        final-hour 0DTE theta collapse and seamlessly roll to the next daily expiry.
        """
        u = underlying.upper().strip()
        if u not in OPTIONS_ENABLED_UNDERLYINGS:
            raise ValueError(f"Options not enabled on Delta Exchange India for {u}")
        opt = option_type.upper().strip()
        if opt not in {"CE", "PE"}:
            raise ValueError(f"Invalid option_type '{option_type}'")
        profile = UNDERLYING_PROFILES[u]
        ref_spot = float(spot_price) if spot_price and spot_price > 0 else profile.fallback_ref_price
        target_strike = (
            ref_spot + (strike_offset_steps * profile.option_strike_step)
            if (self._options_by_underlying.get(u) and strike_offset_steps == 0)
            else nearest_atm_strike(ref_spot, profile.option_strike_step)
            + (strike_offset_steps * profile.option_strike_step)
        )

        candidates = [c for c in self._options_by_underlying.get(u, []) if c.option_type == opt and c.strike > 0]
        if candidates:
            now_utc_dt = datetime.now(UTC)
            cutoff_dt = now_utc_dt + timedelta(hours=max(0.0, float(min_dte_hours)))
            today_iso = now_utc_dt.date().isoformat()

            def _parse_exp_dt(spec: ContractSpec) -> datetime | None:
                raw_row = self._products_by_symbol.get(spec.trading_symbol) or {}
                raw_st = str(raw_row.get("settlement_time") or spec.expiry_iso or "").strip()
                if not raw_st:
                    return None
                iso = raw_st if ("T" in raw_st or ":" in raw_st) else f"{raw_st}T12:00:00Z"
                try:
                    dt = datetime.fromisoformat(iso.replace("Z", "+00:00"))
                    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt
                except ValueError:
                    return None

            def _has_dte_room(spec: ContractSpec) -> bool:
                exp_dt = _parse_exp_dt(spec)
                if exp_dt is not None:
                    return exp_dt >= cutoff_dt
                return not spec.expiry_iso or spec.expiry_iso >= today_iso

            future = [c for c in candidates if _has_dte_room(c)]
            if not future:
                future = [
                    c
                    for c in candidates
                    if (lambda dt: dt >= now_utc_dt if dt else (not c.expiry_iso or c.expiry_iso >= today_iso))(
                        _parse_exp_dt(c)
                    )
                ]
            pool = future or candidates
            min_expiry = min(c.expiry_iso for c in pool if c.expiry_iso) if any(c.expiry_iso for c in pool) else ""
            nearest = [c for c in pool if c.expiry_iso == min_expiry] if min_expiry else pool
            best = min(nearest, key=lambda c: abs(c.strike - target_strike))
            self._specs_by_key[best.instrument_key] = best
            return best

        # Deterministic offline fallback contract (e.g. C-BTC-95000-121226)
        next_day = (datetime.now(UTC) + timedelta(days=1)).date()
        exp_code = next_day.strftime("%d%m%y")
        prefix = "C" if opt == "CE" else "P"
        strike_str = str(int(round(target_strike)))
        sym = f"{prefix}-{u}-{strike_str}-{exp_code}"
        spec = ContractSpec(
            instrument_key=f"DELTA_OPT:{sym}",
            exchange="DELTA_INDIA",
            underlying=u,
            trading_symbol=sym,
            instrument_type="OPTIONS",
            product_id=0,
            option_type=opt,
            strike=float(target_strike),
            expiry_iso=f"{next_day.isoformat()}T12:00:00Z",
            lot_size=1,
            contract_value=profile.contract_value,
            tick_size=max(0.1, profile.tick_size),
            maker_fee_rate=0.0001,
            taker_fee_rate=0.0001,
        )
        self._specs_by_key[spec.instrument_key] = spec
        return spec

    def all_perpetuals(self) -> dict[str, ContractSpec]:
        return {u: self.resolve_perpetual(u) for u in SUPPORTED_UNDERLYINGS}

    def get_spec(self, instrument_key: str) -> ContractSpec | None:
        return self._specs_by_key.get(instrument_key)

    def all_specs(self) -> dict[str, ContractSpec]:
        if not self._specs_by_key:
            for spec in self.all_perpetuals().values():
                self._specs_by_key[spec.instrument_key] = spec
        return dict(self._specs_by_key)
