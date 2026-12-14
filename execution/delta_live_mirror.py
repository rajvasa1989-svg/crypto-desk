"""Layer 4: Delta Exchange India Live Mirror (PAUSED by default).

Implements HMAC-SHA256 authenticated REST v2 signing for Delta Exchange India:
  - GET /v2/wallet/balances
  - POST /v2/orders
  - POST /v2/positions/close_all (post-Oct-2026 healthy-product close-all)
All mirror actions are logged to SQLite `delta_orders`.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import math
import time
import urllib.parse
import urllib.request
from typing import Any

from config import DEFAULT_CAPITAL_POOL, DEFAULT_USD_INR_RATE, DELTA_REST_BASE_URL
from core.clock import now_ms
from core.store import DeskStore

MAX_MIRROR_RESPONSE_BYTES: int = 8 * 1024 * 1024  # 8 MiB response ceiling
_VALID_HTTP_METHODS: frozenset[str] = frozenset({"GET", "POST", "PUT", "DELETE", "PATCH"})


def _finite_float(val: Any, default: float = 0.0) -> float:
    if isinstance(val, bool):
        return default
    try:
        out = float(val)
        return out if math.isfinite(out) else default
    except (TypeError, ValueError, OverflowError):
        return default


def sign_delta_request(
    *,
    secret: str,
    method: str,
    timestamp: str,
    path: str,
    query_string: str = "",
    payload: str = "",
) -> str:
    """Compute Delta Exchange India HMAC-SHA256 request signature with strict framing checks."""
    if not isinstance(secret, str) or not secret:
        raise ValueError("API secret must be a non-empty string")
    method_up = method.upper().strip()
    if method_up not in _VALID_HTTP_METHODS:
        raise ValueError(f"Unsupported HTTP method for Delta signing: {method!r}")
    if not timestamp or not timestamp.isascii() or not timestamp.isdigit():
        raise ValueError(f"Invalid Delta signing timestamp: {timestamp!r}")
    if not path.startswith("/") or any(c in path for c in "?#\r\n\t "):
        raise ValueError(f"Invalid Delta signing path: {path!r}")
    if query_string and (not query_string.startswith("?") or any(c in query_string for c in "#\r\n\t ")):
        raise ValueError(f"Invalid Delta signing query_string: {query_string!r}")
    prehash = f"{method_up}{timestamp}{path}{query_string}{payload}"
    return hmac.new(
        secret.encode("utf-8"),
        prehash.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


class DeltaLiveMirror:
    """Optional live-order mirror to Delta Exchange India. Starts PAUSED for safety."""

    def __init__(
        self,
        store: DeskStore,
        *,
        api_key: str | None = None,
        api_secret: str | None = None,
        rest_base_url: str = DELTA_REST_BASE_URL,
        paused: bool = True,
        max_scale_factor: float = 1.0,
        usd_inr_rate: float = DEFAULT_USD_INR_RATE,
    ) -> None:
        self.store = store
        self.api_key = api_key or ""
        self.api_secret = api_secret or ""
        self.rest_base_url = rest_base_url.rstrip("/")
        self.paused = bool(paused)
        self.max_scale_factor = _finite_float(max_scale_factor, 1.0)
        self.usd_inr_rate = _finite_float(usd_inr_rate, DEFAULT_USD_INR_RATE)
        self.last_wallet_inr: float = 0.0
        self.last_sync_ts_ms: int = 0
        self.last_error: str = ""
        self._product_leverage_cache: dict[int, int] = {}
        self._hydrate_last_wallet_sync()

    def _hydrate_last_wallet_sync(self) -> None:
        """Restore last-known-good wallet balance & FX rate from SQLite so restarts never flash ₹0."""
        try:
            rows = self.store.query(
                "SELECT payload_json, ts_ms FROM events WHERE topic = 'wallet_sync' ORDER BY ts_ms DESC LIMIT 1"
            )
            if not rows:
                return
            payload = json.loads(str(rows[0].get("payload_json") or "{}"))
            if not isinstance(payload, dict):
                return
            bal = _finite_float(payload.get("wallet_balance_inr"), 0.0)
            fx = _finite_float(payload.get("usd_inr_rate"), 0.0)
            if bal > 0.0:
                self.last_wallet_inr = round(bal, 2)
                self.last_sync_ts_ms = int(rows[0].get("ts_ms") or 0)
            if 50.0 <= fx <= 150.0:
                self.usd_inr_rate = round(fx, 4)
        except Exception:
            pass

    @property
    def configured(self) -> bool:
        return bool(self.api_key and self.api_secret)

    def set_paused(self, paused: bool) -> dict[str, Any]:
        if not paused and not self.configured:
            self.paused = True
            self.last_error = "DELTA_API_KEY and DELTA_API_SECRET required in .env to unpause"
            return self.status()
        self.paused = bool(paused)
        self.last_error = ""
        return self.status()

    def _signed_request(
        self,
        method: str,
        path: str,
        *,
        query_string: str = "",
        body: dict[str, Any] | None = None,
        timeout_sec: float = 10.0,
    ) -> dict[str, Any]:
        ts = str(int(time.time()))
        payload = json.dumps(body, separators=(",", ":")) if body is not None else ""
        sig = sign_delta_request(
            secret=self.api_secret,
            method=method,
            timestamp=ts,
            path=path,
            query_string=query_string,
            payload=payload,
        )
        url = f"{self.rest_base_url}{path}{query_string}"
        parsed = urllib.parse.urlparse(url)
        if parsed.scheme != "https" or not parsed.netloc:
            raise ValueError(f"Refusing signed Delta request to non-HTTPS URL: {url!r}")
        req = urllib.request.Request(
            url,
            data=payload.encode("utf-8") if payload else None,
            method=method.upper(),
            headers={
                "api-key": self.api_key,
                "timestamp": ts,
                "signature": sig,
                "Content-Type": "application/json",
                "User-Agent": "CryptoDeskV2/1.0",
            },
        )
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            raw = resp.read(MAX_MIRROR_RESPONSE_BYTES + 1)
        if len(raw) > MAX_MIRROR_RESPONSE_BYTES:
            raise ValueError("Delta REST response exceeded maximum size")
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("Expected JSON object from Delta REST API")
        return data

    def sync_wallet_balance(self) -> float:
        if not self.configured:
            return self.last_wallet_inr
        try:
            data = self._signed_request("GET", "/v2/wallet/balances")
            rows = data.get("result")
            if not isinstance(rows, list):
                raise ValueError("Malformed wallet balance payload")
            if not rows and self.last_wallet_inr > 0.0:
                self.last_error = "Delta returned empty wallet rows — holding last synced balance"
                return self.last_wallet_inr
            avail_total = 0.0
            equity_total = 0.0
            for row in rows:
                if not isinstance(row, dict):
                    continue
                sym = str(row.get("asset_symbol") or "").upper()
                avail = _finite_float(row.get("available_balance"), 0.0)
                bal = _finite_float(row.get("balance"), 0.0)
                if sym == "INR":
                    avail_total += avail
                    equity_total += bal
                elif sym in {"USD", "USDT"}:
                    avail_inr_raw = row.get("available_balance_inr")
                    bal_inr_raw = row.get("balance_inr")
                    avail_inr = _finite_float(avail_inr_raw, math.nan) if avail_inr_raw is not None else math.nan
                    bal_inr = _finite_float(bal_inr_raw, math.nan) if bal_inr_raw is not None else math.nan
                    if avail > 0.0 and math.isfinite(avail_inr):
                        implied = avail_inr / avail
                        if math.isfinite(implied) and 50.0 <= implied <= 150.0:
                            self.usd_inr_rate = round(implied, 4)
                    elif bal > 0.0 and math.isfinite(bal_inr):
                        implied = bal_inr / bal
                        if math.isfinite(implied) and 50.0 <= implied <= 150.0:
                            self.usd_inr_rate = round(implied, 4)
                    if math.isfinite(avail_inr):
                        avail_total += avail_inr
                    else:
                        avail_total += avail * self.usd_inr_rate
                    if math.isfinite(bal_inr):
                        equity_total += bal_inr
                    else:
                        equity_total += bal * self.usd_inr_rate
            total = avail_total if avail_total > 0.0 else equity_total
            if not math.isfinite(total) or total < 0.0:
                raise ValueError(f"Non-finite or negative wallet balance computed: {total!r}")
            self.last_wallet_inr = round(total, 2)
            self.last_sync_ts_ms = now_ms()
            self.last_error = ""
            try:
                self.store.execute(
                    "INSERT INTO events (topic, payload_json, ts_ms) VALUES (?, ?, ?)",
                    (
                        "wallet_sync",
                        json.dumps(
                            {
                                "wallet_balance_inr": self.last_wallet_inr,
                                "usd_inr_rate": self.usd_inr_rate,
                            }
                        ),
                        self.last_sync_ts_ms,
                    ),
                )
            except Exception:
                pass
        except Exception as exc:
            self.last_error = str(exc)
        return self.last_wallet_inr

    def _log_order(
        self,
        *,
        paper_ref_id: str,
        broker_order_id: str,
        instrument_key: str,
        underlying: str,
        instrument_type: str,
        strategy_id: str,
        side: str,
        qty: int,
        paper_qty: int,
        scale_factor: float,
        price: float,
        status: str,
        message: str,
    ) -> None:
        self.store.execute(
            """
            INSERT INTO delta_orders (
                paper_ref_id, broker_order_id, instrument_key, underlying, instrument_type,
                strategy_id, side, qty, paper_qty, scale_factor, price, status, message, ts_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                paper_ref_id,
                broker_order_id,
                instrument_key,
                underlying,
                instrument_type,
                strategy_id,
                side,
                qty,
                paper_qty,
                scale_factor,
                price,
                status,
                message,
                now_ms(),
            ),
        )

    def ensure_product_leverage(self, *, product_id: int, leverage: int) -> bool:
        """Set isolated order leverage on Delta Exchange India when target leverage changes."""
        if (
            self.paused
            or not self.configured
            or isinstance(product_id, bool)
            or isinstance(leverage, bool)
            or product_id <= 0
            or leverage < 1
        ):
            return False
        target = max(1, int(leverage))
        if self._product_leverage_cache.get(product_id) == target:
            return True
        try:
            self._signed_request(
                "POST",
                f"/v2/products/{product_id}/orders/leverage",
                body={"leverage": str(target)},
            )
            self._product_leverage_cache[product_id] = target
            return True
        except Exception as exc:
            self.last_error = f"leverage sync failed ({product_id} -> {target}x): {exc}"
            return False

    def mirror_order(
        self,
        *,
        paper_ref_id: str,
        product_id: int,
        instrument_key: str,
        underlying: str,
        instrument_type: str,
        strategy_id: str,
        side: str,
        paper_qty: int,
        price: float,
        paper_capital: float = DEFAULT_CAPITAL_POOL,
        target_leverage: int | None = None,
    ) -> dict[str, Any]:
        """Mirror a paper fill to Delta Exchange India when unpaused and configured."""
        if self.paused or not self.configured:
            status = "SKIPPED_PAUSED" if self.paused else "SKIPPED_NO_KEYS"
            return {"status": status, "broker_order_id": ""}

        side_up = str(side or "").upper().strip()
        if (
            isinstance(product_id, bool)
            or isinstance(paper_qty, bool)
            or isinstance(price, bool)
            or isinstance(paper_capital, bool)
            or isinstance(target_leverage, bool)
            or paper_qty <= 0
            or not math.isfinite(price)
            or price <= 0.0
            or not math.isfinite(paper_capital)
            or paper_capital <= 0.0
            or side_up not in {"BUY", "SELL"}
        ):
            self._log_order(
                paper_ref_id=paper_ref_id,
                broker_order_id="",
                instrument_key=instrument_key,
                underlying=underlying,
                instrument_type=instrument_type,
                strategy_id=strategy_id,
                side=side_up or str(side),
                qty=0,
                paper_qty=int(paper_qty) if isinstance(paper_qty, int) and not isinstance(paper_qty, bool) else 0,
                scale_factor=0.0,
                price=_finite_float(price, 0.0),
                status="REJECTED_INVALID_PARAMS",
                message="Invalid order parameters",
            )
            return {"status": "REJECTED_INVALID_PARAMS", "broker_order_id": ""}

        if not math.isfinite(self.last_wallet_inr) or self.last_wallet_inr <= 0.0:
            self._log_order(
                paper_ref_id=paper_ref_id,
                broker_order_id="",
                instrument_key=instrument_key,
                underlying=underlying,
                instrument_type=instrument_type,
                strategy_id=strategy_id,
                side=side_up,
                qty=0,
                paper_qty=paper_qty,
                scale_factor=0.0,
                price=price,
                status="REJECTED_WALLET_UNSYNCED",
                message="Live wallet balance must be synced (>0 INR) before mirroring orders",
            )
            return {"status": "REJECTED_WALLET_UNSYNCED", "broker_order_id": ""}

        scale = max(0.0, min(self.max_scale_factor, self.last_wallet_inr / max(paper_capital, 1.0)))
        live_qty = max(1, int(round(paper_qty * scale)))
        if product_id <= 0:
            self._log_order(
                paper_ref_id=paper_ref_id,
                broker_order_id="",
                instrument_key=instrument_key,
                underlying=underlying,
                instrument_type=instrument_type,
                strategy_id=strategy_id,
                side=side_up,
                qty=live_qty,
                paper_qty=paper_qty,
                scale_factor=scale,
                price=price,
                status="REJECTED_NO_PRODUCT_ID",
                message="Delta product_id not resolved",
            )
            return {"status": "REJECTED_NO_PRODUCT_ID", "broker_order_id": ""}

        try:
            if instrument_type.upper() == "FUTURES" and target_leverage is not None and target_leverage >= 1:
                if not self.ensure_product_leverage(product_id=product_id, leverage=target_leverage):
                    self._log_order(
                        paper_ref_id=paper_ref_id,
                        broker_order_id="",
                        instrument_key=instrument_key,
                        underlying=underlying,
                        instrument_type=instrument_type,
                        strategy_id=strategy_id,
                        side=side_up,
                        qty=live_qty,
                        paper_qty=paper_qty,
                        scale_factor=scale,
                        price=price,
                        status="REJECTED_LEVERAGE_SYNC",
                        message=self.last_error or "Failed to sync isolated product leverage",
                    )
                    return {"status": "REJECTED_LEVERAGE_SYNC", "broker_order_id": ""}
            order_body: dict[str, Any] = {
                "product_id": product_id,
                "size": live_qty,
                "side": "buy" if side_up == "BUY" else "sell",
                "order_type": "market_order",
            }
            if paper_ref_id:
                order_body["client_order_id"] = str(paper_ref_id)[:32]
            res = self._signed_request(
                "POST",
                "/v2/orders",
                body=order_body,
            )
            order_id = str((res.get("result") or {}).get("id") or "")
            self._log_order(
                paper_ref_id=paper_ref_id,
                broker_order_id=order_id,
                instrument_key=instrument_key,
                underlying=underlying,
                instrument_type=instrument_type,
                strategy_id=strategy_id,
                side=side_up,
                qty=live_qty,
                paper_qty=paper_qty,
                scale_factor=scale,
                price=price,
                status="SUBMITTED",
                message="OK",
            )
            return {"status": "SUBMITTED", "broker_order_id": order_id}
        except Exception as exc:
            self.last_error = str(exc)
            self._log_order(
                paper_ref_id=paper_ref_id,
                broker_order_id="",
                instrument_key=instrument_key,
                underlying=underlying,
                instrument_type=instrument_type,
                strategy_id=strategy_id,
                side=side_up,
                qty=live_qty,
                paper_qty=paper_qty,
                scale_factor=scale,
                price=price,
                status="ERROR",
                message=str(exc),
            )
            return {"status": "ERROR", "broker_order_id": "", "error": str(exc)}

    def close_all_positions(self) -> dict[str, Any]:
        """Call Delta Exchange India POST /v2/positions/close_all when live and unpaused."""
        if self.paused:
            return {"status": "SKIPPED_PAUSED"}
        if not self.configured:
            return {"status": "SKIPPED_NO_KEYS"}
        try:
            res = self._signed_request("POST", "/v2/positions/close_all", body={"close_all_portfolio": True})
            return {"status": "CLOSED_ALL", "result": res}
        except Exception as exc:
            self.last_error = str(exc)
            return {"status": "ERROR", "error": str(exc)}

    def status(self) -> dict[str, Any]:
        recent = self.store.query("SELECT * FROM delta_orders ORDER BY id DESC LIMIT 20")
        return {
            "paused": self.paused,
            "configured": self.configured,
            "wallet_balance_inr": self.last_wallet_inr,
            "last_sync_ts_ms": self.last_sync_ts_ms,
            "last_error": self.last_error,
            "recent_orders": recent,
        }
