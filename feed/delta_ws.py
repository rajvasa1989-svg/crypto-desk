"""Layer 2: Async Delta Exchange India WebSocket v2 market-data feed.

Uses supported Delta Exchange India public WebSocket v2 channels:
  - `ticker` (LTP, mark price, spot price, OI, Greeks/IV for options)
  - `ob_l2` (top-N L2 orderbook snapshots for realistic sweep slippage)
  - `all_trades` (live aggressive trade prints for MarketFlow; ignores `all_trades_snapshot` on reconnect)
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Callable
from typing import Any

import websockets

from config import DELTA_WS_PUBLIC_URL
from core.clock import now_ms
from core.event_bus import EventBus
from core.models import BookSnapshot, Tick
from core.utils import to_finite_float as _to_float
from core.utils import to_finite_int as _to_int

logger = logging.getLogger(__name__)


def expand_delta_frame(frame: dict[str, Any]) -> list[dict[str, Any]]:
    """Normalize public ticker batches, including multi-strike option chains."""
    if frame.get("type") != "ticker":
        return [frame]
    rows = []
    for item in frame.get("d") or []:
        if not isinstance(item, dict):
            continue

        def field(key: str, index: int, row: dict[str, Any] = item) -> Any:
            values = row.get(key)
            return values[index] if isinstance(values, list) and len(values) > index else None

        rows.append({
            "type": "v2/ticker", "symbol": item.get("s") or frame.get("sy"), "ts": frame.get("ts"),
            "close": field("ohlc", 3), "mark_price": item.get("m"), "spot_price": frame.get("sp"),
            "oi_contracts": field("oi", 0), "oi_change_usd_6h": field("oi", 1),
            "quotes": {
                "best_ask": field("q", 0), "best_bid": field("q", 2),
                "ask_iv": field("qiv", 0), "bid_iv": field("qiv", 1), "mark_iv": field("qiv", 2),
            },
            "greeks": {k: field("g", i) for i, k in enumerate(("delta", "gamma", "rho", "theta", "vega"))},
        })
    return rows


def parse_delta_message(
    msg: dict[str, Any],
    symbol_to_key: dict[str, str],
    *,
    funding_is_percent: bool = False,
) -> tuple[Tick | None, BookSnapshot | None]:
    """Pure parser converting a Delta WS v2 JSON payload into Tick and/or BookSnapshot."""
    msg_type = str(msg.get("type") or "").strip().lower()
    symbol = str(msg.get("symbol") or msg.get("sy") or "").upper().strip()
    if not symbol or symbol not in symbol_to_key:
        return None, None
    instrument_key = symbol_to_key[symbol]
    raw_ts = _to_int(msg.get("timestamp") or msg.get("ts") or msg.get("last_updated_at"))
    ts_ms = (
        int(raw_ts // 1000)
        if isinstance(raw_ts, int) and raw_ts > 10**14
        else (int(raw_ts) if isinstance(raw_ts, int) and raw_ts > 10**11 else now_ms())
    )

    if msg_type == "v2/ticker":
        raw_quotes = msg.get("quotes")
        quotes: dict[str, Any] = raw_quotes if isinstance(raw_quotes, dict) else {}
        raw_greeks = msg.get("greeks")
        greeks: dict[str, Any] = raw_greeks if isinstance(raw_greeks, dict) else {}
        ltp = _to_float(msg.get("close") or msg.get("last_price") or msg.get("mark_price"))
        if ltp <= 0.0:
            return None, None
        bid = _to_float(quotes.get("best_bid"))
        ask = _to_float(quotes.get("best_ask"))
        funding_raw = msg.get("funding_rate")
        mark_raw = msg.get("mark_price")
        spot_raw = msg.get("spot_price")
        funding_val = (_to_float(funding_raw) / 100.0) if (funding_raw is not None and funding_is_percent) else (
            _to_float(funding_raw) if funding_raw is not None else None
        )
        # FIX-37: Always use cumulative rolling volume; never mix per-trade size into BarBuilder.
        raw_vol = msg.get("volume") if msg.get("volume") is not None else 0
        raw_oi = msg.get("oi_contracts") if msg.get("oi_contracts") is not None else msg.get("oi")
        tick = Tick(
            instrument_key=instrument_key,
            ts_ms=ts_ms,
            ltp=ltp,
            volume=_to_int(raw_vol),
            oi=_to_int(raw_oi),
            bid=bid,
            ask=ask,
            funding_rate=funding_val,
            mark_price=_to_float(mark_raw) if mark_raw is not None else None,
            spot_price=_to_float(spot_raw) if spot_raw is not None else None,
            iv=_to_float(quotes.get("mark_iv")) if quotes.get("mark_iv") is not None else None,
            delta=_to_float(greeks.get("delta")) if greeks.get("delta") is not None else None,
            gamma=_to_float(greeks.get("gamma")) if greeks.get("gamma") is not None else None,
            theta=_to_float(greeks.get("theta")) if greeks.get("theta") is not None else None,
            vega=_to_float(greeks.get("vega")) if greeks.get("vega") is not None else None,
            mark_basis=_to_float(msg.get("mark_basis")) if msg.get("mark_basis") is not None else None,
            oi_change_6h_usd=(
                _to_float(msg.get("oi_change_usd_6h")) if msg.get("oi_change_usd_6h") is not None else None
            ),
            bid_iv=_to_float(quotes.get("bid_iv")) if quotes.get("bid_iv") is not None else None,
            ask_iv=_to_float(quotes.get("ask_iv")) if quotes.get("ask_iv") is not None else None,
        )
        return tick, None

    if msg_type in {"ob_l2", "l2_orderbook"}:
        buy_levels = msg.get("buy") or msg.get("bids") or msg.get("b") or []
        sell_levels = msg.get("sell") or msg.get("asks") or msg.get("a") or []
        bid_prices: list[float] = []
        bid_qtys: list[int] = []
        ask_prices: list[float] = []
        ask_qtys: list[int] = []
        for lvl in buy_levels[:15]:
            if isinstance(lvl, dict):
                p = _to_float(lvl.get("limit_price") or lvl.get("price"))
                q = _to_int(lvl.get("size") or lvl.get("qty"))
            elif isinstance(lvl, (list, tuple)) and len(lvl) >= 2:
                p = _to_float(lvl[0])
                q = _to_int(lvl[1])
            else:
                continue
            if p > 0.0 and q > 0:
                bid_prices.append(p)
                bid_qtys.append(q)
        for lvl in sell_levels[:15]:
            if isinstance(lvl, dict):
                p = _to_float(lvl.get("limit_price") or lvl.get("price"))
                q = _to_int(lvl.get("size") or lvl.get("qty"))
            elif isinstance(lvl, (list, tuple)) and len(lvl) >= 2:
                p = _to_float(lvl[0])
                q = _to_int(lvl[1])
            else:
                continue
            if p > 0.0 and q > 0:
                ask_prices.append(p)
                ask_qtys.append(q)
        book = BookSnapshot(
            instrument_key=instrument_key,
            ts_ms=ts_ms,
            bid_prices=tuple(bid_prices),
            bid_qtys=tuple(bid_qtys),
            ask_prices=tuple(ask_prices),
            ask_qtys=tuple(ask_qtys),
        )
        return None, book

    return None, None


def parse_delta_trade_print(
    msg: dict[str, Any],
    symbol_to_key: dict[str, str],
) -> dict[str, Any] | None:
    """Parse live Delta WS `all_trades` / `trades` prints while ignoring reconnect snapshots."""
    msg_type = str(msg.get("type") or "").strip().lower()
    if msg_type == "all_trades_snapshot" or msg_type not in {"all_trades", "trades"}:
        return None
    symbol = str(msg.get("symbol") or msg.get("sy") or "").upper().strip()
    if not symbol or symbol not in symbol_to_key:
        return None
    price = _to_float(msg.get("price") or msg.get("p"))
    size = _to_float(msg.get("size") or msg.get("s") or msg.get("qty"))
    if price <= 0.0 or size <= 0.0:
        return None
    buyer_role = str(msg.get("buyer_role") or "").strip().lower()
    seller_role = str(msg.get("seller_role") or "").strip().lower()
    raw_side = str(msg.get("side") or "").strip().upper()
    if buyer_role == "taker":
        side = "BUY"
    elif seller_role == "taker":
        side = "SELL"
    elif raw_side in {"BUY", "SELL"}:
        side = raw_side
    else:
        side = "BUY"
    raw_ts = _to_int(msg.get("timestamp") or msg.get("ts"))
    ts_ms = (
        int(raw_ts // 1000)
        if isinstance(raw_ts, int) and raw_ts > 10**14
        else (int(raw_ts) if isinstance(raw_ts, int) and raw_ts > 10**11 else now_ms())
    )
    return {
        "symbol": symbol,
        "instrument_key": symbol_to_key[symbol],
        "price": price,
        "size": size,
        "side": side,
        "ts_ms": ts_ms,
    }


class DeltaFeed:
    """Persistent 24/7 Delta Exchange India WebSocket v2 client publishing to EventBus."""

    def __init__(
        self,
        bus: EventBus,
        ws_url: str = DELTA_WS_PUBLIC_URL,
        on_status_change: Callable[[bool, str], None] | None = None,
        stall_timeout_sec: float = 45.0,
    ) -> None:
        self.bus = bus
        self.ws_url = ws_url
        self._on_status_change = on_status_change
        self._symbol_to_key: dict[str, str] = {}
        self._ws: Any = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._running = False
        self._connected = False
        self._last_msg_ts_ms = 0
        self._last_data_ts_ms = 0
        self._reconnect_count = 0
        self._stall_timeout_sec = max(5.0, float(stall_timeout_sec))
        self._stall_reconnects = 0
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self._clock_offset_ms: float | None = None
        self._offset_samples: list[int] = []
        self._stale_reject_streak: int = 0
        self._rejected_channels: set[str] = set()

    @property
    def connected(self) -> bool:
        return self._connected

    @property
    def last_msg_ts_ms(self) -> int:
        return self._last_msg_ts_ms

    @property
    def last_data_ts_ms(self) -> int:
        return self._last_data_ts_ms

    @property
    def reconnect_count(self) -> int:
        return self._reconnect_count

    @property
    def stall_reconnects(self) -> int:
        return self._stall_reconnects

    def _schedule_subscriptions(self, ws_ref: Any) -> None:
        if self._loop is None or self._loop.is_closed():
            return
        task = self._loop.create_task(self._send_subscriptions(ws_ref))
        self._bg_tasks.add(task)

        def _on_done(done_task: asyncio.Task[Any]) -> None:
            self._bg_tasks.discard(done_task)
            if done_task.cancelled():
                return
            exc = done_task.exception()
            if exc is not None:
                logger.warning("Delta WS resubscribe failed: %s", exc)

        task.add_done_callback(_on_done)

    def set_subscriptions(self, symbol_to_key: dict[str, str]) -> None:
        """Update active Delta trading_symbol -> instrument_key mapping and refresh open WS if needed."""
        new_map = {k.upper(): v for k, v in symbol_to_key.items()}
        changed = new_map != self._symbol_to_key
        self._symbol_to_key = new_map
        if changed and self._connected and self._ws is not None and self._loop is not None:
            try:
                ws_ref = self._ws
                self._loop.call_soon_threadsafe(self._schedule_subscriptions, ws_ref)
            except RuntimeError:
                pass

    def build_subscribe_payload(
        self,
        symbols: list[str],
        *,
        channels: tuple[str, ...] = ("ticker", "ob_l2", "all_trades"),
    ) -> dict[str, Any]:
        """Construct Delta WS v2 subscribe frame."""
        syms = sorted({s.upper() for s in symbols if s})[:100]
        return {
            "type": "subscribe",
            "payload": {
                "channels": [{"name": ch, "symbols": syms} for ch in channels],
            },
        }

    async def _send_subscriptions(self, ws: Any) -> None:
        if not self._symbol_to_key:
            return
        syms = sorted({s.upper() for s in self._symbol_to_key.keys() if s})
        if not syms:
            return
        # Send channels in separate chunked frames so Delta WS v2
        # never rejects an oversized/mixed channel array (e.g. "Invalid channel array").
        chunk_size = 15
        for ch in ("ticker", "ob_l2", "all_trades"):
            if ch in self._rejected_channels:
                continue
            for i in range(0, len(syms), chunk_size):
                batch = syms[i : i + chunk_size]
                await ws.send(json.dumps(self.build_subscribe_payload(batch, channels=(ch,))))

    async def _process_raw_frame(self, raw: str | bytes) -> bool:
        """Parse and publish a raw WS frame; return True iff valid fresh market data was published."""
        self._last_msg_ts_ms = now_ms()
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return False
        if not isinstance(data, dict):
            return False
        msg_type = str(data.get("type") or "").lower()
        if msg_type == "error":
            logger.warning("Delta WS error payload: %s", data)
            return False
        if msg_type == "subscriptions":
            for channel in data.get("channels") or []:
                if channel.get("error"):
                    ch_name = str(channel.get("name") or "").strip().lower()
                    if ch_name:
                        if ch_name not in self._rejected_channels:
                            self._rejected_channels.add(ch_name)
                            logger.warning(
                                "Delta rejected subscription channel '%s' (suppressing future retries): %s",
                                ch_name,
                                channel,
                            )
                    else:
                        logger.error("Delta rejected subscription: %s", channel)
            return False
        trade_print = parse_delta_trade_print(data, self._symbol_to_key)
        if trade_print is not None:
            self._last_data_ts_ms = max(self._last_data_ts_ms, int(trade_print["ts_ms"]))
            await self.bus.publish_async("trade_print", trade_print)
            return True
        published_valid = False
        for row in expand_delta_frame(data):
            if not (row.get("ts") or row.get("timestamp")):
                continue
            tick, book = parse_delta_message(row, self._symbol_to_key, funding_is_percent=True)
            if tick is not None and self._is_fresh_exchange_ts(tick.ts_ms):
                self._last_data_ts_ms = max(self._last_data_ts_ms, tick.ts_ms)
                await self.bus.publish_async("tick", tick)
                published_valid = True
            if book is not None and self._is_fresh_exchange_ts(book.ts_ms):
                await self.bus.publish_async("book", book)
                published_valid = True
        return published_valid

    def _is_fresh_exchange_ts(self, exch_ts_ms: int) -> bool:
        """Skew-tolerant freshness check with auto-recalibration so clock shifts never lock out ticks."""
        local_ms = now_ms()
        raw_diff = local_ms - int(exch_ts_ms)
        if self._clock_offset_ms is None:
            if -5_000 <= raw_diff < 15_000:
                self._clock_offset_ms = float(raw_diff)
                self._stale_reject_streak = 0
                return True
            # Track consistent clock skew (e.g., local clock >10s ahead/behind exchange, bounded to ±5 min)
            if abs(raw_diff) <= 300_000:
                self._offset_samples.append(raw_diff)
                if len(self._offset_samples) > 5:
                    self._offset_samples = self._offset_samples[-5:]
                if len(self._offset_samples) >= 3:
                    recent = self._offset_samples[-3:]
                    if (max(recent) - min(recent)) <= 3_000:
                        self._clock_offset_ms = float(sorted(recent)[1])
                        self._stale_reject_streak = 0
                        return True
            return False
        adj_age = raw_diff - int(self._clock_offset_ms)
        if -10_000 <= adj_age < 30_000:
            self._clock_offset_ms = 0.9 * self._clock_offset_ms + 0.1 * float(raw_diff)
            self._stale_reject_streak = 0
            return True
        # Auto-recalibrate if OS sleep/NTP/exchange clock shifted consistently
        if abs(raw_diff) <= 300_000:
            self._stale_reject_streak += 1
            self._offset_samples.append(raw_diff)
            if len(self._offset_samples) > 5:
                self._offset_samples = self._offset_samples[-5:]
            if self._stale_reject_streak >= 5:
                recent = self._offset_samples[-3:]
                if len(recent) >= 3 and (max(recent) - min(recent)) <= 5_000:
                    self._clock_offset_ms = float(sorted(recent)[1])
                    self._stale_reject_streak = 0
                    return True
        return False

    async def run(self) -> None:
        """Connect and stream 24/7 with exponential backoff reconnection and data-clock stall watchdog."""
        self._running = True
        self._loop = asyncio.get_running_loop()
        backoff = 1.0
        while self._running:
            try:
                async with websockets.connect(
                    self.ws_url,
                    ping_interval=30,
                    ping_timeout=30,
                    max_size=2**22,
                ) as ws:
                    self._ws = ws
                    self._connected = True
                    self._clock_offset_ms = None
                    self._offset_samples.clear()
                    self._stale_reject_streak = 0
                    backoff = 1.0
                    if self._on_status_change:
                        self._on_status_change(True, "connected")
                    await self._send_subscriptions(ws)
                    last_data_mono = time.monotonic()
                    raw_frames_seen = 0

                    async def _stall_watchdog(sock: Any) -> None:
                        while self._running and self._connected:
                            await asyncio.sleep(15.0)
                            if (time.monotonic() - last_data_mono) >= self._stall_timeout_sec:
                                self._stall_reconnects += 1
                                logger.warning(
                                    "Delta WS data-clock stalled for %.1fs (raw_frames=%d); forcing reconnect",
                                    time.monotonic() - last_data_mono,
                                    raw_frames_seen,
                                )
                                try:
                                    await sock.close()
                                except Exception:
                                    pass
                                return

                    watchdog_task = asyncio.create_task(_stall_watchdog(ws))
                    try:
                        async for raw in ws:
                            if not self._running:
                                break
                            raw_frames_seen += 1
                            if await self._process_raw_frame(raw):
                                last_data_mono = time.monotonic()
                    finally:
                        watchdog_task.cancel()
            except asyncio.CancelledError:
                self._running = False
                raise
            except Exception as exc:
                self._connected = False
                self._reconnect_count += 1
                logger.warning("Delta WS disconnected (%s); reconnecting in %.1fs", exc, backoff)
                if self._on_status_change:
                    self._on_status_change(False, str(exc))
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 30.0)
            finally:
                self._connected = False
                self._ws = None

    async def stop(self) -> None:
        self._running = False
        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception:
                pass
