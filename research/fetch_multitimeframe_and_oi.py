#!/usr/bin/env python3
"""
Fetch multi-timeframe (5m & 15m) OHLCV for the 8 liquid Delta Exchange India perpetuals
+ capture a timestamped live Option Chain OI & Quote snapshot for OI-unwind tracking.
"""
import asyncio
import time
from pathlib import Path
import aiohttp
import pandas as pd

BASE_URL = "https://api.india.delta.exchange"
OUT_DIR = Path("/Users/raj/Desktop/Crypto/research")
CORE8 = ["BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD", "DOGEUSD", "LTCUSD", "ZECUSD", "AAVEUSD"]


async def fetch_candles_range(session: aiohttp.ClientSession, symbol: str, resolution: str, start_ts: int, end_ts: int):
    step_sec = {"5m": 300, "15m": 900, "1h": 3600}[resolution]
    chunk_bars = 1900
    chunk_sec = step_sec * chunk_bars
    rows = []
    cur = start_ts
    while cur < end_ts:
        nxt = min(cur + chunk_sec, end_ts)
        url = f"{BASE_URL}/v2/history/candles"
        params = {"resolution": resolution, "symbol": symbol, "start": cur, "end": nxt}
        for attempt in range(3):
            try:
                async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=20)) as resp:
                    if resp.status == 429:
                        await asyncio.sleep(1.5 * (attempt + 1))
                        continue
                    data = await resp.json()
                    res = data.get("result") or []
                    for r in res:
                        rows.append({
                            "ts": int(r["time"]),
                            "open": float(r["open"]),
                            "high": float(r["high"]),
                            "low": float(r["low"]),
                            "close": float(r["close"]),
                            "volume": float(r.get("volume", 0.0)),
                            "symbol": symbol,
                        })
                    break
            except Exception:
                await asyncio.sleep(1.0 * (attempt + 1))
        cur = nxt + step_sec
        await asyncio.sleep(0.06)
    return rows


async def fetch_live_option_chain(session: aiohttp.ClientSession):
    now_ts = int(time.time())
    all_rows = []
    for ctype in ("call_options", "put_options"):
        url = f"{BASE_URL}/v2/tickers"
        params = {"contract_types": ctype}
        async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=20)) as resp:
            data = await resp.json()
            for r in data.get("result") or []:
                q = r.get("quotes") or {}
                g = r.get("greeks") or {}
                bid = float(q.get("best_bid") or 0.0)
                ask = float(q.get("best_ask") or 0.0)
                mid = (bid + ask) / 2.0 if (bid > 0 and ask > 0) else float(r.get("mark_price") or 0.0)
                spread_pct = ((ask - bid) / mid * 100.0) if (bid > 0 and ask > 0 and mid > 0) else 999.0
                all_rows.append({
                    "snapshot_ts": now_ts,
                    "symbol": r.get("symbol"),
                    "underlying": r.get("underlying_asset_symbol"),
                    "contract_type": ctype,
                    "strike": float(r.get("strike_price") or 0.0),
                    "spot_price": float(r.get("spot_price") or 0.0),
                    "mark_price": float(r.get("mark_price") or 0.0),
                    "best_bid": bid,
                    "best_ask": ask,
                    "bid_size": float(q.get("bid_size") or 0.0),
                    "ask_size": float(q.get("ask_size") or 0.0),
                    "spread_pct": spread_pct,
                    "oi": float(r.get("oi") or 0.0),
                    "oi_value_usd": float(r.get("oi_value_usd") or 0.0),
                    "volume": float(r.get("volume") or 0.0),
                    "turnover_usd": float(r.get("turnover_usd") or 0.0),
                    "mark_iv": float(q.get("mark_iv") or 0.0),
                    "delta": float(g.get("delta") or 0.0),
                    "gamma": float(g.get("gamma") or 0.0),
                    "theta": float(g.get("theta") or 0.0),
                    "vega": float(g.get("vega") or 0.0),
                })
    return all_rows


async def main():
    t0 = time.time()
    now_ts = int(time.time())
    start_15m = now_ts - 90 * 86400   # 90 days of 15m (~8,640 bars/coin)
    start_5m = now_ts - 21 * 86400    # 21 days of 5m (~6,048 bars/coin)

    connector = aiohttp.TCPConnector(limit=12)
    async with aiohttp.ClientSession(connector=connector) as session:
        # 15m fetch
        tasks_15m = [fetch_candles_range(session, sym, "15m", start_15m, now_ts) for sym in CORE8]
        res_15m = await asyncio.gather(*tasks_15m)
        rows_15m = [row for sub in res_15m for row in sub]
        df_15m = pd.DataFrame(rows_15m).drop_duplicates(subset=["symbol", "ts"]).sort_values(["symbol", "ts"])
        df_15m.to_parquet(OUT_DIR / "delta_core8_15m.parquet", index=False)

        # 5m fetch
        tasks_5m = [fetch_candles_range(session, sym, "5m", start_5m, now_ts) for sym in CORE8]
        res_5m = await asyncio.gather(*tasks_5m)
        rows_5m = [row for sub in res_5m for row in sub]
        df_5m = pd.DataFrame(rows_5m).drop_duplicates(subset=["symbol", "ts"]).sort_values(["symbol", "ts"])
        df_5m.to_parquet(OUT_DIR / "delta_core8_5m.parquet", index=False)

        # Live Option Chain OI snapshot (append to persistent timeseries)
        opt_rows = await fetch_live_option_chain(session)
        df_opt = pd.DataFrame(opt_rows)
        ts_path = OUT_DIR / "delta_option_oi_timeseries.parquet"
        if ts_path.exists():
            old = pd.read_parquet(ts_path)
            df_opt = pd.concat([old, df_opt], ignore_index=True)
        df_opt.to_parquet(ts_path, index=False)

    print(f"Done in {time.time() - t0:.1f}s")
    print(f"15m bars: {len(df_15m):,} across {df_15m['symbol'].nunique()} coins")
    print(f" 5m bars: {len(df_5m):,} across {df_5m['symbol'].nunique()} coins")
    print(f"Option OI snapshot rows: {len(opt_rows):,} (total timeseries: {len(df_opt):,})")


if __name__ == "__main__":
    asyncio.run(main())
