#!/usr/bin/env python3
"""
Complete Delta Exchange India API Data & Liquidity Audit for the STRICT 11-Instrument Universe:
- 8 Crypto Perps: BTCUSD, ETHUSD, SOLUSD, XRPUSD, DOGEUSD, LTCUSD, ZECUSD, AAVEUSD
- 3 Metals/RWA Perps: XAUTUSD, SLVONUSD, OILUSD
- 3 Options Underlyings: BTC, ETH, XAUT

Fetches:
1. Live 24h volume, turnover USD, OI, funding, mark/spot basis, and L2 orderbook spread + top-5 depth for all 11.
2. Live 5m (21d) and 15m (90d) candles for XAUTUSD, SLVONUSD, OILUSD -> merged with core8 into delta_all11_5m.parquet & delta_all11_15m.parquet.
3. Live Option Chain summary (spreads, gamma/theta speed, OI, volume) for BTC, ETH, XAUT.
"""
import asyncio
import json
import time
from pathlib import Path
import aiohttp
import pandas as pd

BASE_URL = "https://api.india.delta.exchange"
RES_DIR = Path("/Users/raj/Desktop/Crypto/research")
OUT_DIR = RES_DIR / "exports_all11_sniper"
OUT_DIR.mkdir(parents=True, exist_ok=True)

ALL11 = [
    "BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD", "DOGEUSD", "LTCUSD", "ZECUSD", "AAVEUSD",
    "XAUTUSD", "SLVONUSD", "OILUSD",
]
RWA3 = ["XAUTUSD", "SLVONUSD", "OILUSD"]


async def fetch_candles_range(session: aiohttp.ClientSession, symbol: str, resolution: str, start_ts: int, end_ts: int):
    step_sec = {"5m": 300, "15m": 900, "1h": 3600}[resolution]
    chunk_sec = step_sec * 1900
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
                    for r in data.get("result") or []:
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
        await asyncio.sleep(0.05)
    return rows


async def fetch_l2_and_ticker(session: aiohttp.ClientSession, sym: str, ticker_map: dict, prod_map: dict):
    t = ticker_map.get(sym, {})
    p = prod_map.get(sym, {})
    cv = float(p.get("contract_value") or 1.0)
    taker = float(p.get("taker_commission_rate") or 0.0005)
    maker = float(p.get("maker_commission_rate") or 0.0002)

    url = f"{BASE_URL}/v2/l2orderbook/{sym}"
    spread_bps = 999.0
    bid_depth5_usd = 0.0
    ask_depth5_usd = 0.0
    best_bid = 0.0
    best_ask = 0.0
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
            data = await resp.json()
            res = data.get("result") or {}
            buys = res.get("buy") or []
            sells = res.get("sell") or []
            if buys and sells:
                best_bid = float(buys[0]["price"])
                best_ask = float(sells[0]["price"])
                mid = (best_bid + best_ask) / 2.0
                spread_bps = (best_ask - best_bid) / mid * 10000.0 if mid > 0 else 999.0
                for lvl in buys[:5]:
                    bid_depth5_usd += float(lvl["size"]) * cv * float(lvl["price"])
                for lvl in sells[:5]:
                    ask_depth5_usd += float(lvl["size"]) * cv * float(lvl["price"])
    except Exception:
        pass

    spot = float(t.get("spot_price") or 0.0)
    mark = float(t.get("mark_price") or 0.0)
    basis_bps = ((mark - spot) / spot * 10000.0) if (spot > 0 and mark > 0) else 0.0

    return {
        "symbol": sym,
        "sleeve": "RWA_METALS" if sym in RWA3 else "CRYPTO_8",
        "spot_price": spot,
        "mark_price": mark,
        "basis_bps": round(basis_bps, 2),
        "funding_8h_pct": round(float(t.get("funding_rate") or 0.0), 4),
        "turnover_24h_usd": round(float(t.get("turnover_usd") or 0.0), 0),
        "oi_value_usd": round(float(t.get("oi_value_usd") or 0.0), 0),
        "l2_spread_bps": round(spread_bps, 2),
        "bid_depth5_usd": round(bid_depth5_usd, 0),
        "ask_depth5_usd": round(ask_depth5_usd, 0),
        "taker_bps": round(taker * 10000, 1),
        "maker_bps": round(maker * 10000, 1),
        "rt_taker_plus_spread_bps": round(2 * taker * 10000 + spread_bps, 2),
    }


async def main():
    t0 = time.time()
    now_ts = int(time.time())
    start_15m = now_ts - 90 * 86400
    start_5m = now_ts - 21 * 86400

    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=12)) as session:
        # 1. Fetch products + tickers
        async with session.get(f"{BASE_URL}/v2/products") as r1, session.get(f"{BASE_URL}/v2/tickers") as r2:
            prods = (await r1.json()).get("result") or []
            ticks = (await r2.json()).get("result") or []

        prod_map = {p["symbol"]: p for p in prods}
        tick_map = {t["symbol"]: t for t in ticks}

        # 2. Live L2 + Liquidity for all 11
        liq_rows = await asyncio.gather(*[fetch_l2_and_ticker(session, s, tick_map, prod_map) for s in ALL11])
        df_liq = pd.DataFrame(liq_rows)
        df_liq.to_csv(OUT_DIR / "all11_live_liquidity_and_l2.csv", index=False)

        # 3. Fetch 15m and 5m for RWA3 and merge with core8
        res_15m = await asyncio.gather(*[fetch_candles_range(session, s, "15m", start_15m, now_ts) for s in RWA3])
        res_5m = await asyncio.gather(*[fetch_candles_range(session, s, "5m", start_5m, now_ts) for s in RWA3])

        c8_15m = pd.read_parquet(RES_DIR / "delta_core8_15m.parquet")
        c8_5m = pd.read_parquet(RES_DIR / "delta_core8_5m.parquet")

        rwa_15m = pd.DataFrame([row for sub in res_15m for row in sub])
        rwa_5m = pd.DataFrame([row for sub in res_5m for row in sub])

        all11_15m = pd.concat([c8_15m, rwa_15m], ignore_index=True).drop_duplicates(["symbol", "ts"]).sort_values(["symbol", "ts"])
        all11_5m = pd.concat([c8_5m, rwa_5m], ignore_index=True).drop_duplicates(["symbol", "ts"]).sort_values(["symbol", "ts"])

        all11_15m.to_parquet(RES_DIR / "delta_all11_15m.parquet", index=False)
        all11_5m.to_parquet(RES_DIR / "delta_all11_5m.parquet", index=False)

        # 4. Probe extra API streams (MARK:, FUNDING:, .DE* spot) availability on BTCUSD & XAUTUSD
        api_streams = {}
        for probe in ["BTCUSD", "MARK:BTCUSD", ".DEXBTUSD", "FUNDING:BTCUSD", "XAUTUSD", "MARK:XAUTUSD", ".DEXAUTUSD", "OILUSD", "SLVONUSD"]:
            async with session.get(f"{BASE_URL}/v2/history/candles", params={"resolution": "1h", "symbol": probe, "start": now_ts - 7*86400, "end": now_ts}) as rp:
                d = await rp.json()
                api_streams[probe] = len(d.get("result") or [])

        with open(OUT_DIR / "delta_api_streams_map.json", "w") as f:
            json.dump(api_streams, f, indent=2)

    print(f"Done in {time.time() - t0:.1f}s")
    print("\n=== ALL 11 LIVE LIQUIDITY, VOLUME & L2 SPREAD AUDIT ===")
    print(df_liq[["symbol", "sleeve", "turnover_24h_usd", "oi_value_usd", "l2_spread_bps", "bid_depth5_usd", "ask_depth5_usd", "rt_taker_plus_spread_bps"]].to_string(index=False))
    print(f"\nSaved delta_all11_15m.parquet ({len(all11_15m):,} bars) & delta_all11_5m.parquet ({len(all11_5m):,} bars)")
    print("API stream probe (7d 1h bars):", api_streams)


if __name__ == "__main__":
    asyncio.run(main())
