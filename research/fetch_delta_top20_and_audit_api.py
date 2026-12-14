#!/usr/bin/env python3
"""
Audit ALL public Delta Exchange India v2 API endpoints and fetch full history
back to the oldest available date for 20 perpetual instruments (our 11 + top 9
most liquid live perpetuals by 24h volume/OI) + live options chain snapshot.
"""
import asyncio
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import aiohttp
import numpy as np
import pandas as pd

BASE_API = "https://api.india.delta.exchange/v2"
RESEARCH_DIR = Path("/Users/raj/Desktop/Crypto/research")
EXISTING_11_PQ = RESEARCH_DIR / "delta_all11_1h_full.parquet"
OUT_20_PQ = RESEARCH_DIR / "delta_top20_1h_full.parquet"
AUDIT_JSON = RESEARCH_DIR / "delta_api_audit.json"
OPTIONS_SNAP_PQ = RESEARCH_DIR / "delta_live_options_chain.parquet"

CORE_11 = {"BTC", "ETH", "SOL", "XRP", "DOGE", "ZEC", "LTC", "AAVE", "XAUT", "SLVON", "CRUDE"}
CORE_11_SYMS = {
    "BTC": "BTCUSD", "ETH": "ETHUSD", "SOL": "SOLUSD", "XRP": "XRPUSD",
    "DOGE": "DOGEUSD", "ZEC": "ZECUSD", "LTC": "LTCUSD", "AAVE": "AAVEUSD",
    "XAUT": "XAUTUSD", "SLVON": "SLVONUSD", "CRUDE": "OILUSD",
}
OLDEST_EPOCH_SEC = int(datetime(2020, 1, 1, tzinfo=timezone.utc).timestamp())


async def fetch_json(session: aiohttp.ClientSession, url: str, params=None):
    try:
        async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=20)) as r:
            if r.status != 200:
                return {"_http_status": r.status}
            return await r.json()
    except Exception as e:
        return {"_error": str(e)}


async def fetch_all_candles(session: aiohttp.ClientSession, sem: asyncio.Semaphore, symbol: str, resolution: str = "1h") -> pd.DataFrame:
    step_sec = 1800 * 3600  # 1800 1h bars per request
    end = int(time.time())
    rows_by_t = {}
    empty_streak = 0

    for _ in range(120):
        start = max(OLDEST_EPOCH_SEC, end - step_sec)
        if start >= end:
            break
        async with sem:
            res = await fetch_json(
                session,
                f"{BASE_API}/history/candles",
                params={"resolution": resolution, "symbol": symbol, "start": start, "end": end},
            )
        data = res.get("result") or [] if isinstance(res, dict) else []
        if not data:
            empty_streak += 1
            if empty_streak >= 2:
                break
            end = start - 1
            continue
        empty_streak = 0
        min_t = end
        for row in data:
            t = int(row["time"])
            rows_by_t[t] = row
            if t < min_t:
                min_t = t
        if min_t <= OLDEST_EPOCH_SEC or min_t >= end:
            break
        end = min_t - 1

    if not rows_by_t:
        return pd.DataFrame()
    df = pd.DataFrame([rows_by_t[t] for t in sorted(rows_by_t)])
    df["ts"] = pd.to_datetime(df["time"].astype(int), unit="s", utc=True)
    for col in ("open", "high", "low", "close", "volume"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df.set_index("ts").sort_index()


async def main():
    t0 = time.time()
    connector = aiohttp.TCPConnector(limit=12)
    async with aiohttp.ClientSession(connector=connector) as session:
        # 1. Audit ALL public endpoints
        prods_res, ticks_res, idx_res, assets_res, l2_res, trades_res = await asyncio.gather(
            fetch_json(session, f"{BASE_API}/products", {"states": "live"}),
            fetch_json(session, f"{BASE_API}/tickers"),
            fetch_json(session, f"{BASE_API}/indices"),
            fetch_json(session, f"{BASE_API}/assets"),
            fetch_json(session, f"{BASE_API}/l2orderbook/BTCUSD"),
            fetch_json(session, f"{BASE_API}/trades/BTCUSD"),
        )

        prods = prods_res.get("result") or []
        ticks = ticks_res.get("result") or []
        indices = idx_res.get("result") or []
        assets = assets_res.get("result") or []

        by_type = {}
        opt_underlyings = {}
        perp_meta = {}
        for p in prods:
            ct = str(p.get("contract_type", "unknown"))
            by_type[ct] = by_type.get(ct, 0) + 1
            sym = str(p.get("symbol", ""))
            u = str((p.get("underlying_asset") or {}).get("symbol", "")).upper()
            if ct in ("call_options", "put_options"):
                opt_underlyings[u] = opt_underlyings.get(u, 0) + 1
            elif ct == "perpetual_futures" and sym.endswith("USD"):
                sp = str((p.get("spot_index") or {}).get("symbol", f".DE{u}USD"))
                perp_meta[sym] = {
                    "underlying": u if sym != "OILUSD" else "CRUDE",
                    "symbol": sym,
                    "spot": sp,
                    "taker": float(p.get("taker_commission_rate") or 0.0005),
                    "maker": float(p.get("maker_commission_rate") or 0.0002),
                    "contract_value": float(p.get("contract_value") or 1.0),
                    "tick_size": float(p.get("tick_size") or 0.01),
                }

        # Rank perpetuals by 24h turnover_usd + oi_value_usd
        tick_by_sym = {str(t.get("symbol", "")): t for t in ticks}
        ranked_perps = []
        for sym, meta in perp_meta.items():
            tk = tick_by_sym.get(sym, {})
            turnover = float(tk.get("turnover_usd") or tk.get("volume") or 0.0)
            oi_usd = float(tk.get("oi_value_usd") or 0.0)
            ranked_perps.append({**meta, "turnover_usd": turnover, "oi_usd": oi_usd})
        ranked_perps.sort(key=lambda x: (x["turnover_usd"], x["oi_usd"]), reverse=True)

        # Save live options chain snapshot (with IV, Greeks, bid/ask, OI)
        opt_ticks = [t for t in ticks if str(t.get("contract_type", "")) in ("call_options", "put_options")]
        if opt_ticks:
            pd.json_normalize(opt_ticks).to_parquet(OPTIONS_SNAP_PQ, compression="zstd", index=False)

        # Check if historical option candles exist for a sample live BTC option
        sample_opt_sym = opt_ticks[0]["symbol"] if opt_ticks else None
        opt_candle_bars = 0
        if sample_opt_sym:
            opt_c_res = await fetch_json(
                session, f"{BASE_API}/history/candles",
                {"resolution": "1h", "symbol": f"MARK:{sample_opt_sym}", "start": int(time.time()) - 86400 * 7, "end": int(time.time())},
            )
            opt_candle_bars = len(opt_c_res.get("result") or [])

        # Pick our 11 + top 9 additional perpetuals = 20 instruments
        selected_syms = list(CORE_11_SYMS.values())
        for p in ranked_perps:
            if len(selected_syms) >= 20:
                break
            if p["symbol"] not in selected_syms:
                selected_syms.append(p["symbol"])

        new_syms = [s for s in selected_syms if s not in set(CORE_11_SYMS.values())]
        audit = {
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "endpoints_verified": {
                "/v2/products": len(prods),
                "/v2/tickers": len(ticks),
                "/v2/indices": len(indices),
                "/v2/assets": len(assets),
                "/v2/l2orderbook/BTCUSD": {
                    "buy_levels": len((l2_res.get("result") or {}).get("buy", [])),
                    "sell_levels": len((l2_res.get("result") or {}).get("sell", [])),
                },
                "/v2/trades/BTCUSD": len(trades_res.get("result") or []),
                "option_mark_candles_sample": {"symbol": sample_opt_sym, "bars_7d": opt_candle_bars},
            },
            "products_by_contract_type": by_type,
            "live_option_underlyings": opt_underlyings,
            "total_live_usd_perps": len(perp_meta),
            "selected_20_perps": [perp_meta[s] for s in selected_syms if s in perp_meta],
            "new_9_perps": new_syms,
        }
        AUDIT_JSON.write_text(json.dumps(audit, indent=2))
        print(f"API Audit complete: {len(prods)} live products | {by_type}")
        print(f"Live Option Underlyings: {opt_underlyings}")
        print(f"Selected 20 Perpetuals (11 existing + 9 new): {selected_syms}")
        print(f"Fetching full 1h history (OHLCV + MARK + SPOT + FUNDING + OI) for 9 new coins: {new_syms}")

        # 2. Load existing 11 from local parquet and fetch ONLY the 9 new instruments concurrently
        existing_df = pd.read_parquet(EXISTING_11_PQ)
        existing_df["ts"] = pd.to_datetime(existing_df["ts"], utc=True)

        sem = asyncio.Semaphore(8)
        frames = [existing_df]
        for sym in new_syms:
            meta = perp_meta[sym]
            u = meta["underlying"]
            spot_sym = meta["spot"]
            px, mk, sp, fn, oi = await asyncio.gather(
                fetch_all_candles(session, sem, sym, "1h"),
                fetch_all_candles(session, sem, f"MARK:{sym}", "1h"),
                fetch_all_candles(session, sem, spot_sym, "1h"),
                fetch_all_candles(session, sem, f"FUNDING:{sym}", "1h"),
                fetch_all_candles(session, sem, f"OI:{sym}", "1h"),
            )
            if px.empty:
                print(f"  SKIP {u} ({sym}): empty OHLCV")
                continue
            df = px[["open", "high", "low", "close", "volume"]].copy()
            df["is_flat"] = 0.0
            df["mark_close"] = mk["close"].reindex(df.index, method="ffill") if not mk.empty else df["close"]
            df["spot_close"] = sp["close"].reindex(df.index, method="ffill") if not sp.empty else df["mark_close"]
            df["funding_8h"] = (fn["close"].reindex(df.index, method="ffill") / 100.0).fillna(0.0001) if not fn.empty else 0.0001
            df["oi"] = oi["close"].reindex(df.index, method="ffill") if not oi.empty else np.nan
            tmp = df.reset_index()
            tmp["underlying"] = u
            tmp["symbol"] = sym
            tmp["sleeve"] = "CRYPTO_TOP20"
            frames.append(tmp)
            print(f"  + {u:8s} ({sym:12s}): {len(df):6d} 1h bars ({df.index.min().date()} -> {df.index.max().date()}) | Spot={'Y' if not sp.empty else 'N'} Fund={'Y' if not fn.empty else 'N'} OI={'Y' if not oi.empty else 'N'}")

        merged = pd.concat(frames, ignore_index=True)
        merged.to_parquet(OUT_20_PQ, compression="zstd", index=False)
        print(f"\nSaved 20-instrument full-history lake -> {OUT_20_PQ} ({len(merged):,} bars, {OUT_20_PQ.stat().st_size / 1e6:.2f} MB) in {time.time() - t0:.1f}s")


if __name__ == "__main__":
    asyncio.run(main())
