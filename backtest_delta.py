"""Full multi-month walk-forward backtester & loophole analyzer using Delta India REST history.

Explicitly models:
  - Delta tiered taker fees + 18% GST per coin
  - Conservative round-trip slippage (4-10 bps Fut, 120 bps Opt proxy)
  - Real 8h FUNDING:<sym> historical cashflows
  - Pessimistic intrabar SL-before-Target tie-breaking (zero optimistic peeking)
  - 60% In-Sample / 40% Out-of-Sample walk-forward split
"""

from __future__ import annotations

import glob
import json
import ssl
import time
import tomllib
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import certifi

from config import CRYPTO_UNDERLYINGS, SUPPORTED_UNDERLYINGS
from core.models import Candle, ExitPlan, Signal
from execution.paper_broker import calculate_delta_charges, compute_funding_payment_inr
from feed.delta_resolver import DeltaProductResolver
from strategy.plugins._engines import (
    FuturesBasisSnapbackStrategy,
    FuturesBasisSpotFadeStrategy,
    FuturesClimaxSpikeFadeStrategy,
    FuturesFakeoutTrapStrategy,
    FuturesFundingCLVFadeStrategy,
    FuturesInsideBarBreakoutStrategy,
    FuturesLiqFlushSpringboardStrategy,
    FuturesMondayLowVolTrapStrategy,
    FuturesOILeverageMomentumStrategy,
    FuturesOIMomentumBuildStrategy,
    FuturesTrendBreakoutStrategy,
    FuturesTrendPullbackStrategy,
    FuturesVolatilitySqueezeStrategy,
    FuturesVWAPMeanReversionStrategy,
    OptionsDirectionalMomentumStrategy,
    OptionsIronCondorStrategy,
    OptionsSqueezeBreakoutStrategy,
    OptionsTrendBreakoutStrategy,
)
from strategy.plugins._helpers import atr_value, ema_series

ROOT_DIR = Path(__file__).resolve().parent
CACHE_DIR = ROOT_DIR / "cache" / "backtest_candles"

ENGINE_MAP: dict[str, type[Any]] = {
    "btc_fut_monday_lowvol_trap_4h": FuturesMondayLowVolTrapStrategy,
    "sol_fut_basis_snapback_1h": FuturesBasisSnapbackStrategy,
    "eth_fut_oi_leverage_momentum_4h": FuturesOILeverageMomentumStrategy,
    "btc_fut_liq_flush_springboard_1h": FuturesLiqFlushSpringboardStrategy,
    "sol_fut_climax_spike_fade_5m": FuturesClimaxSpikeFadeStrategy,
    "btc_fut_inside_bar_4h": FuturesInsideBarBreakoutStrategy,
    "eth_fut_inside_bar_4h": FuturesInsideBarBreakoutStrategy,
    "slvon_fut_fakeout_trap_2h": FuturesFakeoutTrapStrategy,
    "doge_fut_fakeout_trap_2h": FuturesFakeoutTrapStrategy,
    "doge_fut_funding_clv_1h": FuturesFundingCLVFadeStrategy,
    "slvon_fut_basis_spot_1h": FuturesBasisSpotFadeStrategy,
    "xaut_fut_basis_spot_4h": FuturesBasisSpotFadeStrategy,
    "btc_opt_iron_condor_24h": OptionsIronCondorStrategy,
    "eth_opt_iron_condor_24h": OptionsIronCondorStrategy,
    "xaut_opt_iron_condor_24h": OptionsIronCondorStrategy,
    "btc_fut_trend_breakout_sh_tight": FuturesTrendBreakoutStrategy,
    "eth_fut_trend_breakout_sh_v1": FuturesTrendBreakoutStrategy,
    "btc_fut_trend_breakout": FuturesTrendBreakoutStrategy,
    "btc_fut_vwap_reversion": FuturesVWAPMeanReversionStrategy,
    "btc_opt_gamma_squeeze": OptionsSqueezeBreakoutStrategy,
    "btc_opt_momentum": OptionsDirectionalMomentumStrategy,
    "btc_opt_trend_breakout": OptionsTrendBreakoutStrategy,
    "eth_fut_trend_breakout": FuturesTrendBreakoutStrategy,
    "eth_fut_vwap_reversion": FuturesTrendPullbackStrategy,
    "eth_opt_gamma_squeeze": OptionsSqueezeBreakoutStrategy,
    "eth_opt_momentum": OptionsDirectionalMomentumStrategy,
    "eth_opt_trend_breakout": OptionsTrendBreakoutStrategy,
    "sol_fut_trend_breakout": FuturesTrendBreakoutStrategy,
    "sol_fut_vol_squeeze": FuturesVolatilitySqueezeStrategy,
    "xrp_fut_oi_momentum_1h": FuturesOIMomentumBuildStrategy,
    "xrp_fut_oi_momentum_4h": FuturesOIMomentumBuildStrategy,
    "xrp_fut_trend_breakout": FuturesTrendBreakoutStrategy,
    "xrp_fut_vwap_reversion": FuturesVWAPMeanReversionStrategy,
    "doge_fut_vol_squeeze": FuturesVolatilitySqueezeStrategy,
    "doge_fut_vwap_reversion": FuturesVWAPMeanReversionStrategy,
    "zec_fut_vol_squeeze": FuturesVolatilitySqueezeStrategy,
    "zec_fut_trend_breakout": FuturesTrendBreakoutStrategy,
    "aave_fut_trend_breakout": FuturesTrendBreakoutStrategy,
    "aave_fut_vol_squeeze": FuturesVolatilitySqueezeStrategy,
    "ltc_fut_vwap_reversion": FuturesVWAPMeanReversionStrategy,
    "ltc_fut_trend_breakout": FuturesTrendBreakoutStrategy,
    "xaut_fut_trend_breakout": FuturesTrendBreakoutStrategy,
    "xaut_fut_vwap_reversion": FuturesVWAPMeanReversionStrategy,
    "xaut_opt_gamma_squeeze": OptionsSqueezeBreakoutStrategy,
    "xaut_opt_momentum": OptionsDirectionalMomentumStrategy,
    "slvon_fut_trend_breakout": FuturesTrendBreakoutStrategy,
    "slvon_fut_vol_squeeze": FuturesVolatilitySqueezeStrategy,
    "crude_fut_trend_breakout": FuturesTrendBreakoutStrategy,
    "crude_fut_vwap_reversion": FuturesVWAPMeanReversionStrategy,
}


def fetch_paginated_candles(symbol: str, res: str, days: int = 140) -> list[dict[str, Any]]:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    safe_sym = symbol.replace(":", "_")
    cache_file = CACHE_DIR / f"{safe_sym}_{res}_{days}d.json"
    if cache_file.is_file() and (time.time() - cache_file.stat().st_mtime) < 12 * 3600:
        return json.loads(cache_file.read_text(encoding="utf-8"))

    ctx = ssl.create_default_context(cafile=certifi.where())
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=ctx))
    now_sec = int(time.time())
    target_start = now_sec - days * 86400
    step_sec = 4000 * (300 if res == "5m" else 900 if res == "15m" else 3600)
    end = now_sec
    by_t: dict[int, dict[str, Any]] = {}

    for _ in range(16):
        start = max(target_start, end - step_sec)
        url = f"https://api.india.delta.exchange/v2/history/candles?resolution={res}&symbol={symbol}&start={start}&end={end}"
        rows = json.loads(opener.open(url, timeout=12).read().decode()).get("result") or []
        if not rows:
            break
        min_t = end
        for r in rows:
            t = int(r["time"])
            by_t[t] = r
            if t < min_t:
                min_t = t
        if min_t <= target_start or len(rows) < 50 or min_t >= end:
            break
        end = min_t - 1
        time.sleep(0.1)

    out = [by_t[t] for t in sorted(by_t)]
    cache_file.write_text(json.dumps(out), encoding="utf-8")
    return out


def _eval_strategy_rows(
    toml_path: Path,
    bars_raw: list[dict[str, Any]],
    bars_1h_raw: list[dict[str, Any]],
    btc_1h_raw: list[dict[str, Any]],
    funding_map: dict[int, float],
    resolver: DeltaProductResolver,
    *,
    slippage_bps: float = 4.0,
) -> dict[str, Any]:
    cfg = tomllib.loads(toml_path.read_text(encoding="utf-8"))
    sid = cfg["strategy_id"]
    u = cfg["underlying"].upper()
    itype = cfg["instrument_type"].upper()
    tf_sec = int(cfg["timeframes_sec"][0])
    ep_cfg = cfg["exit_plan"]
    ep = ExitPlan(
        sl_pct=float(ep_cfg["sl_pct"]),
        target_pct=float(ep_cfg["target_pct"]),
        trail_activate_pct=float(ep_cfg["trail_activate_pct"]),
        trail_step_pct=float(ep_cfg["trail_step_pct"]),
        max_hold_min=int(ep_cfg["max_hold_min"]),
        max_spread_bps=float(ep_cfg["max_spread_bps"]),
    )
    spec = resolver.resolve_perpetual(u)
    cls = ENGINE_MAP[sid]
    params = dict(cfg.get("params") or {})
    if itype == "OPTIONS":
        return {"strategy_id": sid, "underlying": u, "type": "OPTIONS", "skipped": True}

    strat = cls(
        strategy_id=sid,
        underlying=u,
        instrument_type="FUTURES",
        perp_key=spec.instrument_key,
        exit_plan=ep,
        **params,
    )

    # Precompute 1h BTC and coin regime maps aligned to hour bucket
    def _build_1h_map(raw_h: list[dict[str, Any]]) -> dict[int, tuple[float, float]]:
        out: dict[int, tuple[float, float]] = {}
        closes: list[float] = []
        candles_h: list[Candle] = []
        for r in raw_h:
            o_h, h_h, l_h, c_h = float(r["open"]), float(r["high"]), float(r["low"]), float(r["close"])
            v_h = int(float(r.get("volume") or 0))
            if u in {"XAUT", "SLVON", "CRUDE"} and o_h == h_h == l_h == c_h and v_h <= 0:
                continue
            c = Candle(spec.instrument_key, 3600, int(r["time"]) * 1000, o_h, h_h, l_h, c_h, v_h)
            candles_h.append(c)
            closes.append(c.close)
            if len(closes) >= 25 and c.close > 0:
                ef = ema_series(closes[-60:], 9)
                es = ema_series(closes[-60:], 21)
                atr = atr_value(candles_h[-60:], 14)
                out[int(r["time"])] = ((ef - es) / c.close, atr / c.close)
        return out

    u_1h = _build_1h_map(bars_1h_raw)
    btc_1h = _build_1h_map(btc_1h_raw)

    trades: list[dict[str, Any]] = []
    pos: dict[str, Any] | None = None
    last_funding_slot = ""
    base_cap = 50_000.0
    usd_inr = 85.0

    for idx, r in enumerate(bars_raw):
        ts_sec = int(r["time"])
        ts_ms = ts_sec * 1000
        o = float(r["open"])
        h = float(r["high"])
        l_px = float(r["low"])
        c_px = float(r["close"])
        if c_px <= 0.0:
            continue

        # 1) Simulate open position exit pessimistically on [o, h, l_px, c_px]
        if pos is not None:
            dt_utc = datetime.fromtimestamp(ts_sec, tz=UTC)
            if dt_utc.hour in (0, 8, 16) and dt_utc.minute == 0:
                slot = f"{dt_utc.date().isoformat()}_{dt_utc.hour}"
                if slot != last_funding_slot:
                    last_funding_slot = slot
                    fr = funding_map.get((ts_sec // 3600) * 3600, 0.0001)
                    notional_inr = c_px * pos["qty"] * spec.contract_value * usd_inr
                    pos["funding_acc"] += compute_funding_payment_inr(
                        notional_inr=notional_inr,
                        side=pos["side"],
                        funding_rate=fr,
                    )

            is_buy = pos["side"] == "BUY"
            entry = pos["entry"]
            stop = pos["stop"]
            target = pos["target"]
            hw = pos["hw"]
            ep = pos["ep"]

            # Pessimistic order: check adverse stop BEFORE advancing high-water or target!
            hit_reason = ""
            exit_px = c_px
            if is_buy:
                if l_px <= stop:
                    hit_reason = "TRAIL_SL" if pos["trail"] else "STOP_LOSS"
                    exit_px = stop
                else:
                    if h > hw:
                        hw = h
                        pos["hw"] = hw
                    mfe = (hw - entry) / entry
                    if mfe >= (1.20 * ep.sl_pct):
                        be = entry * 1.0015
                        if be > stop:
                            stop = be
                            pos["stop"] = stop
                    if ep.trail_activate_pct and ep.trail_step_pct and mfe >= ep.trail_activate_pct:
                        pos["trail"] = True
                        tr_stop = hw * (1.0 - ep.trail_step_pct)
                        if tr_stop > stop:
                            stop = tr_stop
                            pos["stop"] = stop
                        # If close/pullback after peak hit new trail stop inside same wide bar
                        if c_px <= stop:
                            hit_reason = "TRAIL_SL"
                            exit_px = stop
                    if not hit_reason and h >= target:
                        hit_reason = "TARGET"
                        exit_px = target
            else:
                if h >= stop:
                    hit_reason = "TRAIL_SL" if pos["trail"] else "STOP_LOSS"
                    exit_px = stop
                else:
                    if l_px < hw:
                        hw = l_px
                        pos["hw"] = hw
                    mfe = (entry - hw) / entry
                    if mfe >= (1.20 * ep.sl_pct):
                        be = entry * 0.9985
                        if be < stop:
                            stop = be
                            pos["stop"] = stop
                    if ep.trail_activate_pct and ep.trail_step_pct and mfe >= ep.trail_activate_pct:
                        pos["trail"] = True
                        tr_stop = hw * (1.0 + ep.trail_step_pct)
                        if tr_stop < stop:
                            stop = tr_stop
                            pos["stop"] = stop
                        if c_px >= stop:
                            hit_reason = "TRAIL_SL"
                            exit_px = stop
                    if not hit_reason and l_px <= target:
                        hit_reason = "TARGET"
                        exit_px = target

            if not hit_reason:
                held_min = (ts_ms - pos["open_ms"]) / 60_000.0
                mtm_dir = (c_px - entry) if is_buy else (entry - c_px)
                mfe_now = ((hw - entry) / entry) if is_buy else ((entry - hw) / entry)
                if held_min >= ep.max_hold_min:
                    hit_reason = "TIME_STOP"
                    exit_px = c_px
                elif held_min >= (0.65 * ep.max_hold_min) and mfe_now < (0.25 * ep.sl_pct) and mtm_dir <= 0.0:
                    hit_reason = "DEAD_SCRATCH"
                    exit_px = c_px

            if hit_reason:
                slip_mult = (1.0 - slippage_bps / 10_000.0) if is_buy else (1.0 + slippage_bps / 10_000.0)
                fill_exit = exit_px * slip_mult
                exit_chg = calculate_delta_charges(
                    spec=spec,
                    fill_price=fill_exit,
                    qty=pos["qty"],
                    usd_inr_rate=usd_inr,
                ).total_charges_inr
                diff = (fill_exit - entry) if is_buy else (entry - fill_exit)
                gross = diff * pos["qty"] * spec.contract_value * usd_inr
                total_chg = pos["entry_chg"] + exit_chg
                net = gross - total_chg + pos["funding_acc"]
                trades.append(
                    {
                        "idx": idx,
                        "ts_ms": ts_ms,
                        "net_pnl": net,
                        "gross_pnl": gross,
                        "charges": total_chg,
                        "funding": pos["funding_acc"],
                        "reason": hit_reason,
                        "hold_m": (ts_ms - pos["open_ms"]) / 60_000.0,
                        "side": pos["side"],
                    }
                )
                pos = None

        # 2) Feed strategy on bar close
        hr_bucket = (ts_sec // 3600) * 3600 - 3600  # previous closed 1h bar (no lookahead!)
        candle = Candle(
            spec.instrument_key,
            tf_sec,
            ts_ms,
            o,
            h,
            l_px,
            c_px,
            int(float(r.get("volume") or 0)),
        )
        fr_now = funding_map.get(hr_bucket, 0.0001)
        strat._last_funding_rate = fr_now
        sig: Signal | None = strat.on_candle(candle)
        if sig is not None and pos is None:
            # Apply live daemon filters
            if u in {"ETH", "SOL", "XRP", "DOGE", "ZEC", "LTC", "AAVE"} and "vwap_reversion" not in sid:
                btc_stat = btc_1h.get(hr_bucket)
                if btc_stat:
                    gap = btc_stat[0]
                    if sig.direction == "BULL" and gap < -0.0025:
                        continue
                    if sig.direction == "BEAR" and gap > 0.0025:
                        continue
            if any(k in sid for k in ("trend_breakout", "vol_squeeze")):
                u_stat = u_1h.get(hr_bucket)
                if u_stat:
                    u_gap, u_atr = u_stat
                    if sig.direction == "BULL" and u_gap < -0.0002:
                        continue
                    if sig.direction == "BEAR" and u_gap > 0.0002:
                        continue
                    if "trend_breakout" in sid:
                        min_atr = 0.0002 if u in {"XAUT", "SLVON"} else 0.0004
                        if u_atr < min_atr:
                            continue

            sig_ep = sig.exit_plan or ep
            is_buy = sig.side == "BUY"
            slip_mult = (1.0 + slippage_bps / 10_000.0) if is_buy else (1.0 - slippage_bps / 10_000.0)
            entry_px = sig.ref_price * slip_mult
            lot_inr = entry_px * spec.contract_value * usd_inr
            desired_notional = (base_cap * 0.010) / max(sig_ep.sl_pct, 0.005)
            qty = max(1, round(desired_notional / max(lot_inr, 1.0)))
            entry_chg = calculate_delta_charges(
                spec=spec,
                fill_price=entry_px,
                qty=qty,
                usd_inr_rate=usd_inr,
            ).total_charges_inr
            stop_px = entry_px * (1.0 - sig_ep.sl_pct) if is_buy else entry_px * (1.0 + sig_ep.sl_pct)
            tgt_px = entry_px * (1.0 + sig_ep.target_pct) if is_buy else entry_px * (1.0 - sig_ep.target_pct)
            pos = {
                "side": sig.side,
                "qty": qty,
                "entry": entry_px,
                "stop": stop_px,
                "target": tgt_px,
                "hw": entry_px,
                "trail": False,
                "open_ms": ts_ms,
                "entry_chg": entry_chg,
                "funding_acc": 0.0,
                "ep": sig_ep,
            }

    split_idx = int(len(bars_raw) * 0.60)
    def _stats(sub: list[dict[str, Any]]) -> dict[str, Any]:
        if not sub:
            return {"n": 0, "wr": 0.0, "pf": 0.0, "net": 0.0, "chg": 0.0}
        gw = sum(t["net_pnl"] for t in sub if t["net_pnl"] > 0)
        gl = sum(abs(t["net_pnl"]) for t in sub if t["net_pnl"] <= 0)
        pf = round(gw / gl, 2) if gl > 0 else 99.0
        wr = round(sum(1 for t in sub if t["net_pnl"] > 0) / len(sub) * 100, 1)
        return {
            "n": len(sub),
            "wr": wr,
            "pf": pf,
            "net": round(sum(t["net_pnl"] for t in sub), 1),
            "chg": round(sum(t["charges"] for t in sub), 1),
        }

    reasons: dict[str, int] = {}
    for t in trades:
        reasons[t["reason"]] = reasons.get(t["reason"], 0) + 1
    longs = _stats([t for t in trades if t["side"] == "BUY"])
    shorts = _stats([t for t in trades if t["side"] == "SELL"])
    return {
        "strategy_id": sid,
        "underlying": u,
        "days": round((int(bars_raw[-1]["time"]) - int(bars_raw[0]["time"])) / 86400.0, 1) if bars_raw else 0.0,
        "all": _stats(trades),
        "is_60": _stats([t for t in trades if t["idx"] < split_idx]),
        "oos_40": _stats([t for t in trades if t["idx"] >= split_idx]),
        "reasons": reasons,
        "long": longs,
        "short": shorts,
    }


def main() -> None:
    resolver = DeltaProductResolver()
    try:
        resolver.refresh_from_api()
    except Exception:
        pass

    print("Downloading/loading multi-month Delta REST history...")
    cache_bars: dict[tuple[str, str], list[dict[str, Any]]] = {}
    cache_fund: dict[str, dict[int, float]] = {}

    btc_1h = fetch_paginated_candles("BTCUSD", "1h", days=145)
    for u in SUPPORTED_UNDERLYINGS:
        sym = resolver.resolve_perpetual(u).trading_symbol
        days = 73 if u == "CRUDE" else 138
        cache_bars[(u, "5m")] = fetch_paginated_candles(sym, "5m", days=days)
        cache_bars[(u, "15m")] = fetch_paginated_candles(sym, "15m", days=days)
        cache_bars[(u, "1h")] = fetch_paginated_candles(sym, "1h", days=days)
        f_rows = fetch_paginated_candles(f"FUNDING:{sym}", "1h", days=days)
        # Delta FUNDING candle is in percent (e.g. 0.01 -> 0.0001 decimal / 8h)
        cache_fund[u] = {int(r["time"]): float(r["close"]) / 100.0 for r in f_rows}

    print("\n=== FULL MULTI-MONTH FUTURES BACKTEST + WALK-FORWARD (60% IS / 40% OOS) ===")
    tot_net = 0.0
    tot_trades = 0
    for p_str in sorted(glob.glob(str(ROOT_DIR / "strategy" / "plugins" / "*.toml"))):
        p = Path(p_str)
        cfg = tomllib.loads(p.read_text(encoding="utf-8"))
        sid = str(cfg.get("strategy_id") or p.stem)
        if sid not in ENGINE_MAP:
            continue
        u = cfg["underlying"].upper()
        if cfg["instrument_type"].upper() == "OPTIONS":
            continue
        tf_min = int(cfg["timeframes_sec"][0]) // 60
        res_str = {60: "1h", 240: "4h", 1440: "1d"}.get(tf_min, f"{tf_min}m")
        slip = 4.0 if u in CRYPTO_UNDERLYINGS else 6.0
        if (u, res_str) not in cache_bars or (u, "1h") not in cache_bars:
            print(f"{sid:26s} ({tf_min:3d}m) | SKIP: missing cached bars for ({u}, {res_str})")
            continue
        res = _eval_strategy_rows(
            p,
            cache_bars[(u, res_str)],
            cache_bars[(u, "1h")],
            btc_1h,
            cache_fund[u],
            resolver,
            slippage_bps=slip,
        )
        a, i6, o4 = res["all"], res["is_60"], res["oos_40"]
        tot_net += a["net"]
        tot_trades += a["n"]
        print(
            f"{res['strategy_id']:26s} ({res['days']:5.1f}d {tf_min:2d}m) | "
            f"ALL: {a['n']:3d}t WR={a['wr']:4.1f}% PF={a['pf']:4.2f} Net={a['net']:+7.0f} Fee={a['chg']:5.0f} | "
            f"IS PF={i6['pf']:4.2f} Net={i6['net']:+6.0f} | OOS PF={o4['pf']:4.2f} Net={o4['net']:+6.0f} | "
            f"L={res['long']['net']:+6.0f} S={res['short']['net']:+6.0f} | {res['reasons']}"
        )
    print(f"\nPORTFOLIO FUTURES TOTAL: {tot_trades} trades | Net = ₹{tot_net:+,.1f} (per-strategy fixed 1% risk)")


if __name__ == "__main__":
    main()
