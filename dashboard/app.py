"""Layer 5: FastAPI + SSE institutional cockpit for Delta Exchange India (Port 8503).

Full feature parity with Intraday v2 institutional design system: zero external CDNs,
strict CSP + CSRF, 11-instrument (Crypto 8 + Metals/RWA 3) x (Futures + Options) attribution,
Filter Gate Funnel & Choke Detector, live click-to-toggle cartridges, R/MFE tracking,
code-change restart banner, CSV export, single-position exit, bounded TOML Parameter Workbench
with snapshot backups & rollback, and Challenger vs. Parent Head-to-Head research lab.
"""

from __future__ import annotations

import asyncio
import csv
import io
import json
import logging
import math
import os
import secrets
import shutil
import sqlite3
import threading
import time
import tomllib
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from config import (
    CRYPTO_UNDERLYINGS,
    DEFAULT_CAPITAL_POOL,
    DEFAULT_DAILY_LOSS_LIMIT_PCT,
    DEFAULT_FUTURES_MIN_MARGIN_PCT,
    DEFAULT_FUTURES_RISK_PCT,
    DEFAULT_MAX_CAPITAL_UTIL_PCT,
    DEFAULT_MAX_FUTURES_NOTIONAL_MULT,
    DEFAULT_OPEN_RISK_PCT_OF_DAILY_SL,
    DEFAULT_OPTIONS_RISK_PCT,
    DEFAULT_USD_INR_RATE,
    OPTIONS_ENABLED_UNDERLYINGS,
    ROOT_DIR,
    RWA_UNDERLYINGS,
    SUPPORTED_UNDERLYINGS,
    UNDERLYING_GROUP,
)
from core.clock import FUNDING_HOURS_UTC, from_epoch_ms, now_ist, now_ms, now_utc, utc_day_iso
from core.quant_decisions import position_outcomes
from core.quant_digest import (
    generate_24h_digest,
    human_gate_reason,
    human_strategy_name,
    latest_digest_meta,
    list_digests,
    load_digest,
)
from core.store import DeskStore
from core.utils import atomic_replace_via_temp, compute_isolated_margin_pct
from dashboard.checkmate_scorecard import label_legacy_events, scorecard
from strategy.manifest import load_manifest_toml

logger = logging.getLogger(__name__)

STATIC_DIR: Path = Path(__file__).resolve().parent / "static"
CSRF_HEADER: str = "x-crypto-csrf"
ALT_CSRF_HEADER: str = "x-desk-token"
_LOOPBACK_HOSTS: frozenset[str] = frozenset({"127.0.0.1", "localhost", "::1", "testserver"})

CSP_POLICY: str = (
    "default-src 'self'; "
    "script-src 'self'; "
    "style-src 'self' 'unsafe-inline'; "
    "img-src 'self' data:; "
    "connect-src 'self'; "
    "frame-ancestors 'none'; "
    "base-uri 'self'"
)

_CSV_FIELDS: tuple[str, ...] = (
    "trade_id",
    "position_id",
    "strategy_id",
    "underlying",
    "instrument_type",
    "instrument_key",
    "side",
    "qty",
    "entry_price",
    "exit_price",
    "gross_pnl",
    "charges",
    "funding_paid",
    "net_pnl",
    "r_multiple",
    "mfe_pct",
    "mae_pct",
    "exit_reason",
    "slippage_bps",
    "entry_order_id",
    "exit_order_id",
    "opened_ts_ms",
    "closed_ts_ms",
)


def _extract_host_name(raw: str) -> str:
    text = (raw or "").strip().lower()
    if not text:
        return ""
    if text.startswith("["):
        end = text.find("]")
        return text[1:end] if end > 1 else text
    return text.split(":", 1)[0].strip()


def _allowed_hosts() -> set[str]:
    extra = os.getenv("CRYPTO_DESK_ALLOWED_HOSTS", "")
    allowed = set(_LOOPBACK_HOSTS)
    for item in extra.split(","):
        h = _extract_host_name(item)
        if h:
            allowed.add(h)
    return allowed


def _new_perf_bucket(*, include_charges: bool = True, **extra: Any) -> dict[str, Any]:
    bucket: dict[str, Any] = {
        **extra,
        "trades": 0,
        "wins": 0,
        "net_pnl": 0.0,
        "gross_win": 0.0,
        "gross_loss": 0.0,
        "slip_sum": 0.0,
    }
    if include_charges:
        bucket["charges"] = 0.0
    return bucket


def _record_perf_outcome(
    bucket: dict[str, Any],
    *,
    net: float,
    outcome: float | None,
    slip: float,
    chg: float = 0.0,
    include_charges: bool = True,
    count_fill: bool = False,
) -> None:
    bucket["net_pnl"] = round(bucket["net_pnl"] + net, 2)
    if include_charges:
        bucket["charges"] = round(bucket["charges"] + chg, 2)
    metric = net if count_fill else outcome
    if metric is None:
        return
    bucket["trades"] += 1
    bucket["slip_sum"] += slip
    if metric > 0.0:
        bucket["wins"] += 1
        bucket["gross_win"] += metric
    else:
        bucket["gross_loss"] += abs(metric)


def _format_toml_value(val: Any) -> str:
    if isinstance(val, bool):
        return "true" if val else "false"
    if isinstance(val, int):
        return str(val)
    if isinstance(val, float):
        if not math.isfinite(val):
            raise ValueError(f"Non-finite float value in TOML: {val!r}")
        formatted = f"{val:.6f}".rstrip("0")
        if formatted.endswith("."):
            formatted += "0"
        return formatted
    if isinstance(val, list):
        return "[" + ", ".join(_format_toml_value(x) for x in val) + "]"
    return json.dumps(str(val))


def _append_toml_section(
    lines: list[str],
    header: str,
    mapping: Any,
    *,
    skip: frozenset[str] = frozenset(),
    require_non_empty: bool = False,
) -> None:
    if not isinstance(mapping, dict) or (require_non_empty and not mapping):
        return
    lines.extend(["", f"[{header}]"])
    for k, v in mapping.items():
        if k not in skip:
            lines.append(f"{k} = {_format_toml_value(v)}")


def _dump_manifest_toml(raw: dict[str, Any]) -> str:
    lines: list[str] = []
    scalar_keys = (
        "strategy_id",
        "underlying",
        "instrument_type",
        "entry_class",
        "enabled",
        "lifecycle_state",
        "strike_spec",
        "timeframes_sec",
        "needs_book",
        "risk_group",
        "parent_strategy_id",
    )
    for k in scalar_keys:
        if k in raw:
            lines.append(f"{k} = {_format_toml_value(raw[k])}")

    _append_toml_section(lines, "params", raw.get("params"))
    _append_toml_section(lines, "exit_plan", raw.get("exit_plan"))

    tuning = raw.get("tuning")
    if isinstance(tuning, dict):
        _append_toml_section(lines, "tuning", tuning, skip=frozenset({"bounds", "filter_families"}))
        bounds = tuning.get("bounds")
        if isinstance(bounds, dict):
            for pname, bdict in bounds.items():
                _append_toml_section(lines, f"tuning.bounds.{pname}", bdict)
        _append_toml_section(lines, "tuning.filter_families", tuning.get("filter_families"), require_non_empty=True)

    lines.append("")
    return "\n".join(lines)


def _scan_code_mtimes(root: Path) -> dict[str, int]:
    """Snapshot mtimes of core Python and dashboard static files for code-change detection."""
    mtimes: dict[str, int] = {}
    watch_dirs = (
        root,
        root / "core",
        root / "feed",
        root / "strategy",
        root / "strategy" / "plugins",
        root / "execution",
        root / "dashboard",
        STATIC_DIR,
    )
    for d in watch_dirs:
        try:
            if not d.is_dir():
                continue
            entries = list(d.iterdir())
        except OSError:
            continue
        for p in entries:
            try:
                if p.is_file() and p.suffix in {".py", ".html", ".css", ".js"}:
                    mtimes[str(p)] = p.stat().st_mtime_ns
            except OSError:
                continue
    return mtimes


def _apply_exit_plan_defaults(out: dict[str, Any], pos: dict[str, Any], entry: float, is_buy: bool) -> None:
    raw_ep = pos.get("exit_plan_json")
    if not raw_ep or pos.get("trail_activate_pct") is not None:
        return
    try:
        ep = json.loads(str(raw_ep))
        if not isinstance(ep, dict):
            return
        for key in ("sl_pct", "trail_activate_pct", "trail_step_pct", "auto_be_r"):
            out.setdefault(key, ep.get(key))
        sl_pct = float(ep.get("sl_pct") or 0.0)
        if sl_pct > 0.0 and entry > 0.0 and out.get("initial_stop_price") is None:
            out["initial_stop_price"] = round(entry * (1.0 - sl_pct), 6) if is_buy else round(entry * (1.0 + sl_pct), 6)
    except Exception as exc:
        logger.debug("Ignoring malformed exit_plan_json on position: %s", exc)


def _build_price_rail(
    *,
    entry: float,
    last: float,
    stop: Any,
    cur_stop: float,
    target: float,
    is_buy: bool,
    locked_profit_inr: float | None,
    planned_lock_floor_inr: float | None,
    trail_trigger_price: float | None,
    entry_charges: float,
    funding_accrued: float,
) -> dict[str, Any]:
    rail_sl = float(stop or 0.0)
    rail_tgt = target
    if entry > 0.0 and rail_sl <= 0.0:
        rail_sl = entry * (0.985 if is_buy else 1.015)
    if entry > 0.0 and rail_tgt <= 0.0:
        rail_tgt = entry * (1.03 if is_buy else 0.97)
    dir_span = (rail_tgt - rail_sl) if is_buy else (rail_sl - rail_tgt)

    def _to_rail_pct(px: float) -> float:
        if abs(dir_span) < 1e-9:
            return 50.0
        raw_p = ((px - rail_sl) / dir_span) * 100.0 if is_buy else ((rail_sl - px) / dir_span) * 100.0
        return round(max(2.0, min(98.0, raw_p)), 1)

    lock_active = locked_profit_inr is not None and locked_profit_inr > 0.0
    if lock_active and locked_profit_inr is not None:
        lock_net_floor_inr: float | None = round(locked_profit_inr + funding_accrued - (2.0 * entry_charges), 2)
    elif planned_lock_floor_inr is not None:
        lock_net_floor_inr = round(max(0.0, planned_lock_floor_inr - (2.0 * entry_charges)), 2)
    else:
        lock_net_floor_inr = None

    lock_px = cur_stop if lock_active else (trail_trigger_price or entry)
    e_pct = _to_rail_pct(entry)
    l_pct = _to_rail_pct(lock_px)
    m_pct = _to_rail_pct(last)
    active_end = l_pct if lock_active else m_pct
    return {
        "sl_pct": 2.0,
        "entry_pct": e_pct,
        "lock_pct": l_pct,
        "mark_pct": m_pct,
        "target_pct": 98.0,
        "fill_left_pct": round(min(e_pct, active_end), 1),
        "fill_width_pct": round(abs(active_end - e_pct), 1),
        "lock_active": lock_active,
        "lock_net_floor_inr": lock_net_floor_inr,
        "state_badge": "LOCKED" if lock_active else ("ARMED" if trail_trigger_price else "OPEN"),
        "is_buy": is_buy,
    }


def _enrich_position_metrics(pos: dict[str, Any], *, usd_inr_rate: float = DEFAULT_USD_INR_RATE) -> dict[str, Any]:
    """Compute live R-multiple, MFE %, margin/leverage, and honest profit-lock floor on an open position."""
    out = dict(pos)
    entry = float(pos.get("entry_price") or 0.0)
    last = float(pos.get("last_price") or entry)
    hw = float(pos.get("high_water_price") or entry)
    qty = int(pos.get("qty") or 0)
    cv = float(pos.get("contract_value") or 1.0)
    itype = str(pos.get("instrument_type") or "FUTURES").upper()
    is_buy = str(pos.get("side") or "BUY").upper() == "BUY"
    fx = float(usd_inr_rate or DEFAULT_USD_INR_RATE)

    _apply_exit_plan_defaults(out, pos, entry, is_buy)
    stop = out.get("initial_stop_price") if out.get("initial_stop_price") is not None else out.get("stop_price")
    cur_stop = float(out.get("stop_price") or 0.0)

    r_mult = 0.0
    if entry > 0.0 and stop is not None:
        risk_dist = abs(entry - float(stop))
        if risk_dist > 1e-9:
            r_mult = round(((last - entry) if is_buy else (entry - last)) / risk_dist, 2)

    mfe_pct = 0.0
    if entry > 0.0 and hw > 0.0:
        fav = (hw - entry) if is_buy else (entry - hw)
        mfe_pct = round(max(0.0, (fav / entry) * 100.0), 2)

    exposure = entry * qty * cv * fx
    eff_im = (
        (1.0 if is_buy else 2.5)
        if itype == "OPTIONS"
        else compute_isolated_margin_pct(
            instrument_type=itype,
            sl_pct=float(out.get("sl_pct") or 0.0),
            initial_margin_pct=float(pos.get("initial_margin_pct") or 0.0),
            maintenance_margin_pct=float(pos.get("maintenance_margin_pct") or 0.0),
            min_margin_pct=float(pos.get("initial_margin_pct") or DEFAULT_FUTURES_MIN_MARGIN_PCT),
        )
    )
    out["pnl_before_exit_inr"] = round(
        float(pos.get("unrealized_pnl") or 0)
        + float(pos.get("funding_accrued") or 0)
        - float(pos.get("entry_charges") or 0),
        2,
    )
    out["stop_risk_inr"] = (
        round(max(0.0, (entry - cur_stop if is_buy else cur_stop - entry)) * qty * cv * fx, 2) if cur_stop > 0 else None
    )

    t_act = float(out.get("trail_activate_pct") or 0.0)
    t_step = float(out.get("trail_step_pct") or 0.0)
    trail_trigger_price = None
    planned_lock_floor_inr = None
    if entry > 0.0 and t_act > 0.0:
        trail_trigger_price = round(entry * (1.0 + t_act), 6) if is_buy else round(entry * (1.0 - t_act), 6)
        floor_px = trail_trigger_price * (1.0 - t_step) if is_buy else trail_trigger_price * (1.0 + t_step)
        floor_diff = (floor_px - entry) if is_buy else (entry - floor_px)
        planned_lock_floor_inr = round(max(0.0, floor_diff * qty * cv * fx), 2)

    locked_profit_inr = None
    if entry > 0.0 and cur_stop > 0.0:
        stop_in_profit = (cur_stop - entry) if is_buy else (entry - cur_stop)
        if stop_in_profit > 1e-9:
            locked_profit_inr = round(stop_in_profit * qty * cv * fx, 2)

    out["price_rail"] = _build_price_rail(
        entry=entry,
        last=last,
        stop=stop,
        cur_stop=cur_stop,
        target=float(out.get("target_price") or 0.0),
        is_buy=is_buy,
        locked_profit_inr=locked_profit_inr,
        planned_lock_floor_inr=planned_lock_floor_inr,
        trail_trigger_price=trail_trigger_price,
        entry_charges=float(pos.get("entry_charges") or 0.0),
        funding_accrued=float(pos.get("funding_accrued") or 0.0),
    )
    out.update(
        {
            "r_multiple": r_mult,
            "mfe_pct": mfe_pct,
            "usd_inr_rate": fx,
            "notional_inr": round(exposure, 2),
            "leverage_x": round(1.0 / eff_im, 2),
            "margin_used_inr": round(exposure * eff_im, 2),
            "trail_trigger_price": trail_trigger_price,
            "planned_lock_floor_inr": planned_lock_floor_inr,
            "locked_profit_inr": locked_profit_inr,
        }
    )
    return out


def _finalize_slice_metrics(rows: list[dict[str, Any]], total_trades: int) -> list[dict[str, Any]]:
    """Attach Share %, Profit Factor, Expectancy, and Avg Slip (bps) to Edge Explorer rows."""
    out: list[dict[str, Any]] = []
    for r in rows:
        n = int(r.get("trades") or 0)
        gw = float(r.get("gross_win") or 0.0)
        gl = float(r.get("gross_loss") or 0.0)
        pf = round(gw / gl, 2) if gl > 0.0 else (99.0 if gw > 0.0 else 0.0)
        item = dict(r)
        item["share_pct"] = round((n / max(1, total_trades)) * 100.0, 1) if total_trades else 0.0
        item["profit_factor"] = pf
        item["expectancy"] = round(float(r.get("net_pnl") or 0.0) / n, 2) if n else 0.0
        item["avg_slip_bps"] = round(float(r.get("slip_sum") or 0.0) / n, 2) if n else 0.0
        out.append(item)
    return out


def _classify_session_window(hr: int) -> tuple[str, str]:
    if hr < 8:
        return "ASIA", "ASIA 00-08 UTC"
    if hr < 13:
        return "LONDON", "LONDON 08-13 UTC"
    if hr < 17:
        return "LDN_NY", "LDN+NY 13-17 UTC"
    if hr < 22:
        return "NY", "NY 17-22 UTC"
    return "LATE_NY", "LATE NY 22-00 UTC"


def _is_manifest_awake(manifest: dict[str, Any], hr: int, is_weekend: bool) -> bool:
    if not manifest.get("enabled"):
        return False
    pr = manifest.get("params") or {}
    if is_weekend and not int(pr.get("allow_weekends", 1)):
        return False
    s_hr = int(pr.get("session_start_utc", 0))
    e_hr = int(pr.get("session_end_utc", 24))
    return (s_hr <= hr < e_hr) if s_hr < e_hr else (hr >= s_hr or hr < e_hr)


def _compute_session_regime(manifests: list[dict[str, Any]]) -> dict[str, Any]:
    """Classify active 24/7 global crypto liquidity session and count awake strategies."""
    dt = now_utc()
    hr = dt.hour
    is_weekend = dt.weekday() >= 5
    code, label = _classify_session_window(hr)

    awake = 0
    paper_awake = 0
    paper_total = 0
    for m in manifests:
        is_paper = str(m.get("lifecycle_state") or "PAPER").upper() != "SHADOW"
        if is_paper:
            paper_total += 1
        if _is_manifest_awake(m, hr, is_weekend):
            awake += 1
            if is_paper:
                paper_awake += 1
    return {
        "code": code,
        "label": label,
        "is_weekend": is_weekend,
        "awake_strategies": awake,
        "total_strategies": len(manifests),
        "paper_awake": paper_awake,
        "paper_total": paper_total,
    }


def _compute_funding_telemetry(
    market: dict[str, dict[str, Any]],
    positions: list[dict[str, Any]],
    *,
    usd_inr_rate: float = DEFAULT_USD_INR_RATE,
) -> dict[str, Any]:
    """Compute next 8h funding settlement countdown, crowding badges, and projected INR impact."""
    dt = now_utc()
    next_hours = [h for h in FUNDING_HOURS_UTC if h > dt.hour]
    if next_hours:
        next_h = next_hours[0]
        target = dt.replace(hour=next_h, minute=0, second=0, microsecond=0)
    else:
        target = (dt + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        next_h = 0
    secs = max(0, int((target - dt).total_seconds()))
    countdown = f"{secs // 3600}h {(secs % 3600) // 60:02d}m"

    instruments: list[dict[str, Any]] = []
    crowded_count = 0
    rate_by_und: dict[str, float] = {}
    for u in SUPPORTED_UNDERLYINGS:
        m = market.get(u) or {}
        raw_rate = m.get("funding_rate")
        rate = float(raw_rate) if raw_rate is not None else 0.0001
        rate_by_und[u] = rate
        apr = round(rate * 3.0 * 365.0 * 100.0, 1)
        if rate > 0.0005:
            crowding = "LONG_CROWDED"
            crowded_count += 1
        elif rate < -0.0005:
            crowding = "SHORT_CROWDED"
            crowded_count += 1
        else:
            crowding = "NEUTRAL"
        instruments.append(
            {
                "underlying": u,
                "funding_rate": rate,
                "funding_pct": round(rate * 100.0, 4),
                "annualized_apr_pct": apr,
                "crowding": crowding,
                "basis_bps": float(m.get("basis_bps") or 0.0),
            }
        )

    fx = float(usd_inr_rate or DEFAULT_USD_INR_RATE)
    projected_net_inr = 0.0
    for p in positions:
        if str(p.get("instrument_type") or "FUTURES").upper() != "FUTURES":
            continue
        u = str(p.get("underlying") or "").upper()
        rate = rate_by_und.get(u, 0.0001)
        px = float(p.get("last_price") or p.get("entry_price") or 0.0)
        qty = int(p.get("qty") or 0)
        cv = float(p.get("contract_value") or 1.0)
        notional_inr = px * qty * cv * fx
        side = str(p.get("side") or "BUY").upper()
        projected_net_inr += (-notional_inr * rate) if side == "BUY" else (notional_inr * rate)

    return {
        "next_settlement_utc": f"{next_h:02d}:00 UTC",
        "seconds_to_settlement": secs,
        "countdown_label": countdown,
        "projected_net_inr": round(projected_net_inr, 2),
        "crowded_count": crowded_count,
        "instruments": instruments,
    }


def _check_request_auth(request: Request) -> JSONResponse | None:
    allowed = _allowed_hosts()
    req_host = _extract_host_name(request.headers.get("host", ""))
    if req_host and req_host not in allowed:
        return JSONResponse({"detail": "Host not allowed"}, status_code=403)
    origin = (request.headers.get("origin") or "").strip()
    if origin:
        origin_host = (urlparse(origin).hostname or "").strip().lower()
        if not origin_host or origin_host not in allowed:
            return JSONResponse({"detail": "Origin not allowed"}, status_code=403)
    if not request.url.path.startswith("/api/"):
        return None
    api_token = os.getenv("CRYPTO_DESK_API_TOKEN", "").strip()
    bind_host = _extract_host_name(os.getenv("CRYPTO_DESK_HOST", ""))
    non_loopback = bool(bind_host and bind_host not in _LOOPBACK_HOSTS)
    if api_token or non_loopback:
        auth_hdr = (request.headers.get("authorization") or "").strip()
        bearer = auth_hdr[7:].strip() if auth_hdr.lower().startswith("bearer ") else ""
        supplied_tok = bearer or (request.headers.get(ALT_CSRF_HEADER) or "").strip()
        if not api_token or not supplied_tok or not secrets.compare_digest(supplied_tok, api_token):
            return JSONResponse({"detail": "Unauthorized"}, status_code=401)
    return None


def _write_validated_toml(path: Path, content: str, expected_strategy_id: str) -> None:
    def _writer(tmp_path: Path) -> None:
        with tmp_path.open("w", encoding="utf-8") as fh:
            fh.write(content)
            fh.flush()
            os.fsync(fh.fileno())
        try:
            manifest = load_manifest_toml(tmp_path)
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"Manifest validation failed: {exc}") from exc
        if manifest.strategy_id != expected_strategy_id:
            raise HTTPException(
                status_code=400,
                detail=f"Manifest strategy_id '{manifest.strategy_id}' does not match target '{expected_strategy_id}'",
            )

    atomic_replace_via_temp(path, _writer)


def _accumulate_gate_rows(
    rows: list[dict[str, Any]],
    rk: str,
    now: int,
    today_utc: str,
) -> dict[str, Any]:
    by_und: dict[str, dict[str, Any]] = {
        u: {"underlying": u, "group": UNDERLYING_GROUP.get(u, "CRYPTO"), "passed": 0, "blocked": 0}
        for u in SUPPORTED_UNDERLYINGS
    }
    by_strat: dict[str, dict[str, Any]] = {}
    by_reason: dict[str, int] = {}
    today_blocks: dict[str, int] = {}
    today_block_total = 0
    block_log: list[dict[str, Any]] = []
    total_pass = 0
    total_block = 0

    for r in rows:
        ts = int(r["ts_ms"])
        day_iso = datetime.fromtimestamp(ts / 1000.0, tz=UTC).date().isoformat()
        try:
            p = json.loads(str(r["payload_json"] or "{}"))
        except Exception:
            p = {}
        is_pass = r["topic"] == "gate_pass"
        reason = str(p.get("reason") or "UNKNOWN")

        if not is_pass and day_iso == today_utc:
            today_blocks[reason] = today_blocks.get(reason, 0) + 1
            today_block_total += 1
        if (rk == "TODAY" and day_iso != today_utc) or (rk == "7D" and (now - ts) > 7 * 86_400_000):
            continue

        u = str(p.get("underlying") or "").upper()
        sid = str(p.get("strategy_id") or "unknown")
        itype = str(p.get("instrument_type") or "FUTURES").upper()
        if is_pass:
            total_pass += 1
        else:
            total_block += 1
            by_reason[reason] = by_reason.get(reason, 0) + 1
            if len(block_log) < 150:
                block_log.append(
                    {
                        "ts_ms": ts,
                        "time_ist": from_epoch_ms(ts).strftime("%d %b %H:%M:%S"),
                        "date_utc": day_iso,
                        "strategy_id": sid,
                        "strategy_label": human_strategy_name(sid, u, itype),
                        "underlying": u,
                        "instrument_type": itype,
                        "side": str(p.get("side") or "—").upper(),
                        "reason": reason,
                        "reason_label": human_gate_reason(reason),
                        "ref_price": p.get("ref_price"),
                        "spread_bps": p.get("spread_bps"),
                    }
                )
        if u in by_und:
            by_und[u]["passed" if is_pass else "blocked"] += 1
        st = by_strat.setdefault(
            sid,
            {"strategy_id": sid, "underlying": u, "instrument_type": itype, "passed": 0, "blocked": 0, "reasons": {}},
        )
        if is_pass:
            st["passed"] += 1
        else:
            st["blocked"] += 1
            st["reasons"][reason] = st["reasons"].get(reason, 0) + 1

    return {
        "by_und": by_und,
        "by_strat": by_strat,
        "by_reason": by_reason,
        "today_blocks": today_blocks,
        "today_block_total": today_block_total,
        "block_log": block_log,
        "total_pass": total_pass,
        "total_block": total_block,
    }


def _finalize_gate_funnel(acc: dict[str, Any], rk: str, marks: dict[str, Any]) -> dict[str, Any]:
    und_list: list[dict[str, Any]] = []
    choked_count = 0
    for u in SUPPORTED_UNDERLYINGS:
        rec = acc["by_und"][u]
        tot = rec["passed"] + rec["blocked"]
        br = round((rec["blocked"] / tot) * 100.0, 1) if tot else 0.0
        choked = tot >= 5 and br >= 70.0
        if choked:
            choked_count += 1
        und_list.append(
            {
                **rec,
                "total": tot,
                "block_rate_pct": br,
                "choked": choked,
                "pass_pct": round((rec["passed"] / tot) * 100.0) if tot else 0,
            }
        )

    strat_list: list[dict[str, Any]] = []
    for st in acc["by_strat"].values():
        tot = st["passed"] + st["blocked"]
        br = round((st["blocked"] / tot) * 100.0, 1) if tot else 0.0
        reasons_map: dict[str, int] = st["reasons"]
        top_reason = max(reasons_map.items(), key=lambda kv: kv[1])[0] if reasons_map else "—"
        strat_list.append(
            {
                "strategy_id": st["strategy_id"],
                "underlying": st["underlying"],
                "instrument_type": st["instrument_type"],
                "passed": st["passed"],
                "blocked": st["blocked"],
                "total": tot,
                "block_rate_pct": br,
                "top_reason": top_reason,
                "choked": tot >= 5 and br >= 70.0,
            }
        )
    strat_list.sort(key=lambda x: (x["blocked"], x["total"]), reverse=True)

    total_pass = int(acc["total_pass"])
    total_block = int(acc["total_block"])
    total_sig = total_pass + total_block
    by_reason: dict[str, int] = acc["by_reason"]
    max_r = max(by_reason.values(), default=1) or 1
    reason_list = [
        {
            "reason": k,
            "count": v,
            "share_pct": round((v / max(1, total_block)) * 100.0, 1),
            "bar_pct": round((v / max_r) * 100.0),
        }
        for k, v in sorted(by_reason.items(), key=lambda kv: kv[1], reverse=True)
    ]
    today_block_list = [
        {"reason": k, "reason_label": human_gate_reason(k), "count": v}
        for k, v in sorted(acc["today_blocks"].items(), key=lambda kv: kv[1], reverse=True)[:8]
    ]
    return {
        "blocked_marks_24h": marks,
        "range": rk,
        "total_signals": total_sig,
        "passed": total_pass,
        "blocked": total_block,
        "block_rate_pct": round((total_block / total_sig) * 100.0, 1) if total_sig else 0.0,
        "choked_instruments": choked_count,
        "by_underlying": und_list,
        "by_reason": reason_list,
        "by_strategy": strat_list,
        "today_blocks": today_block_list,
        "today_block_total": acc["today_block_total"],
        "block_log": acc["block_log"],
    }


def _update_today_stats(
    day_stats: dict[str, Any],
    day_by_type: dict[str, dict[str, Any]],
    *,
    net: float,
    chg: float,
    fnd: float,
    outcome: float | None,
    itype: str,
) -> None:
    day_stats["pnl"] += net
    day_stats["charges"] += chg
    day_stats["funding"] += fnd
    day_stats["running"] += net
    if day_stats["running"] > day_stats["peak"]:
        day_stats["peak"] = day_stats["running"]
    day_stats["max_dd"] = min(day_stats["max_dd"], day_stats["running"] - day_stats["peak"])
    if outcome is not None:
        day_stats["wins"] += int(outcome > 0)
        day_stats["losses"] += int(outcome <= 0)
    if itype in day_by_type:
        dt_rec = day_by_type[itype]
        if outcome is not None:
            dt_rec["trades"] += 1
            dt_rec["wins"] += int(outcome > 0)
            dt_rec["losses"] += int(outcome <= 0)
        dt_rec["realized_pnl"] = round(dt_rec["realized_pnl"] + net, 2)


def _bucket_slippage(slip_buckets: dict[str, int], slip: float) -> None:
    if slip <= 5.0:
        slip_buckets["<=5"] += 1
    elif slip <= 15.0:
        slip_buckets["5-15"] += 1
    elif slip <= 30.0:
        slip_buckets["15-30"] += 1
    else:
        slip_buckets[">30"] += 1


def _aggregate_trade_history(all_trades: list[dict[str, Any]], today_utc: str) -> dict[str, Any]:
    day_stats = {
        "pnl": 0.0,
        "wins": 0,
        "losses": 0,
        "charges": 0.0,
        "funding": 0.0,
        "running": 0.0,
        "peak": 0.0,
        "max_dd": 0.0,
    }
    totals = {"completed": 0, "wins": 0, "gross_win": 0.0, "gross_loss": 0.0, "charges": 0.0, "funding": 0.0}
    day_by_type: dict[str, dict[str, Any]] = {
        k: {"trades": 0, "wins": 0, "losses": 0, "realized_pnl": 0.0, "unrealized_pnl": 0.0, "open_count": 0}
        for k in ("FUTURES", "OPTIONS")
    }
    by_underlying: dict[str, dict[str, Any]] = {
        u: {
            **_new_perf_bucket(
                underlying=u,
                group=UNDERLYING_GROUP.get(u, "CRYPTO"),
                options_enabled=u in OPTIONS_ENABLED_UNDERLYINGS,
            ),
            "gross_pnl": 0.0,
            "funding_paid": 0.0,
            "max_dd": 0.0,
            "open_positions": 0,
            "unrealized_pnl": 0.0,
        }
        for u in SUPPORTED_UNDERLYINGS
    }
    by_type: dict[str, dict[str, Any]] = {k: _new_perf_bucket(instrument_type=k) for k in ("FUTURES", "OPTIONS")}
    by_strategy: dict[str, dict[str, Any]] = {}
    by_exit: dict[str, dict[str, Any]] = {}
    by_hour: dict[str, dict[str, Any]] = {}
    hour_weekday: dict[str, dict[str, Any]] = {}
    daily_cal: dict[str, dict[str, Any]] = {}
    slip_buckets = {"<=5": 0, "5-15": 0, "15-30": 0, ">30": 0}
    und_run: dict[str, float] = {u: 0.0 for u in SUPPORTED_UNDERLYINGS}
    und_peak: dict[str, float] = {u: 0.0 for u in SUPPORTED_UNDERLYINGS}
    und_exits: dict[str, dict[str, float]] = {u: {} for u in SUPPORTED_UNDERLYINGS}

    outcomes = position_outcomes(all_trades)
    for tr in reversed(all_trades):
        outcome = outcomes.get(tr["trade_id"])
        tr["position_net_inr"] = outcome
        net = float(tr["net_pnl"])
        gross = float(tr["gross_pnl"])
        chg = float(tr["charges"])
        fnd = float(tr.get("funding_paid") or 0.0)
        slip = float(tr.get("slippage_bps") or 0.0)
        dt_utc = datetime.fromtimestamp(int(tr["closed_ts_ms"]) / 1000.0, tz=UTC)
        day_iso = dt_utc.date().isoformat()
        itype = str(tr.get("instrument_type") or "FUTURES").upper()
        u = str(tr.get("underlying") or "").upper()

        totals["charges"] += chg
        totals["funding"] += fnd
        if outcome is not None:
            totals["completed"] += 1
            if outcome > 0.0:
                totals["wins"] += 1
                totals["gross_win"] += outcome
            else:
                totals["gross_loss"] += abs(outcome)

        if day_iso == today_utc:
            _update_today_stats(day_stats, day_by_type, net=net, chg=chg, fnd=fnd, outcome=outcome, itype=itype)

        cal = daily_cal.setdefault(day_iso, {"date": day_iso, "net_pnl": 0.0, "trades": 0, "wins": 0})
        cal["net_pnl"] = round(cal["net_pnl"] + net, 2)
        if outcome is not None:
            cal["trades"] += 1
            cal["wins"] += int(outcome > 0.0)

        if u in by_underlying:
            rec = by_underlying[u]
            rec["gross_pnl"] = round(rec["gross_pnl"] + gross, 2)
            rec["funding_paid"] = round(rec["funding_paid"] + fnd, 2)
            _record_perf_outcome(rec, net=net, outcome=outcome, slip=slip, chg=chg)
            und_run[u] += net
            und_peak[u] = max(und_peak[u], und_run[u])
            rec["max_dd"] = round(min(rec["max_dd"], und_run[u] - und_peak[u]), 2)

        if itype in by_type:
            _record_perf_outcome(by_type[itype], net=net, outcome=outcome, slip=slip, chg=chg)

        sid = str(tr.get("strategy_id") or "unknown")
        st = by_strategy.setdefault(sid, _new_perf_bucket(strategy_id=sid, underlying=u, instrument_type=itype))
        _record_perf_outcome(st, net=net, outcome=outcome, slip=slip, chg=chg)

        er = str(tr.get("exit_reason") or "OTHER")
        if u in und_exits:
            und_exits[u][er] = round(und_exits[u].get(er, 0.0) + net, 2)
        ex = by_exit.setdefault(er, _new_perf_bucket(reason=er))
        _record_perf_outcome(ex, net=net, outcome=outcome, slip=slip, chg=chg, count_fill=True)

        hr_key = f"{dt_utc.hour:02d}:00 UTC"
        hr = by_hour.setdefault(hr_key, _new_perf_bucket(hour=hr_key))
        _record_perf_outcome(hr, net=net, outcome=outcome, slip=slip, chg=chg)

        hw_key = f"{dt_utc.weekday()}_{dt_utc.hour // 4 * 4:02d}"
        hw = hour_weekday.setdefault(
            hw_key,
            {"weekday": dt_utc.weekday(), "block": dt_utc.hour // 4 * 4, "trades": 0, "net_pnl": 0.0},
        )
        hw["trades"] += int(outcome is not None)
        hw["net_pnl"] = round(hw["net_pnl"] + net, 2)
        _bucket_slippage(slip_buckets, slip)

    for cal_row in daily_cal.values():
        ct = int(cal_row.get("trades") or 0)
        cal_row["win_rate_pct"] = round((int(cal_row.get("wins") or 0) / ct) * 100.0) if ct else 0

    return {
        "day_stats": day_stats,
        "totals": totals,
        "day_by_type": day_by_type,
        "by_underlying": by_underlying,
        "by_type": by_type,
        "by_strategy": by_strategy,
        "by_exit": by_exit,
        "by_hour": by_hour,
        "hour_weekday": hour_weekday,
        "daily_cal": daily_cal,
        "slip_buckets": slip_buckets,
        "und_exits": und_exits,
    }


def _classify_instrument_diagnosis(
    u: str,
    rec: dict[str, Any],
    *,
    is_weekend_now: bool,
    pf_u: float,
    wr: float,
    fee_drag: float,
    avg_slip: float,
    top_loss_exit: str,
    top_loss_pnl: float,
    blocks_n: int,
    top_blk: str,
) -> tuple[str, str]:
    n = rec["trades"]
    open_n = rec["open_positions"]
    if u in RWA_UNDERLYINGS and is_weekend_now and n == 0 and open_n == 0:
        return "IDLE_WEEKEND", "Weekday-only RWA session (allow_weekends=0); resumes Monday UTC."
    if n > 0 and rec["net_pnl"] < 0.0 and (fee_drag >= 35.0 or rec["net_pnl"] <= -50.0 or pf_u < 0.85):
        causes: list[str] = []
        if fee_drag >= 35.0:
            causes.append(f"fee drag {fee_drag:.0f}% (₹{rec['charges']:.0f})")
        if top_loss_exit != "—":
            causes.append(f"{top_loss_exit} (₹{top_loss_pnl:.0f})")
        if avg_slip > 15.0:
            causes.append(f"slip {avg_slip:.1f}bps")
        detail = ("Bleed driver: " + ", ".join(causes)) if causes else "Negative expectancy; review stop/filter."
        return "HARMING", detail
    if n > 0 and rec["net_pnl"] > 0.0 and pf_u >= 1.15:
        return "WORKING", f"Positive edge (+₹{rec['net_pnl']:.0f}, PF {pf_u:.2f}, {wr:.0f}% WR)."
    if n > 0 or open_n > 0:
        msg = (
            f"{open_n} live position open (MTM ₹{rec['unrealized_pnl']:+.0f}); awaiting first close."
            if (n == 0 and open_n > 0)
            else f"Early sample ({n} closed); PF {pf_u:.2f}, fee drag {fee_drag:.0f}%."
        )
        return "WATCH", msg
    if blocks_n > 0:
        return "BLOCKED", f"0 fills — {blocks_n} signal(s) blocked by {top_blk}."
    return "IDLE", "No setups triggered yet; check ATR/lookback threshold."


def _build_instrument_diagnostics(
    by_underlying: dict[str, dict[str, Any]],
    gate_funnel: dict[str, Any],
    und_exits: dict[str, dict[str, float]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, int]]:
    gate_und_map = {g["underlying"]: g for g in gate_funnel["by_underlying"]}
    gate_top_reason_by_und: dict[str, str] = {}
    for gs in gate_funnel["by_strategy"]:
        gu = str(gs.get("underlying") or "").upper()
        if gu and gu not in gate_top_reason_by_und and gs.get("blocked", 0) > 0:
            gate_top_reason_by_und[gu] = str(gs.get("top_reason") or "—")
    is_weekend_now = now_utc().weekday() >= 5

    go_no_go: list[dict[str, Any]] = []
    instrument_diagnostics: list[dict[str, Any]] = []
    for u in SUPPORTED_UNDERLYINGS:
        rec = by_underlying[u]
        n = rec["trades"]
        wr = round((rec["wins"] / n) * 100.0, 1) if n else 0.0
        pf_u = (
            round(rec["gross_win"] / rec["gross_loss"], 2)
            if rec["gross_loss"] > 0.0
            else (99.0 if rec["gross_win"] > 0.0 else 0.0)
        )
        exp_u = round(rec["net_pnl"] / n, 2) if n else 0.0
        avg_slip = round(rec["slip_sum"] / n, 2) if n else 0.0
        fee_drag = round((rec["charges"] / max(abs(rec["gross_pnl"]), 1.0)) * 100.0, 1) if n else 0.0
        verdict = "READY" if (n >= 20 and pf_u >= 1.3 and exp_u > 0.0) else ("WATCH" if n >= 10 else "COLLECTING")
        go_no_go.append(
            {
                "underlying": u,
                "group": rec["group"],
                "verdict": verdict,
                "trades": n,
                "win_rate_pct": wr,
                "profit_factor": pf_u,
                "expectancy": exp_u,
                "avg_slip_bps": avg_slip,
                "fee_drag_pct": fee_drag,
                "max_dd": rec["max_dd"],
                "net_pnl": rec["net_pnl"],
            }
        )
        g_rec = gate_und_map.get(u) or {"passed": 0, "blocked": 0, "block_rate_pct": 0.0}
        blocks_n = int(g_rec.get("blocked") or 0)
        top_blk = gate_top_reason_by_und.get(u, "—")
        ex_map = und_exits.get(u) or {}
        worst_exit = min(ex_map.items(), key=lambda kv: kv[1]) if ex_map else ("—", 0.0)
        top_loss_exit = worst_exit[0] if worst_exit[1] < 0.0 else "—"
        top_loss_pnl = round(worst_exit[1], 2) if worst_exit[1] < 0.0 else 0.0
        diag_status, diagnosis = _classify_instrument_diagnosis(
            u,
            rec,
            is_weekend_now=is_weekend_now,
            pf_u=pf_u,
            wr=wr,
            fee_drag=fee_drag,
            avg_slip=avg_slip,
            top_loss_exit=top_loss_exit,
            top_loss_pnl=top_loss_pnl,
            blocks_n=blocks_n,
            top_blk=top_blk,
        )
        instrument_diagnostics.append(
            {
                "underlying": u,
                "group": rec["group"],
                "options_enabled": rec["options_enabled"],
                "status": diag_status,
                "closed_trades": n,
                "open_positions": rec["open_positions"],
                "wins": rec["wins"],
                "win_rate_pct": wr,
                "gross_pnl": rec["gross_pnl"],
                "net_pnl": rec["net_pnl"],
                "unrealized_pnl": rec["unrealized_pnl"],
                "charges": rec["charges"],
                "funding_paid": rec["funding_paid"],
                "profit_factor": pf_u,
                "expectancy": exp_u,
                "fee_drag_pct": fee_drag,
                "avg_slip_bps": avg_slip,
                "top_loss_exit": top_loss_exit,
                "top_loss_exit_pnl": top_loss_pnl,
                "passed": int(g_rec.get("passed") or 0),
                "blocks": blocks_n,
                "block_rate_pct": float(g_rec.get("block_rate_pct") or 0.0),
                "top_block_reason": top_blk,
                "diagnosis": diagnosis,
            }
        )

    diag_rank = {"HARMING": 0, "BLOCKED": 1, "WATCH": 2, "WORKING": 3, "IDLE": 4}
    instrument_diagnostics.sort(
        key=lambda d: (diag_rank.get(str(d.get("status") or "IDLE"), 9), -abs(float(d.get("net_pnl") or 0.0)))
    )
    diag_counts = {"WORKING": 0, "HARMING": 0, "WATCH": 0, "BLOCKED": 0, "IDLE": 0}
    for d in instrument_diagnostics:
        st_k = str(d.get("status") or "IDLE")
        diag_counts[st_k if st_k in diag_counts else "IDLE"] += 1
    return go_no_go, instrument_diagnostics, diag_counts


def _enrich_underlying_open_metrics(
    by_underlying: dict[str, dict[str, Any]],
    positions: list[dict[str, Any]],
    day_by_type: dict[str, dict[str, Any]],
) -> float:
    unrealized_total = 0.0
    for p in positions:
        upnl = float(p.get("unrealized_pnl") or 0.0) + float(p.get("funding_accrued") or 0.0)
        unrealized_total += upnl
        u = str(p.get("underlying") or "").upper()
        if u in by_underlying:
            by_underlying[u]["open_positions"] += 1
            by_underlying[u]["unrealized_pnl"] = round(by_underlying[u]["unrealized_pnl"] + upnl, 2)
        p_type = str(p.get("instrument_type") or "FUTURES").upper()
        if p_type in day_by_type:
            day_by_type[p_type]["open_count"] += 1
            day_by_type[p_type]["unrealized_pnl"] = round(day_by_type[p_type]["unrealized_pnl"] + upnl, 2)

    for u in SUPPORTED_UNDERLYINGS:
        rec = by_underlying[u]
        n_u = int(rec["trades"])
        w_u = int(rec["wins"])
        rec["losses"] = max(0, n_u - w_u)
        rec["win_rate_pct"] = round((w_u / n_u) * 100.0) if n_u else 0
        rec["total_net_inr"] = round(float(rec["net_pnl"]) + float(rec["unrealized_pnl"]), 2)
        pos_u = [p for p in positions if str(p.get("underlying") or "").upper() == u]
        open_pnl_u = round(sum(float(p.get("unrealized_pnl") or 0.0) for p in pos_u), 2)
        total_risk_u = sum(float(p.get("initial_risk_inr") or 0.0) for p in pos_u)
        if not pos_u:
            port_r = 0.0
        elif total_risk_u > 0.0:
            port_r = round(open_pnl_u / total_risk_u, 2)
        else:
            port_r = round(sum(float(p.get("r_multiple") or 0.0) for p in pos_u) / len(pos_u), 2)
        rec["open_pnl_inr"] = open_pnl_u
        rec["portfolio_r_multiple"] = port_r
    return unrealized_total


def _compute_risk_snapshot(
    live: dict[str, Any],
    *,
    cum_pnl: float,
    day_pnl: float,
    unrealized_total: float,
    today_utc: str,
) -> tuple[dict[str, Any], float]:
    rolling_cap = round(DEFAULT_CAPITAL_POOL + cum_pnl, 2)
    usable_cap = round(rolling_cap * DEFAULT_MAX_CAPITAL_UTIL_PCT, 2)
    daily_sl_inr = round(rolling_cap * DEFAULT_DAILY_LOSS_LIMIT_PCT, 2)
    open_risk_cap = (
        round(daily_sl_inr * DEFAULT_OPEN_RISK_PCT_OF_DAILY_SL, 2) if DEFAULT_OPEN_RISK_PCT_OF_DAILY_SL > 0.0 else 0.0
    )
    max_lev_mult = round(1.0 / max(DEFAULT_FUTURES_MIN_MARGIN_PCT, 0.01), 1)
    risk: dict[str, Any] = dict(
        live.get("risk")
        or {
            "initial_capital": DEFAULT_CAPITAL_POOL,
            "rolling_capital": rolling_cap,
            "usable_capital": usable_cap,
            "used_margin": 0.0,
            "free_usable_margin": usable_cap,
            "util_pct": 0.0,
            "total_notional_inr": 0.0,
            "effective_leverage": 0.0,
            "leverage_multiple": max_lev_mult,
            "max_leverage_multiple": max_lev_mult,
            "daily_loss_limit_inr": daily_sl_inr,
            "open_risk_at_stop_inr": 0.0,
            "open_risk_cap_inr": open_risk_cap,
            "open_risk_util_pct": 0.0,
            "open_reward_at_target_inr": 0.0,
            "portfolio_rr": 0.0,
            "daily_realized_pnl": round(day_pnl, 2),
            "unrealized_pnl": round(unrealized_total, 2),
            "daily_total_pnl": round(day_pnl + unrealized_total, 2),
            "cumulative_realized_pnl": round(cum_pnl, 2),
            "halted": False,
            "halt_reason": "",
            "paused_underlyings": [],
            "active_utc_day": today_utc,
        }
    )

    init_cap_r = float(risk.get("initial_capital") or DEFAULT_CAPITAL_POOL)
    raw_roll_cap = risk.get("rolling_capital")
    roll_cap_r = float(raw_roll_cap) if raw_roll_cap is not None else init_cap_r
    usable_cap_r = float(risk.get("usable_capital") or 0.0)
    used_margin_r = float(risk.get("used_margin") or 0.0)
    util_pct_r = float(risk.get("util_pct") or (100.0 * used_margin_r / max(1.0, usable_cap_r)))
    raw_cum_pnl = risk.get("cumulative_realized_pnl")
    settled_net_r = float(raw_cum_pnl) if raw_cum_pnl is not None else cum_pnl
    sl_limit_r = max(1.0, float(risk.get("daily_loss_limit_inr") or daily_sl_inr))
    used_loss_r = max(0.0, -float(risk.get("daily_total_pnl") or 0.0))
    sl_used_pct_r = min(100.0, (used_loss_r / sl_limit_r) * 100.0)
    open_risk_r = float(risk.get("open_risk_at_stop_inr") or 0.0)
    raw_orc = risk.get("open_risk_cap_inr")
    open_risk_cap_r = float(raw_orc) if raw_orc is not None else open_risk_cap
    open_risk_pct_r = (
        float(risk.get("open_risk_util_pct") or ((open_risk_r / open_risk_cap_r) * 100.0))
        if open_risk_cap_r > 0.0
        else 0.0
    )
    if util_pct_r >= 85.0:
        margin_alert = {"level": "red", "message": f"Critical margin ({util_pct_r:.0f}%)"}
    elif util_pct_r >= 70.0:
        margin_alert = {"level": "amber", "message": f"Elevated margin ({util_pct_r:.0f}%)"}
    else:
        margin_alert = {"level": "ok", "message": ""}
    risk.update(
        {
            "return_pct": round((settled_net_r / init_cap_r) * 100.0, 2) if init_cap_r > 0.0 else 0.0,
            "usable_pct": round((100.0 * usable_cap_r / roll_cap_r), 1) if roll_cap_r > 0.0 else 0.0,
            "idle_margin": round(max(0.0, usable_cap_r - used_margin_r), 2),
            "daily_sl_used_pct": round(sl_used_pct_r, 1),
            "daily_sl_remaining_inr": round(max(0.0, sl_limit_r - used_loss_r), 2),
            "open_risk_pct": round(open_risk_pct_r, 1),
            "meter_pct": round(min(100.0, max(0.0, max(sl_used_pct_r, open_risk_pct_r, util_pct_r))), 1),
            "margin_alert": margin_alert,
        }
    )
    return risk, roll_cap_r


def _compute_desk_streak(all_trades: list[dict[str, Any]], scanner_rows: list[dict[str, Any]]) -> dict[str, Any]:
    closed_with_outcome = [t for t in all_trades if t.get("position_net_inr") is not None]
    streak_type = "FLAT"
    streak_count = 0
    for t_row in closed_with_outcome:
        cur_t = "W" if float(t_row["position_net_inr"]) > 0.0 else "L"
        if streak_type == "FLAT":
            streak_type = cur_t
            streak_count = 1
        elif cur_t == streak_type:
            streak_count += 1
        else:
            break
    streak_lock_count = sum(1 for r in scanner_rows if r.get("status") == "STREAK_LOCK")
    streak_label = "Even (0)" if streak_type == "FLAT" else f"{streak_type}{streak_count} Streak"
    streak_tone = (
        "neg"
        if (streak_lock_count > 0 or (streak_type == "L" and streak_count >= 2))
        else ("pos" if (streak_type == "W" and streak_count >= 2) else "")
    )
    return {
        "type": streak_type,
        "count": streak_count,
        "label": streak_label,
        "tone": streak_tone,
        "last_closed_ts_ms": int(closed_with_outcome[0]["closed_ts_ms"]) if closed_with_outcome else 0,
        "streak_lock_count": streak_lock_count,
    }


def _enrich_market_map(raw_market_map: dict[str, Any]) -> dict[str, Any]:
    market_map: dict[str, Any] = {}
    for mk_u, mk_v in raw_market_map.items():
        if not isinstance(mk_v, dict):
            market_map[mk_u] = mk_v
            continue
        mk_copy = dict(mk_v)
        bq = float(mk_copy.get("bid_qty") or 0.0)
        aq = float(mk_copy.get("ask_qty") or 0.0)
        mk_copy["bid_depth_pct"] = round((bq / max(1.0, bq + aq)) * 100.0) if (bq + aq) > 0.0 else 50
        basis_v = float(mk_copy.get("basis_bps") or 0.0)
        mk_copy["basis_tone"] = (
            "warn"
            if abs(basis_v) >= 10.0
            else ("pos" if basis_v > 0.0 else ("neg" if basis_v < 0.0 else "muted"))
        )
        market_map[mk_u] = mk_copy
    return market_map


def _summarize_ml_calibration(live_ml_cal: Any) -> tuple[list[dict[str, Any]], int, int]:
    per_symbol_ml: list[dict[str, Any]] = []
    total_ml_samples = 0
    beating_base_n = 0
    if not isinstance(live_ml_cal, dict):
        return per_symbol_ml, total_ml_samples, beating_base_n
    for sym_k, sym_v in live_ml_cal.items():
        if not isinstance(sym_v, dict):
            continue
        samp = int(sym_v.get("samples_seen") or 0)
        total_ml_samples += samp
        mb = sym_v.get("model_brier")
        bb = sym_v.get("beta44_brier")
        mb_f = float(mb) if mb is not None else None
        bb_f = float(bb) if bb is not None else None
        edge = round(bb_f - mb_f, 4) if (mb_f is not None and bb_f is not None) else None
        beats = bool(sym_v.get("beats_baseline"))
        beating_base_n += int(beats)
        per_symbol_ml.append(
            {
                "symbol": str(sym_k),
                "samples_seen": samp,
                "model_brier": round(mb_f, 4) if mb_f is not None else None,
                "beta44_brier": round(bb_f, 4) if bb_f is not None else None,
                "brier_edge": edge,
                "beats_baseline": beats,
            }
        )
    per_symbol_ml.sort(key=lambda x: (-int(x["samples_seen"]), str(x["symbol"])))
    return per_symbol_ml, total_ml_samples, beating_base_n


def _summarize_ml_priority_scores(all_trades: list[dict[str, Any]]) -> tuple[str, int, int]:
    win_prios: list[float] = []
    loss_prios: list[float] = []
    active_sizing_n = 0
    scored_n = 0
    for tr in all_trades:
        outcome = tr.get("position_net_inr")
        raw_ctx = tr.get("entry_context_json")
        if not str(tr.get("position_id") or "").strip() or outcome is None or not raw_ctx:
            continue
        try:
            ctx = json.loads(str(raw_ctx)) if isinstance(raw_ctx, str) else raw_ctx
        except Exception as exc:
            logger.debug("Ignoring malformed entry_context_json on trade %s: %s", tr.get("trade_id"), exc)
            continue
        if not isinstance(ctx, dict) or ctx.get("ml_priority_score") is None:
            continue
        scored_n += 1
        (win_prios if float(outcome) > 0.0 else loss_prios).append(float(ctx["ml_priority_score"]))
        sm = ctx.get("ml_size_mult")
        if sm is not None and abs(float(sm) - 1.0) > 1e-4:
            active_sizing_n += 1

    if win_prios and loss_prios:
        win_avg_p = round(sum(win_prios) / len(win_prios), 1)
        loss_avg_p = round(sum(loss_prios) / len(loss_prios), 1)
        sep_diff = round(win_avg_p - loss_avg_p, 1)
        sep_note = f"+{sep_diff:.1f} pts edge" if sep_diff > 1.0 else "no separation yet"
        prio_label = f"Wins {win_avg_p:.1f} vs Losses {loss_avg_p:.1f} ({scored_n} scored · {sep_note})"
    elif scored_n > 0:
        prio_label = f"{scored_n} scored trades (awaiting both win & loss samples)"
    else:
        prio_label = "No ML-scored closed trades yet"
    return prio_label, scored_n, active_sizing_n


def _build_ml_status(
    live: dict[str, Any],
    all_trades: list[dict[str, Any]],
    gate_funnel: dict[str, Any],
    store: DeskStore,
) -> dict[str, Any]:
    per_symbol_ml, total_ml_samples, beating_base_n = _summarize_ml_calibration(live.get("ml_calibration"))
    prio_label, scored_n, active_sizing_n = _summarize_ml_priority_scores(all_trades)

    ml_veto_cnt = sum(
        int(r.get("count") or 0)
        for r in (gate_funnel.get("by_reason") or [])
        if "ML_CONFORMAL_VETO" in str(r.get("reason") or "").upper()
    )
    hmac_ready = bool(os.getenv("CRYPTO_DESK_ML_HMAC_KEY", "").strip())
    state_bin_exists = (store.db_path.parent / "ml_meta_state.bin").is_file()
    if hmac_ready and state_bin_exists:
        persist_label = "HMAC key active · ml_meta_state.bin saved"
    elif hmac_ready:
        persist_label = "HMAC key active · awaiting first save"
    else:
        persist_label = "HMAC key not loaded (resets on restart until reload)"

    pb_total = 0
    pb_clean = 0
    try:
        pb_rows = store.query(
            "SELECT COUNT(*) AS tot, COALESCE(SUM(CASE WHEN clean = 1 THEN 1 ELSE 0 END), 0) AS cln FROM brain_trials"
        )
        if pb_rows:
            pb_total = int(pb_rows[0].get("tot") or 0)
            pb_clean = int(pb_rows[0].get("cln") or 0)
    except Exception as exc:
        logger.debug("Skipping brain_trials summary query: %s", exc)
    pb_label = (
        f"{pb_clean} / {pb_total} clean replays"
        + (" (needs gap-free WS ticks)" if pb_total > 0 and pb_clean == 0 else "")
        if pb_total > 0
        else "0 trials recorded yet"
    )

    if beating_base_n > 0 and total_ml_samples >= 12:
        ml_verdict_label = f"Active · {beating_base_n}/{len(per_symbol_ml)} Beating Base"
        ml_verdict_tone = "green"
    elif total_ml_samples >= 12 or ml_veto_cnt > 0 or active_sizing_n > 0:
        ml_verdict_label = "Active · Calibrating"
        ml_verdict_tone = "blue"
    else:
        ml_verdict_label = "Cold Start · Neutral (1.0x)"
        ml_verdict_tone = "amber"

    return {
        "verdict_label": ml_verdict_label,
        "verdict_tone": ml_verdict_tone,
        "summary_kv": {
            "meta_filter_activity": (
                f"{ml_veto_cnt} conformal vetoes · {active_sizing_n}/{scored_n} active sizing"
                + (" (all 1.0x neutral)" if scored_n > 0 and active_sizing_n == 0 else "")
            ),
            "win_vs_loss_priority": prio_label,
            "live_brier_calibration": (
                f"{beating_base_n}/{len(per_symbol_ml)} symbols beating Beta(4,4) ({total_ml_samples} live samples)"
                if per_symbol_ml
                else "0 live samples in memory (warm-up ≥12/symbol for veto)"
            ),
            "state_persistence": persist_label,
            "paper_brain_replays": pb_label,
        },
        "per_symbol": per_symbol_ml,
    }


def _build_policy_dict(manifests: list[dict[str, Any]]) -> dict[str, str]:
    paper_count = sum(1 for m in manifests if str(m.get("lifecycle_state", "")).upper() != "SHADOW")
    shadow_count = sum(1 for m in manifests if str(m.get("lifecycle_state", "")).upper() == "SHADOW")
    base_sl = DEFAULT_CAPITAL_POOL * DEFAULT_DAILY_LOSS_LIMIT_PCT
    daily_sl = (
        f"{int(DEFAULT_DAILY_LOSS_LIMIT_PCT * 100)}% Hard Daily SL (₹{base_sl:,.0f} base) + "
        f"{int(round(DEFAULT_OPEN_RISK_PCT_OF_DAILY_SL * 100))}% Open-Risk Cap "
        f"(₹{base_sl * DEFAULT_OPEN_RISK_PCT_OF_DAILY_SL:,.0f} base)"
        if DEFAULT_OPEN_RISK_PCT_OF_DAILY_SL > 0.0
        else f"{int(DEFAULT_DAILY_LOSS_LIMIT_PCT * 100)}% Hard Rolling Daily SL "
        f"(₹{base_sl:,.0f} base · Sole hard SL blocker)"
    )
    return {
        "starting_pool": f"₹{DEFAULT_CAPITAL_POOL:,.0f} Shared Rolling Pool (11 instruments)",
        "usable_cap": (
            f"{int(DEFAULT_MAX_CAPITAL_UTIL_PCT * 100)}% Hard Usable Margin Cap "
            f"(₹{DEFAULT_CAPITAL_POOL * DEFAULT_MAX_CAPITAL_UTIL_PCT:,.0f} base · enforced)"
        ),
        "daily_sl": daily_sl,
        "leverage_and_sizing": (
            f"Up to {round(1.0 / DEFAULT_FUTURES_MIN_MARGIN_PCT):.0f}x SL-Safe Isolated Fut "
            f"({DEFAULT_FUTURES_RISK_PCT * 100:.1f}% risk × size_mult · "
            f"{DEFAULT_MAX_FUTURES_NOTIONAL_MULT:.1f}x max notional) · "
            f"Opt (Unified {(DEFAULT_OPTIONS_RISK_PCT or DEFAULT_FUTURES_RISK_PCT) * 100:.1f}% risk)"
        ),
        "session_window": f"{paper_count} PAPER · {shadow_count} SHADOW (24/7 Crypto + Weekday RWA)",
        "cluster_caps": "CRYPTO_BETA ≤ 3 · METALS ≤ 1 · MACRO_ENERGY ≤ 1 · Desk Same-Dir ≤ 4 · Max 6 Open",
    }


def _trade_matches_time_filter(closed_ms: int, *, day_f: str, rk: str, today_iso: str, now_t: int) -> bool:
    t_day = datetime.fromtimestamp(closed_ms / 1000.0, tz=UTC).date().isoformat() if closed_ms > 0 else ""
    if day_f:
        return t_day == day_f
    if rk == "TODAY":
        return t_day == today_iso
    if rk == "7D":
        return (now_t - closed_ms) <= 7 * 86_400_000
    if rk == "30D":
        return (now_t - closed_ms) <= 30 * 86_400_000
    return True


def _trade_matches_qview(qv: str, outcome: float | None, slip: float) -> bool:
    if qv == "WIN":
        return outcome is not None and outcome > 0.0
    if qv == "BIG_WIN":
        return outcome is not None and outcome >= 150.0
    if qv == "LOSS":
        return outcome is not None and outcome <= 0.0
    if qv == "HIGH_SLIP":
        return slip > 20.0
    return True


def _aggregate_summary_buckets(
    base_filtered: list[dict[str, Any]],
    outcomes: dict[str, float],
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    und_agg: dict[str, dict[str, Any]] = {}
    strat_agg: dict[str, dict[str, Any]] = {}
    for t in base_filtered:
        u = str(t.get("underlying") or "").upper()
        sid = str(t.get("strategy_id") or "")
        np = float(t.get("net_pnl") or 0.0)
        outcome = outcomes.get(t["trade_id"])
        ur = und_agg.setdefault(
            u, {"underlying": u, "trades": 0, "wins": 0, "losses": 0, "net_pnl": 0.0, "win_rate_pct": 0}
        )
        sr = strat_agg.setdefault(
            sid, {"strategy_id": sid, "trades": 0, "wins": 0, "losses": 0, "net_pnl": 0.0, "win_rate_pct": 0}
        )
        ur["net_pnl"] = round(ur["net_pnl"] + np, 2)
        sr["net_pnl"] = round(sr["net_pnl"] + np, 2)
        if outcome is not None:
            ur["trades"] += 1
            sr["trades"] += 1
            if outcome > 0.0:
                ur["wins"] += 1
                sr["wins"] += 1
    for mapping in (und_agg, strat_agg):
        for rec in mapping.values():
            rec["losses"] = max(0, rec["trades"] - rec["wins"])
            rec["win_rate_pct"] = round((rec["wins"] / rec["trades"]) * 100.0) if rec["trades"] else 0
    return und_agg, strat_agg


def _edge_bucket_for_trade(
    buckets: dict[str, dict[str, Any]],
    t: dict[str, Any],
    dim_k: str,
) -> dict[str, Any]:
    u = str(t.get("underlying") or "").upper()
    itype = str(t.get("instrument_type") or "FUTURES").upper()
    if dim_k == "by_strategy":
        key = str(t.get("strategy_id") or "unknown")
        return buckets.setdefault(
            key,
            _new_perf_bucket(include_charges=False, strategy_id=key, underlying=u, instrument_type=itype),
        )
    if dim_k == "by_type":
        return buckets.setdefault(itype, _new_perf_bucket(include_charges=False, instrument_type=itype))
    if dim_k == "by_exit":
        key = str(t.get("exit_reason") or "OTHER")
        return buckets.setdefault(key, _new_perf_bucket(include_charges=False, reason=key))
    closed_ms = int(t.get("closed_ts_ms") or 0)
    hr = datetime.fromtimestamp(closed_ms / 1000.0, tz=UTC).hour if closed_ms > 0 else 0
    key = f"{hr:02d}:00 UTC"
    return buckets.setdefault(key, _new_perf_bucket(include_charges=False, hour=key))


def _attach_model_predictions(
    rows: list[dict[str, Any]],
    cm_data: dict[str, Any],
    dim_k: str,
) -> None:
    """Attach backend-computed Checkmate ML simulated trade performance to Edge Explorer rows."""
    sc = (cm_data.get("scorecard") or {}) if isinstance(cm_data, dict) else {}
    by_strat = sc.get("by_strategy") or {}
    by_coin = sc.get("by_coin") or {}
    batch = (cm_data.get("batch") or cm_data.get("saved_batch") or {}) if isinstance(cm_data, dict) else {}
    scores = batch.get("scores") or {}

    for r in rows:
        if dim_k != "by_strategy":
            r["model_prediction"] = None
            continue
        sid = str(r.get("strategy_id") or "")
        und = str(r.get("underlying") or "").upper()
        score_pair = scores.get(und)
        current_bias = (
            str(score_pair[1]) if isinstance(score_pair, (list, tuple)) and len(score_pair) >= 2 else None
        )
        strat_rec = by_strat.get(sid)
        coin_rec = by_coin.get(und)
        if strat_rec and (int(strat_rec.get("episode_count") or 0) > 0 or int(strat_rec.get("calls") or 0) > 0):
            src = "strategy_paired"
            rec = strat_rec
        elif coin_rec is not None:
            src = "coin_model"
            rec = coin_rec
        else:
            r["model_prediction"] = None
            continue
        r["model_prediction"] = {
            "source": src,
            "underlying": und,
            "current_bias": current_bias,
            "episodes": int(rec.get("episode_count") or 0),
            "settled": int(rec.get("settled_episodes") or 0),
            "pending": int(rec.get("pending_episodes") or 0),
            "net_win_rate_pct": rec.get("net_after_cost_win_rate"),
            "net_expectancy_pct": rec.get("net_expectancy_pct"),
            "sim_net_pnl_inr": rec.get("sim_net_pnl_inr"),
            "raw_36h_accuracy": rec.get("raw_36h_direction_accuracy"),
            "stopped_out_count": int(rec.get("stopped_out_count") or 0),
            "stopped_then_recovered_count": int(rec.get("stopped_then_recovered_count") or 0),
        }


@lru_cache(maxsize=2)
def _read_checkmate_report(path: Path, modified_ns: int) -> dict[str, Any]:
    """Cache validation separately from current daemon observations."""
    data = json.loads(path.read_text(encoding="utf-8"))
    return data if isinstance(data, dict) else {}


def checkmate_report() -> dict[str, Any]:
    path = ROOT_DIR / "research/checkmate_validation.json"
    try:
        return _read_checkmate_report(path, path.stat().st_mtime_ns)
    except (OSError, ValueError):
        return {}


class _DashboardRuntime:
    """Stateful helper backing FastAPI routes and snapshot caches for create_app."""

    def __init__(
        self,
        store: DeskStore,
        *,
        plugins_dir: Path,
        state_provider: Callable[[], dict[str, Any]] | None,
        command_handler: Callable[[str, dict[str, Any]], dict[str, Any]] | None,
    ) -> None:
        self.store = store
        self.state_provider = state_provider
        self.command_handler = command_handler
        self.csrf_token = secrets.token_urlsafe(24)
        self.boot_id = secrets.token_hex(8)
        self.restarting = False

        self.resolved_plugins_dir = Path(plugins_dir).resolve()
        self.snapshots_dir = self.resolved_plugins_dir / "snapshots"
        self.snapshots_dir.mkdir(parents=True, exist_ok=True)
        self.digests_dir = store.db_path.parent / "digests"
        self.digests_dir.mkdir(parents=True, exist_ok=True)
        self.frozen_strategies = self._load_frozen_strategies(store.db_path.parent / "frozen_strategies.json")

        self.boot_mtimes = _scan_code_mtimes(ROOT_DIR)
        self.strategy_locks: dict[str, asyncio.Lock] = {}
        self.reconcile_lock = asyncio.Lock()
        self.shadow_db_path = store.db_path.parent / "shadow_desk.db"
        self.shadow_store: DeskStore | None = None

        self.gate_funnel_cache: dict[str, tuple[float, int, dict[str, Any]]] = {}
        self.manifest_raw_cache: list[Any] = [0.0, None]
        self.code_mtime_cache: list[Any] = [0.0, []]
        self.snapshot_lock = threading.Lock()
        self.snapshot_cache: list[Any] = [0.0, None, None]
        self.snapshot_seq = 0
        self.snapshot_ttl_sec = 2.5

    @staticmethod
    def _load_frozen_strategies(path: Path) -> set[str]:
        frozen: set[str] = set()
        if path.is_file():
            try:
                loaded = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(loaded, list):
                    frozen.update(str(x) for x in loaded if str(x).strip())
            except Exception as exc:
                logger.debug("Failed to load frozen strategies from %s: %s", path, exc)
        return frozen

    def get_strategy_lock(self, sid: str) -> asyncio.Lock:
        lk = self.strategy_locks.get(sid)
        if lk is None:
            lk = asyncio.Lock()
            self.strategy_locks[sid] = lk
        return lk

    def get_shadow_store(self) -> DeskStore | None:
        if self.shadow_store is None and self.shadow_db_path.is_file():
            try:
                self.shadow_store = DeskStore(self.shadow_db_path)
            except Exception as exc:
                logger.debug("Shadow DeskStore unavailable at %s: %s", self.shadow_db_path, exc)
                self.shadow_store = None
        return self.shadow_store

    def query_checkmate_ml_v6(
        self,
        *,
        manifests: list[dict[str, Any]] | None = None,
        market_map: dict[str, Any] | None = None,
        trades: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        events: list[dict[str, Any]] = []
        batches = []
        s_store = self.get_shadow_store()
        if s_store is not None:
            try:
                rows = s_store.query(
                    "SELECT payload_json, ts_ms FROM events "
                    "WHERE topic = 'CHECKMATE_ML_V6' ORDER BY ts_ms DESC LIMIT 200"
                )
                for r in rows:
                    try:
                        item = json.loads(str(r.get("payload_json") or "{}"))
                        if isinstance(item, dict):
                            events.append(item)
                    except Exception:
                        continue
                for r in s_store.query(
                    "SELECT payload_json, ts_ms FROM events WHERE topic='CHECKMATE_FORECAST' "
                    "ORDER BY ts_ms DESC LIMIT 60"
                ):
                    batches.append(dict(json.loads(r["payload_json"]), ts_ms=r["ts_ms"]))
            except Exception as exc:
                logger.debug("Failed to query CHECKMATE_ML_V6 events: %s", exc)
        if not events:
            jl_path = self.store.db_path.parent / "checkmate_ml_v6_shadow.jsonl"
            if jl_path.is_file():
                try:
                    for line in reversed(jl_path.read_text(encoding="utf-8").splitlines()[-200:]):
                        if line.strip():
                            item = json.loads(line)
                            if isinstance(item, dict):
                                events.append(item)
                except Exception as exc:
                    logger.debug("Failed to read CHECKMATE_ML_V6 jsonl: %s", exc)
        try:
            label_legacy_events(events, self.store, s_store)
        except (sqlite3.Error, OSError):
            logger.warning("Checkmate legacy signal labels unavailable", exc_info=True)

        manifest_list = manifests if manifests is not None else self.collect_manifests()
        strategy_plans: dict[str, dict[str, Any]] = {}
        for m in manifest_list:
            sid = str(m.get("strategy_id") or "")
            if sid:
                ep = m.get("exit_plan") or {}
                pr = m.get("params") or {}
                strategy_plans[sid] = {
                    "instrument_type": m.get("instrument_type", "FUTURES"),
                    "sl_pct": ep.get("sl_pct"),
                    "target_pct": ep.get("target_pct"),
                    "order_type": pr.get("order_type"),
                }

        m_map = market_map
        if m_map is None and self.state_provider is not None:
            try:
                m_map = (self.state_provider() or {}).get("market") or {}
            except Exception:
                m_map = {}
        funding_rates: dict[str, float] = {}
        for sym, m_info in (m_map or {}).items():
            if isinstance(m_info, dict) and m_info.get("funding_rate") is not None:
                try:
                    funding_rates[str(sym).upper()] = float(m_info["funding_rate"])
                except (TypeError, ValueError):
                    pass

        if trades is None:
            paired_trades = self.store.query("SELECT * FROM trades ORDER BY closed_ts_ms DESC LIMIT 200")
            if s_store is not None:
                try:
                    paired_trades = paired_trades + s_store.query(
                        "SELECT * FROM trades ORDER BY closed_ts_ms DESC LIMIT 200"
                    )
                except Exception:
                    pass
        else:
            paired_trades = trades

        report = checkmate_report()
        counts = {"CONFIRM": 0, "DISAGREE": 0, "NEUTRAL": 0}
        skipped = heuristic = 0
        for ev in events:
            verdict = str(ev.get("verdict") or "").upper()
            if verdict not in counts:
                skipped += 1
            elif ev.get("model_status") == "V6_LIVE_WEIGHTS" and ev.get("bar_close_ms"):
                counts[verdict] += 1
            elif ev.get("model_status") == "SHADOW_HEURISTIC":
                heuristic += 1
            else:
                skipped += 1
        return {
            "tag": "CHECKMATE_ML_V6",
            "mode": "SHADOW_ONLY",
            "model_status": events[0].get("model_status") if events else "NO_OBSERVATIONS",
            "total": len(events),
            "scored": sum(counts.values()),
            "heuristic": heuristic,
            "skipped": skipped,
            "counts": counts,
            "recent": events[:20],
            "scorecard": scorecard(
                events,
                batches,
                self.store.db_path.parent / "market_history",
                now_ms(),
                strategy_plans=strategy_plans,
                funding_rates=funding_rates,
                trades=paired_trades,
            ),
            "validation": report.get("historical_out_of_sample"),
            "saved_batch": report.get("current_model"),
        }

    def query_shadow_perf(
        self,
    ) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]], list[dict[str, Any]]]:
        s_store = self.get_shadow_store()
        if s_store is None:
            return {}, {}, []
        try:
            s_trades = s_store.query("SELECT * FROM trades ORDER BY closed_ts_ms DESC LIMIT 500")
            s_pos = s_store.query("SELECT strategy_id, unrealized_pnl, funding_accrued FROM positions")
        except Exception as exc:
            logger.debug("Failed to query shadow performance: %s", exc)
            return {}, {}, []
        by_shadow_strat: dict[str, dict[str, Any]] = {}
        s_outcomes = position_outcomes(s_trades)
        for tr in s_trades:
            sid = str(tr.get("strategy_id") or "unknown")
            st = by_shadow_strat.setdefault(
                sid,
                _new_perf_bucket(
                    strategy_id=sid,
                    underlying=str(tr.get("underlying") or "").upper(),
                    instrument_type=str(tr.get("instrument_type") or "FUTURES").upper(),
                ),
            )
            _record_perf_outcome(
                st,
                net=float(tr.get("net_pnl") or 0.0),
                outcome=s_outcomes.get(tr["trade_id"]),
                slip=float(tr.get("slippage_bps") or 0.0),
                chg=float(tr.get("charges") or 0.0),
            )
        shadow_open_by_strat: dict[str, dict[str, Any]] = {}
        for p in s_pos:
            sid = str(p.get("strategy_id") or "")
            if not sid:
                continue
            upnl = float(p.get("unrealized_pnl") or 0.0) + float(p.get("funding_accrued") or 0.0)
            op = shadow_open_by_strat.setdefault(sid, {"open_positions": 0, "unrealized_pnl": 0.0})
            op["open_positions"] += 1
            op["unrealized_pnl"] = round(op["unrealized_pnl"] + upnl, 2)
        return by_shadow_strat, shadow_open_by_strat, s_trades[:500]

    def current_changed_files(self, *, force: bool = False) -> list[str]:
        now_mono = time.monotonic()
        if force or (now_mono - float(self.code_mtime_cache[0])) >= 5.0:
            cur_mtimes = _scan_code_mtimes(ROOT_DIR)
            self.code_mtime_cache[1] = [Path(k).name for k, v in cur_mtimes.items() if self.boot_mtimes.get(k) != v]
            self.code_mtime_cache[0] = now_mono
        return list(self.code_mtime_cache[1])

    def invalidate_manifest_cache(self) -> None:
        self.manifest_raw_cache[0] = 0.0
        self.manifest_raw_cache[1] = None

    def db_stamp(self) -> tuple[tuple[int, int], ...]:
        stamps: list[tuple[int, int]] = []
        for p in (
            self.store.db_path,
            Path(f"{self.store.db_path}-wal"),
            self.shadow_db_path,
            Path(f"{self.shadow_db_path}-wal"),
        ):
            try:
                st = p.stat()
                stamps.append((st.st_mtime_ns, st.st_size))
            except OSError:
                stamps.append((0, 0))
        return tuple(stamps)

    def get_cached_snapshot(self, *, force: bool = False) -> dict[str, Any]:
        now_mono = time.monotonic()
        stamp = self.db_stamp()
        with self.snapshot_lock:
            if (
                not force
                and self.snapshot_cache[1] is not None
                and self.snapshot_cache[2] == stamp
                and (now_mono - float(self.snapshot_cache[0])) < self.snapshot_ttl_sec
            ):
                return self.snapshot_cache[1]
            snap = self.build_snapshot()
            self.snapshot_seq += 1
            snap["snapshot_seq"] = self.snapshot_seq
            self.snapshot_cache[0] = time.monotonic()
            self.snapshot_cache[1] = snap
            self.snapshot_cache[2] = self.db_stamp()
            return snap

    def invalidate_snapshot_cache(self) -> None:
        with self.snapshot_lock:
            self.snapshot_cache[0] = 0.0
            self.snapshot_cache[1] = None
            self.snapshot_cache[2] = None

    def require_command_handler(self) -> Callable[[str, dict[str, Any]], dict[str, Any]]:
        if self.command_handler is None:
            raise HTTPException(status_code=503, detail="Desk daemon command handler unavailable")
        return self.command_handler

    def require_csrf(self, request: Request) -> None:
        supplied = request.headers.get(CSRF_HEADER) or request.headers.get(ALT_CSRF_HEADER) or ""
        if not supplied or not secrets.compare_digest(supplied, self.csrf_token):
            raise HTTPException(status_code=403, detail="Invalid or missing CSRF token")

    def safe_toml_path(self, strategy_id: str) -> Path:
        sid = strategy_id.strip()
        if not sid or "/" in sid or "\\" in sid or ".." in sid or any(ord(c) < 32 for c in sid):
            raise HTTPException(status_code=400, detail="Invalid strategy_id")
        candidate = (self.resolved_plugins_dir / f"{sid}.toml").resolve()
        if candidate.parent != self.resolved_plugins_dir or not candidate.is_file():
            raise HTTPException(status_code=404, detail=f"Strategy TOML not found: {sid}")
        return candidate

    @staticmethod
    async def read_json_dict(request: Request, *, allow_empty: bool = False) -> dict[str, Any]:
        raw = await request.body()
        if not raw.strip():
            if allow_empty:
                return {}
            raise HTTPException(status_code=400, detail="Request body must be a JSON object")
        try:
            body = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise HTTPException(status_code=400, detail=f"Malformed JSON body: {exc}") from exc
        if not isinstance(body, dict):
            raise HTTPException(status_code=400, detail="Request body must be a JSON object")
        return body

    def build_gate_funnel(self, range_key: str = "ALL") -> dict[str, Any]:
        rk = str(range_key or "ALL").upper().strip()
        now_mono = time.monotonic()
        mx_row = self.store.query(
            "SELECT COALESCE(MAX(ts_ms), 0) AS mx FROM events WHERE topic IN ('gate_pass', 'gate_block')"
        )
        max_ev_ts = int(mx_row[0]["mx"]) if mx_row else 0
        cached_gf = self.gate_funnel_cache.get(rk)
        if cached_gf is not None and cached_gf[1] == max_ev_ts and (now_mono - cached_gf[0]) < 10.0:
            return cached_gf[2]
        now = now_ms()
        rows = self.store.query(
            "SELECT topic, payload_json, ts_ms FROM events "
            "WHERE topic IN ('gate_pass', 'gate_block') ORDER BY ts_ms DESC LIMIT 4000"
        )
        acc = _accumulate_gate_rows(rows, rk, now, utc_day_iso())
        marks = self.store.query(
            "SELECT COUNT(*) AS blocked, COUNT(move_bps) AS observed, "
            "COUNT(CASE WHEN move_bps > 0 THEN 1 END) AS favorable "
            "FROM blocked_marks WHERE blocked_ms >= ?",
            (now - 86_400_000,),
        )[0]
        result = _finalize_gate_funnel(acc, rk, marks)
        self.gate_funnel_cache[rk] = (now_mono, max_ev_ts, result)
        return result

    def collect_manifests(
        self,
        live_strat_map: dict[str, dict[str, Any]] | None = None,
        by_strat_perf: dict[str, dict[str, Any]] | None = None,
        gate_strat_map: dict[str, dict[str, Any]] | None = None,
        shadow_perf_map: dict[str, dict[str, Any]] | None = None,
        shadow_open_map: dict[str, dict[str, Any]] | None = None,
    ) -> list[dict[str, Any]]:
        if not self.resolved_plugins_dir.is_dir():
            return []
        now_mono = time.monotonic()
        parsed_entries = self.manifest_raw_cache[1]
        if parsed_entries is None or (now_mono - float(self.manifest_raw_cache[0])) >= 15.0:
            parsed_entries = []
            for toml_path in sorted(self.resolved_plugins_dir.glob("*.toml")):
                try:
                    parsed_entries.append((toml_path.stem, load_manifest_toml(toml_path), None))
                except Exception as exc:
                    parsed_entries.append((toml_path.stem, None, str(exc)))
            self.manifest_raw_cache[0] = now_mono
            self.manifest_raw_cache[1] = parsed_entries

        items: list[dict[str, Any]] = []
        for stem, m, err in parsed_entries:
            if m is None:
                items.append(
                    {
                        "strategy_id": stem,
                        "underlying": "UNKNOWN",
                        "group": "OTHER",
                        "instrument_type": "FUTURES",
                        "lifecycle_state": "ERROR",
                        "runtime_state": "ERROR",
                        "enabled": False,
                        "error": err or "Invalid manifest",
                    }
                )
                continue
            live_info = (live_strat_map or {}).get(m.strategy_id) or {}
            perf_info = (
                (shadow_perf_map or {}).get(m.strategy_id)
                if m.lifecycle_state == "SHADOW"
                else (by_strat_perf or {}).get(m.strategy_id)
            ) or {}
            open_info = ((shadow_open_map or {}).get(m.strategy_id) or {}) if m.lifecycle_state == "SHADOW" else {}
            gate_info = (gate_strat_map or {}).get(m.strategy_id) or {}
            items.append(
                {
                    "strategy_id": m.strategy_id,
                    "underlying": m.underlying,
                    "group": UNDERLYING_GROUP.get(m.underlying, "OTHER"),
                    "instrument_type": m.instrument_type,
                    "lifecycle_state": m.lifecycle_state,
                    "runtime_state": str(live_info.get("runtime_state") or ("ACTIVE" if m.enabled else "DISABLED")),
                    "enabled": m.enabled,
                    "frozen": m.strategy_id in self.frozen_strategies,
                    "parent_strategy_id": m.parent_strategy_id,
                    "strike_spec": m.strike_spec,
                    "timeframes_sec": list(m.timeframes_sec),
                    "risk_group": m.effective_risk_group,
                    "exit_plan": dict(m.exit_plan),
                    "params": dict(m.params),
                    "telemetry": {
                        "trades": int(perf_info.get("trades") or 0),
                        "wins": int(perf_info.get("wins") or 0),
                        "net_pnl": float(perf_info.get("net_pnl") or 0.0),
                        "open_positions": int(open_info.get("open_positions") or 0),
                        "unrealized_pnl": float(open_info.get("unrealized_pnl") or 0.0),
                        "passed": int(gate_info.get("passed") or 0),
                        "blocked": int(gate_info.get("blocked") or 0),
                        "block_rate_pct": float(gate_info.get("block_rate_pct") or 0.0),
                    },
                    "bounds": {
                        k: {"min_val": b.min_val, "max_val": b.max_val, "step": b.step, "tier": b.tier}
                        for k, b in m.tuning.bounds.items()
                    },
                }
            )
        return items

    def _collect_cluster_exposure(self, positions: list[dict[str, Any]]) -> dict[str, int]:
        crypto_dir = {"BULL": 0, "BEAR": 0}
        metals_dir = {"BULL": 0, "BEAR": 0}
        for p in positions:
            d = str(p.get("direction") or "BULL").upper()
            u = str(p.get("underlying") or "").upper()
            if u in CRYPTO_UNDERLYINGS and d in crypto_dir:
                crypto_dir[d] += 1
            elif u in RWA_UNDERLYINGS and d in metals_dir:
                metals_dir[d] += 1
        return {
            "crypto_bull": crypto_dir["BULL"],
            "crypto_bear": crypto_dir["BEAR"],
            "metals_bull": metals_dir["BULL"],
            "metals_bear": metals_dir["BEAR"],
        }

    def build_snapshot(self) -> dict[str, Any]:
        live = self.state_provider() if self.state_provider is not None else {}
        raw_positions = (
            list(live["positions"])
            if live.get("positions") is not None
            else self.store.query("SELECT * FROM positions ORDER BY opened_ts_ms DESC")
        )
        live_fx = float((live.get("risk") or {}).get("usd_inr_rate") or DEFAULT_USD_INR_RATE)
        positions = [_enrich_position_metrics(p, usd_inr_rate=live_fx) for p in raw_positions]
        all_trades = self.store.query("SELECT * FROM trades ORDER BY closed_ts_ms DESC")
        trades = all_trades[:500]
        delta_orders = self.store.query("SELECT * FROM delta_orders ORDER BY id DESC LIMIT 50")
        gate_funnel = self.build_gate_funnel("ALL")

        today_utc = utc_day_iso()
        totals_row = self.store.query("SELECT COUNT(*) AS cnt, COALESCE(SUM(net_pnl), 0.0) AS net_sum FROM trades")
        cum_pnl = float(totals_row[0]["net_sum"]) if totals_row else sum(float(t["net_pnl"]) for t in trades)

        agg = _aggregate_trade_history(all_trades, today_utc)
        day_stats = agg["day_stats"]
        totals = agg["totals"]
        unrealized_total = _enrich_underlying_open_metrics(agg["by_underlying"], positions, agg["day_by_type"])
        go_no_go, instrument_diagnostics, diag_counts = _build_instrument_diagnostics(
            agg["by_underlying"], gate_funnel, agg["und_exits"]
        )

        total_trades_all = int(totals["completed"])
        pf = (
            round(totals["gross_win"] / totals["gross_loss"], 2)
            if totals["gross_loss"] > 0.0
            else (99.0 if totals["gross_win"] > 0.0 else 0.0)
        )
        win_rate = round((totals["wins"] / total_trades_all) * 100.0, 1) if total_trades_all else 0.0

        risk, roll_cap_r = _compute_risk_snapshot(
            live,
            cum_pnl=cum_pnl,
            day_pnl=day_stats["pnl"],
            unrealized_total=unrealized_total,
            today_utc=today_utc,
        )
        mirror: dict[str, Any] = dict(
            live.get("mirror")
            or {
                "paused": True,
                "configured": False,
                "wallet_balance_inr": 0.0,
                "last_sync_ts_ms": 0,
                "last_error": "",
                "recent_orders": delta_orders[:20],
                "paper_only": True,
            }
        )
        mirror.setdefault("open_positions", [])
        mirror_bal = float(mirror.get("wallet_balance_inr") or 0.0)
        mirror["scale_ratio_label"] = f"{(mirror_bal / max(1.0, roll_cap_r)):.2f}x" if mirror_bal > 0.0 else "—"

        live_strat_map = {
            str(s.get("strategy_id")): s
            for s in (live.get("strategies") or [])
            if isinstance(s, dict) and s.get("strategy_id")
        }
        gate_strat_map = {s["strategy_id"]: s for s in gate_funnel["by_strategy"]}
        shadow_perf_map, shadow_open_map, shadow_trades = self.query_shadow_perf()
        manifests = self.collect_manifests(
            live_strat_map, agg["by_strategy"], gate_strat_map, shadow_perf_map, shadow_open_map
        )
        for item in manifests:
            if item.get("lifecycle_state") == "PAPER" and "telemetry" in item:
                held = [p for p in positions if p.get("strategy_id") == item["strategy_id"]]
                item["telemetry"].update(
                    open_positions=len(held),
                    unrealized_pnl=round(sum(float(p.get("unrealized_pnl") or 0) for p in held), 2),
                )

        scanner_rows = live.get("scanner") or []
        paper_strats = [m for m in manifests if str(m.get("lifecycle_state") or "PAPER").upper() != "SHADOW"]
        shadow_strats = [m for m in manifests if str(m.get("lifecycle_state") or "").upper() == "SHADOW"]
        market_map = _enrich_market_map(live.get("market") or {})
        changed_files = self.current_changed_files()
        day_closed_total = int(day_stats["wins"]) + int(day_stats["losses"])
        checkmate_payload = {
            **self.query_checkmate_ml_v6(
                manifests=manifests,
                market_map=market_map,
                trades=trades[:200] + shadow_trades[:200],
            ),
            "worker": live.get("checkmate_worker"),
            "batch": live.get("checkmate_batch"),
        }
        by_strategy_rows = _finalize_slice_metrics(
            sorted(agg["by_strategy"].values(), key=lambda x: x["net_pnl"], reverse=True),
            total_trades_all,
        )
        for r_s in by_strategy_rows:
            n_s = int(r_s.get("trades") or 0)
            r_s["win_rate_pct"] = round((int(r_s.get("wins") or 0) / n_s) * 100.0, 1) if n_s else 0.0
        _attach_model_predictions(by_strategy_rows, checkmate_payload, "by_strategy")

        return {
            "schema_version": 2,
            "boot_id": self.boot_id,
            "ml_status": _build_ml_status(live, all_trades, gate_funnel, self.store),
            "ts_ms": now_ms(),
            "utc_iso": now_utc().strftime("%H:%M:%S UTC"),
            "ist_iso": now_ist().strftime("%H:%M:%S IST"),
            "utc_day": today_utc,
            "code_changed": bool(changed_files),
            "changed_files": changed_files[:5],
            "latest_digest": latest_digest_meta(self.digests_dir),
            "session_regime": _compute_session_regime(manifests),
            "funding_telemetry": _compute_funding_telemetry(market_map, positions, usd_inr_rate=live_fx),
            "options_telemetry": live.get("options_telemetry")
            or [
                {
                    "underlying": u,
                    "strike": 0.0,
                    "ce_symbol": "—",
                    "pe_symbol": "—",
                    "ce_mark": None,
                    "pe_mark": None,
                    "expiry_iso": "",
                    "hours_to_expiry": None,
                    "hours_to_roll_cutoff": None,
                }
                for u in OPTIONS_ENABLED_UNDERLYINGS
            ],
            "feed": live.get("feed") or {"connected": False, "last_msg_ts_ms": 0, "reconnect_count": 0},
            "paper_research": live.get("research") or {},
            "market": market_map,
            "scanner": scanner_rows,
            "risk": risk,
            "gate_funnel": gate_funnel,
            "cluster_exposure": self._collect_cluster_exposure(positions),
            "kpis": {
                "trades_count": total_trades_all,
                "total_trades_all_time": total_trades_all,
                "day_wins": day_stats["wins"],
                "day_losses": day_stats["losses"],
                "day_win_rate_pct": round((day_stats["wins"] / day_closed_total) * 100.0) if day_closed_total else 0,
                "day_max_dd": round(day_stats["max_dd"], 2),
                "win_rate_pct": win_rate,
                "profit_factor": pf,
                "total_charges_inr": round(totals["charges"], 2),
                "total_funding_inr": round(totals["funding"], 2),
                "day_charges_inr": round(day_stats["charges"], 2),
                "day_funding_inr": round(day_stats["funding"], 2),
                "day_by_type": agg["day_by_type"],
                "open_positions_count": len(positions),
                "desk_streak": _compute_desk_streak(all_trades, scanner_rows),
                "universe_counts": {
                    "total": len(SUPPORTED_UNDERLYINGS),
                    "crypto": len(CRYPTO_UNDERLYINGS),
                    "rwa": len(RWA_UNDERLYINGS),
                    "paper_strats": len(paper_strats),
                    "paper_fut": sum(
                        1 for s in paper_strats if str(s.get("instrument_type") or "FUTURES").upper() != "OPTIONS"
                    ),
                    "paper_opt": sum(
                        1 for s in paper_strats if str(s.get("instrument_type") or "").upper() == "OPTIONS"
                    ),
                    "shadow_strats": len(shadow_strats),
                },
            },
            "positions": positions,
            "shadow_positions": live.get("shadow_positions") or [],
            "shadow_trades": shadow_trades,
            "checkmate_ml_v6": checkmate_payload,
            "shadow_open_count": (
                int(live["shadow_open_count"])
                if live.get("shadow_open_count") is not None
                else sum(int(v.get("open_positions") or 0) for v in shadow_open_map.values())
            ),
            "trades": trades,
            "strategies": manifests,
            "attribution": {
                "by_underlying": list(agg["by_underlying"].values()),
                "by_type": _finalize_slice_metrics(list(agg["by_type"].values()), total_trades_all),
                "by_strategy": by_strategy_rows,
                "by_exit": _finalize_slice_metrics(
                    sorted(agg["by_exit"].values(), key=lambda x: abs(x["net_pnl"]), reverse=True),
                    len(all_trades),
                ),
                "by_hour": _finalize_slice_metrics(
                    sorted(agg["by_hour"].values(), key=lambda x: x["hour"]),
                    total_trades_all,
                ),
                "hour_weekday": list(agg["hour_weekday"].values()),
                "daily_calendar": sorted(agg["daily_cal"].values(), key=lambda x: x["date"], reverse=True)[:35],
                "slippage_dist": agg["slip_buckets"],
                "go_no_go": go_no_go,
                "instrument_diagnostics": instrument_diagnostics,
                "diagnostics_summary_counts": diag_counts,
            },
            "mirror": mirror,
            "policy": _build_policy_dict(manifests),
            "fee_schedules": {
                "crypto_perp": "0.02% Maker / 0.05% Taker + 18% GST (0.059% taker all-in)",
                "gold_silver_perp": "0.01% Maker / 0.01% Taker + 18% GST (0.0118% all-in · XAUT/SLVON)",
                "crude_rwa_perp": "0.02% Maker / 0.02% Taker + 18% GST (0.0236% all-in · OILUSD)",
                "options_btc_eth_xaut": "0.01% on Spot Notional (capped at 3.5% premium) + 18% GST",
            },
        }

    def compute_trades_summary(
        self,
        *,
        book: str,
        range_key: str,
        group: str,
        instrument_type: str,
        qview: str,
        underlying: str,
        strategy: str,
        day: str,
    ) -> dict[str, Any]:
        if book.strip().upper() == "SHADOW":
            s_store = self.get_shadow_store()
            rows = s_store.query("SELECT * FROM trades ORDER BY closed_ts_ms DESC") if s_store is not None else []
        else:
            rows = self.store.query("SELECT * FROM trades ORDER BY closed_ts_ms DESC")

        now_t = now_ms()
        today_iso = utc_day_iso()
        rk = range_key.strip().upper()
        grp = group.strip().upper()
        itype_f = instrument_type.strip().upper()
        qv = qview.strip().upper()
        und_f = underlying.strip().upper()
        strat_f = strategy.strip()
        day_f = day.strip()

        outcomes = position_outcomes(rows)
        base_filtered: list[dict[str, Any]] = []
        for t in rows:
            closed_ms = int(t.get("closed_ts_ms") or 0)
            if not _trade_matches_time_filter(closed_ms, day_f=day_f, rk=rk, today_iso=today_iso, now_t=now_t):
                continue
            u = str(t.get("underlying") or "").upper()
            if grp != "ALL" and UNDERLYING_GROUP.get(u, "CRYPTO") != grp:
                continue
            if itype_f != "ALL" and str(t.get("instrument_type") or "FUTURES").upper() != itype_f:
                continue
            if not _trade_matches_qview(qv, outcomes.get(t["trade_id"]), float(t.get("slippage_bps") or 0.0)):
                continue
            base_filtered.append(t)

        und_agg, strat_agg = _aggregate_summary_buckets(base_filtered, outcomes)
        final_rows = [
            t
            for t in base_filtered
            if (und_f == "ALL" or str(t.get("underlying") or "").upper() == und_f)
            and (strat_f == "ALL" or str(t.get("strategy_id") or "") == strat_f)
        ]
        completed_final = [t for t in final_rows if outcomes.get(t["trade_id"]) is not None]
        n = len(completed_final)
        wins_n = sum(1 for t in completed_final if float(outcomes[t["trade_id"]]) > 0.0)
        return {
            "trades_count": n,
            "fills_count": len(final_rows),
            "net_pnl": round(sum(float(t.get("net_pnl") or 0.0) for t in final_rows), 2),
            "charges": round(sum(float(t.get("charges") or 0.0) for t in final_rows), 2),
            "wins": wins_n,
            "win_rate_pct": round((wins_n / n) * 100.0, 1) if n else 0.0,
            "avg_slip_bps": round(sum(float(t.get("slippage_bps") or 0.0) for t in completed_final) / n, 1)
            if n
            else 0.0,
            "by_underlying": und_agg,
            "by_strategy": strat_agg,
        }

    def compute_analytics_edge(self, dim: str, underlying: str) -> dict[str, Any]:
        dim_k = dim.strip()
        und_f = underlying.strip().upper()
        if und_f != "ALL":
            rows = self.store.query(
                "SELECT * FROM trades WHERE UPPER(underlying) = ? ORDER BY closed_ts_ms DESC",
                (und_f,),
            )
        else:
            rows = self.store.query("SELECT * FROM trades ORDER BY closed_ts_ms DESC")

        outcomes = position_outcomes(rows)
        count_fills = dim_k == "by_exit"
        buckets: dict[str, dict[str, Any]] = {}
        for t in rows:
            b = _edge_bucket_for_trade(buckets, t, dim_k)
            _record_perf_outcome(
                b,
                net=float(t.get("net_pnl") or 0.0),
                outcome=outcomes.get(t["trade_id"]),
                slip=float(t.get("slippage_bps") or 0.0),
                include_charges=False,
                count_fill=count_fills,
            )

        raw_list = list(buckets.values())
        if dim_k == "by_hour":
            raw_list.sort(key=lambda x: x["hour"])
        elif dim_k == "by_strategy":
            raw_list.sort(key=lambda x: x["net_pnl"], reverse=True)
        else:
            raw_list.sort(key=lambda x: abs(x["net_pnl"]), reverse=True)

        total_n = len(rows) if count_fills else len(outcomes)
        final_rows = _finalize_slice_metrics(raw_list, total_n)
        for r in final_rows:
            n_r = int(r.get("trades") or 0)
            r["win_rate_pct"] = round((int(r.get("wins") or 0) / n_r) * 100.0, 1) if n_r else 0.0
        live = self.state_provider() if self.state_provider is not None else {}
        cm_data = {
            **self.query_checkmate_ml_v6(market_map=live.get("market") or {}),
            "batch": live.get("checkmate_batch"),
        }
        _attach_model_predictions(final_rows, cm_data, dim_k)
        sc = cm_data.get("scorecard") or {}
        return {
            "dim": dim_k,
            "underlying": und_f,
            "total_trades": total_n,
            "rows": final_rows,
            "forecast_eval": {
                "standalone": sc.get("standalone") or {},
                "horizons": sc.get("horizons") or {},
                "by_coin": sc.get("by_coin") or {},
                "by_strategy": sc.get("by_strategy") or {},
                "cost_model": sc.get("cost_model") or {},
            },
        }

    def asset_ver(self, name: str) -> str:
        try:
            return str((STATIC_DIR / name).stat().st_mtime_ns)
        except OSError:
            return self.boot_id

    def render_index_html(self) -> str:
        rendered = (STATIC_DIR / "index.html").read_text(encoding="utf-8").replace("__CSRF_TOKEN__", self.csrf_token)
        for asset in ("dashboard.css", "charts.js", "dashboard.js", "checkmate.css", "checkmate.js"):
            rendered = rendered.replace(f"/static/{asset}", f"/static/{asset}?v={self.asset_ver(asset)}")
        non_static = [f for f in self.current_changed_files(force=True) if not f.endswith((".js", ".css", ".html"))]
        if non_static:
            files_lbl = ", ".join(non_static[:5])
            rendered = rendered.replace(
                'id="codeChangeBanner" class="code-change-banner hidden"',
                'id="codeChangeBanner" class="code-change-banner"',
            ).replace(
                "Code updated on disk — restart desk to apply changes.",
                f"Code updated on disk ({files_lbl}) — restart desk to apply changes.",
            )
        return rendered

    def render_trades_csv(self) -> str:
        rows = self.store.query("SELECT * FROM trades ORDER BY closed_ts_ms DESC")
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=_CSV_FIELDS, extrasaction="ignore")
        writer.writeheader()
        for r in rows:
            writer.writerow(r)
        return buf.getvalue()

    def load_trade_detail(self, trade_id: str, book: str) -> dict[str, Any]:
        tid = trade_id.strip()
        want_shadow = book.strip().upper() == "SHADOW"
        s_store = self.get_shadow_store()
        target_store = s_store if (want_shadow and s_store is not None) else self.store
        rows = target_store.query("SELECT * FROM trades WHERE trade_id = ? LIMIT 1", (tid,))
        if not rows and not want_shadow and s_store is not None:
            rows = s_store.query("SELECT * FROM trades WHERE trade_id = ? LIMIT 1", (tid,))
            if rows:
                target_store = s_store
        if not rows:
            raise HTTPException(status_code=404, detail=f"Trade not found: {tid}")
        tr = dict(rows[0])
        total_chg = float(tr.get("charges") or 0.0)
        base_fee = round(total_chg / 1.18, 2)
        tr["base_fee_inr"] = base_fee
        tr["gst_inr"] = round(total_chg - base_fee, 2)
        e_oid = str(tr.get("entry_order_id") or "").strip()
        x_oid = str(tr.get("exit_order_id") or "").strip()
        if e_oid or x_oid:
            matched_orders = target_store.query(
                "SELECT * FROM orders WHERE order_id IN (?, ?) ORDER BY ts_ms ASC, rowid ASC",
                (e_oid or x_oid, x_oid or e_oid),
            )
        else:
            opened = int(tr.get("opened_ts_ms") or 0)
            closed = int(tr.get("closed_ts_ms") or 0)
            ikey = str(tr.get("instrument_key") or "")
            matched_orders = target_store.query(
                "SELECT * FROM orders WHERE instrument_key = ? AND ts_ms BETWEEN ? AND ? "
                "ORDER BY ts_ms ASC, rowid ASC LIMIT 10",
                (ikey, max(0, opened - 5_000), closed + 5_000),
            )
        return {"trade": tr, "orders": matched_orders}

    async def stream_events(self, request: Request) -> Any:
        try:
            sse_interval = max(1.0, float(os.getenv("DASHBOARD_SSE_INTERVAL_SEC", "3.0")))
        except ValueError:
            sse_interval = 3.0
        while not self.restarting:
            if await request.is_disconnected():
                break
            snap = await asyncio.to_thread(self.get_cached_snapshot)
            yield f"data: {json.dumps(snap)}\n\n"
            await asyncio.sleep(sse_interval)

    def load_latest_digest(self) -> dict[str, Any]:
        archive = list_digests(self.digests_dir, limit=30)
        latest = load_digest(self.digests_dir, archive[0]["digest_id"]) if archive else None
        return {"latest": latest, "archive": archive}

    def read_logs(self, lines: int) -> dict[str, Any]:
        n = max(10, min(400, int(lines)))
        logs_dir = (ROOT_DIR / "logs").resolve()
        err_path = (logs_dir / "com.raj.crypto-v2.desk.err.log").resolve()
        out_path = (logs_dir / "com.raj.crypto-v2.desk.out.log").resolve()

        def _tail(p: Path) -> list[str]:
            if p.parent != logs_dir or not p.is_file():
                return []
            try:
                return p.read_text(encoding="utf-8", errors="replace").splitlines()[-n:]
            except OSError:
                return []

        return {
            "err_lines": _tail(err_path),
            "out_lines": _tail(out_path),
            "err_file": err_path.name,
            "out_file": out_path.name,
        }

    async def toggle_strategy(self, strategy_id: str, body: dict[str, Any]) -> dict[str, Any]:
        if strategy_id in self.frozen_strategies:
            raise HTTPException(status_code=423, detail=f"{strategy_id} is freeze-locked")
        async with self.get_strategy_lock(strategy_id):
            path = self.safe_toml_path(strategy_id)
            raw = tomllib.loads(path.read_text(encoding="utf-8"))
            target = bool(body["enabled"]) if "enabled" in body else (not bool(raw.get("enabled", True)))
            raw["enabled"] = target
            backup = self.snapshots_dir / f"{strategy_id}_{datetime.now(UTC).strftime('%Y%m%d_%H%M%S')}.toml"
            shutil.copy2(path, backup)
            _write_validated_toml(path, _dump_manifest_toml(raw), strategy_id)
            self.invalidate_manifest_cache()
            reconcile_info = self.command_handler("reconcile_plugins", {}) if self.command_handler is not None else {}
            self.invalidate_snapshot_cache()
            return {
                "status": "ok",
                "strategy_id": strategy_id,
                "enabled": target,
                "snapshot": backup.name,
                "reconcile": reconcile_info,
            }

    def pause_instrument(self, underlying: str, body: dict[str, Any]) -> dict[str, Any]:
        handler = self.require_command_handler()
        u = underlying.upper().strip()
        if u not in SUPPORTED_UNDERLYINGS:
            raise HTTPException(status_code=404, detail=f"Unsupported instrument: {u}")
        payload: dict[str, Any] = {"underlying": u}
        if "paused" in body:
            payload["paused"] = bool(body["paused"])
        res = handler("pause_instrument", payload)
        self.invalidate_snapshot_cache()
        return res

    def restart_desk(self) -> dict[str, Any]:
        if self.restarting:
            return {"status": "restarting"}
        handler = self.require_command_handler()
        try:
            result = handler("restart_desk", {})
        except OSError as exc:
            raise HTTPException(status_code=503, detail="Could not signal desk supervisor") from exc
        if result.get("status") != "restarting":
            raise HTTPException(status_code=503, detail=result.get("detail") or "Restart unavailable")
        self.restarting = True
        return result


def _register_core_routes(app: FastAPI, rt: _DashboardRuntime) -> None:
    @app.get("/", response_class=HTMLResponse)
    async def index() -> HTMLResponse:
        return HTMLResponse(
            rt.render_index_html(),
            headers={"Cache-Control": "no-store, no-cache, must-revalidate", "Pragma": "no-cache"},
        )

    @app.get("/api/boot")
    async def api_boot() -> JSONResponse:
        return JSONResponse(
            {"boot_id": rt.boot_id, "status": "restarting" if rt.restarting else "ok"},
            headers={"Cache-Control": "no-store"},
        )

    @app.get("/api/health")
    async def api_health() -> JSONResponse:
        snap = await asyncio.to_thread(rt.get_cached_snapshot)
        return JSONResponse(
            {
                "status": "ok",
                "boot_id": rt.boot_id,
                "desk": "delta-india-crypto-v2",
                "port": 8503,
                "utc_iso": snap["utc_iso"],
                "ist_iso": snap["ist_iso"],
                "feed_connected": bool(snap["feed"].get("connected")),
                "strategies_count": len(snap["strategies"]),
                "open_positions": len(snap["positions"]),
            }
        )

    @app.get("/api/state")
    async def api_state() -> JSONResponse:
        return JSONResponse(await asyncio.to_thread(rt.get_cached_snapshot))

    @app.get("/api/gate-funnel")
    async def api_gate_funnel(range: str = "ALL") -> JSONResponse:
        return JSONResponse(await asyncio.to_thread(rt.build_gate_funnel, range))

    @app.get("/api/stream")
    async def api_stream(request: Request) -> StreamingResponse:
        return StreamingResponse(rt.stream_events(request), media_type="text/event-stream")


def _register_analytics_routes(app: FastAPI, rt: _DashboardRuntime) -> None:
    @app.get("/api/trades/summary")
    async def api_trades_summary(
        book: str = "PAPER",
        range: str = "ALL",
        group: str = "ALL",
        type: str = "ALL",
        qview: str = "",
        underlying: str = "ALL",
        strategy: str = "ALL",
        day: str = "",
    ) -> JSONResponse:
        """Canonical SQLite-backed trade KPI & drill-down aggregation over full history (zero LIMIT 500 drift)."""
        result = await asyncio.to_thread(
            rt.compute_trades_summary,
            book=book,
            range_key=range,
            group=group,
            instrument_type=type,
            qview=qview,
            underlying=underlying,
            strategy=strategy,
            day=day,
        )
        return JSONResponse(result)

    @app.get("/api/analytics/edge")
    async def api_analytics_edge(dim: str = "by_strategy", underlying: str = "ALL") -> JSONResponse:
        """Canonical full-history Edge Explorer slicing backed by SQLite + _finalize_slice_metrics (B-02)."""
        return JSONResponse(await asyncio.to_thread(rt.compute_analytics_edge, dim, underlying))

    @app.get("/api/digest/latest")
    async def api_digest_latest() -> JSONResponse:
        return JSONResponse(await asyncio.to_thread(rt.load_latest_digest))

    @app.get("/api/digest/{digest_id}")
    async def api_digest_by_id(digest_id: str) -> JSONResponse:
        d = await asyncio.to_thread(load_digest, rt.digests_dir, digest_id)
        if d is None:
            raise HTTPException(status_code=404, detail=f"Digest not found: {digest_id}")
        return JSONResponse({"digest": d})

    @app.post("/api/digest/generate")
    async def api_digest_generate(request: Request) -> JSONResponse:
        rt.require_csrf(request)
        cur_mtimes = _scan_code_mtimes(ROOT_DIR)
        code_changed = any(rt.boot_mtimes.get(k) != v for k, v in cur_mtimes.items())
        live = rt.state_provider() if rt.state_provider is not None else {}
        digest = await asyncio.to_thread(
            generate_24h_digest,
            rt.store,
            research=live.get("research"),
            digests_dir=rt.digests_dir,
            logs_dir=ROOT_DIR / "logs",
            capital_pool=DEFAULT_CAPITAL_POOL,
            frozen_strategies=sorted(rt.frozen_strategies),
            code_changed=code_changed,
            trigger="manual",
        )
        return JSONResponse({"status": "ok", "digest": digest, "archive": list_digests(rt.digests_dir, limit=30)})

    @app.get("/api/trades.csv")
    async def api_trades_csv() -> PlainTextResponse:
        return PlainTextResponse(
            await asyncio.to_thread(rt.render_trades_csv),
            media_type="text/csv",
            headers={"Content-Disposition": 'attachment; filename="delta_crypto_trades.csv"'},
        )

    @app.get("/api/trade/{trade_id}")
    async def api_trade_detail(trade_id: str, book: str = "PAPER") -> JSONResponse:
        return JSONResponse(rt.load_trade_detail(trade_id, book))

    @app.get("/api/logs")
    async def api_logs(lines: int = 120) -> JSONResponse:
        return JSONResponse(rt.read_logs(lines))


def _register_control_routes(app: FastAPI, rt: _DashboardRuntime) -> None:
    @app.post("/api/strategies/{strategy_id}/toggle")
    async def api_toggle_strategy(strategy_id: str, request: Request) -> JSONResponse:
        rt.require_csrf(request)
        body = await rt.read_json_dict(request, allow_empty=True)
        return JSONResponse(await rt.toggle_strategy(strategy_id, body))

    @app.post("/api/plugins/reconcile")
    async def api_reconcile_plugins(request: Request) -> JSONResponse:
        rt.require_csrf(request)
        handler = rt.require_command_handler()
        async with rt.reconcile_lock:
            rt.invalidate_manifest_cache()
            res = handler("reconcile_plugins", {})
            rt.invalidate_snapshot_cache()
            return JSONResponse(res)

    @app.post("/api/instrument/{underlying}/pause")
    async def api_pause_instrument(underlying: str, request: Request) -> JSONResponse:
        rt.require_csrf(request)
        body = await rt.read_json_dict(request, allow_empty=True)
        return JSONResponse(rt.pause_instrument(underlying, body))

    @app.post("/api/positions/{position_id}/close")
    async def api_close_position(position_id: str, request: Request) -> JSONResponse:
        rt.require_csrf(request)
        res = rt.require_command_handler()("close_position", {"position_id": position_id})
        rt.invalidate_snapshot_cache()
        return JSONResponse(res)

    @app.post("/api/control/halt")
    async def api_halt(request: Request) -> JSONResponse:
        rt.require_csrf(request)
        body = await rt.read_json_dict(request, allow_empty=True)
        res = rt.require_command_handler()("set_halted", {"halted": bool(body.get("halted", True))})
        rt.invalidate_snapshot_cache()
        return JSONResponse(res)

    @app.post("/api/control/flatten")
    async def api_flatten(request: Request) -> JSONResponse:
        rt.require_csrf(request)
        res = rt.require_command_handler()("flatten_all", {})
        rt.invalidate_snapshot_cache()
        return JSONResponse(res)

    @app.post("/api/control/restart")
    async def api_restart_desk(request: Request) -> JSONResponse:
        rt.require_csrf(request)
        return JSONResponse(rt.restart_desk())

    @app.post("/api/mirror/toggle")
    async def api_mirror_toggle(request: Request) -> JSONResponse:
        rt.require_csrf(request)
        body = await rt.read_json_dict(request, allow_empty=True)
        res = rt.require_command_handler()("mirror_toggle", {"paused": bool(body.get("paused", True))})
        rt.invalidate_snapshot_cache()
        return JSONResponse(res)

    @app.post("/api/mirror/sync-wallet")
    async def api_mirror_sync(request: Request) -> JSONResponse:
        rt.require_csrf(request)
        res = await asyncio.to_thread(rt.require_command_handler(), "mirror_sync", {})
        rt.invalidate_snapshot_cache()
        return JSONResponse(res)


def create_app(
    store: DeskStore,
    *,
    plugins_dir: Path,
    state_provider: Callable[[], dict[str, Any]] | None = None,
    command_handler: Callable[[str, dict[str, Any]], dict[str, Any]] | None = None,
    lifespan: Any = None,
) -> FastAPI:
    """Create the Delta Exchange India 24/7 Cockpit FastAPI application."""
    app = FastAPI(
        title="Delta Exchange India 24/7 Quant Cockpit",
        version="2.1.0",
        lifespan=lifespan,
    )
    rt = _DashboardRuntime(
        store,
        plugins_dir=plugins_dir,
        state_provider=state_provider,
        command_handler=command_handler,
    )

    @app.middleware("http")
    async def security_headers(request: Request, call_next: Any) -> Any:
        denied = _check_request_auth(request)
        if denied is not None:
            return denied
        response = await call_next(request)
        if request.method not in ("GET", "HEAD", "OPTIONS"):
            rt.invalidate_snapshot_cache()
        response.headers["Content-Security-Policy"] = CSP_POLICY
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["Referrer-Policy"] = "no-referrer"
        if request.url.path == "/" or request.url.path.startswith("/static/"):
            response.headers["Cache-Control"] = "no-store, max-age=0"
        return response

    _register_core_routes(app, rt)
    _register_analytics_routes(app, rt)
    _register_control_routes(app, rt)

    if STATIC_DIR.is_dir():
        app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    return app
