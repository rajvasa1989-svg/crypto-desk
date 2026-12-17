"""Layer 4: Bayesian PaperBrain, Observation-Only Logistic OutcomeModel, and 1R/50% Profit-Lock Replay Engine.

Ported and adapted from the reference TypeScript architecture for Delta Exchange India:
  - ``ObservationOutcomeModel``: 12-feature pooled online logistic regression (observation-only,
    zero veto or sizing authority) with Brier score tracking vs. a ``Beta(4,4)`` baseline.
  - ``PaperBrain``:
    * Records deduplicated intratrade quote/stop/target/funding snapshots in ``brain_ticks``
      (auto-trimmed at 1,000,000 rows), entry model state in ``brain_entries``, and
      midpoint-filtered quote conflicts in ``brain_conflicts``.
    * Computes ``Beta(4,4)`` per-strategy win estimates over the latest 60 usable outcomes
      and verified-only adaptive risk-cap reduction (0.9x if WR < 45% & net/lot < 0 after
      >= 8 verified closes; 0.8x if < 35%; never > 1.0x).
    * Replays completed baseline positions against a 1R/50% peak-retracement profit lock
      using exact recorded bid/ask quotes, Delta fees + 18% GST, funding, and partial fills.
      Activates the lock only after >= 25 clean baseline replays, >= 8 improvements, and
      ``mean(deltaR) - 2 * SE > 0.03R``, while keeping every 5th entry on baseline as control.
    * Persists a ``Pause adjustments`` kill switch across restarts and respects strategy freeze.
"""

from __future__ import annotations

import json
import math
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from core.models import BookSnapshot, ContractSpec, Position
from core.store import DeskStore
from execution.paper_broker import calculate_delta_charges
from feed.market_flow import FlowSnapshot

BRAIN_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS brain_entries (
    id TEXT PRIMARY KEY,
    ts INTEGER NOT NULL,
    data TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS brain_ticks (
    id TEXT NOT NULL,
    ts INTEGER NOT NULL,
    quote INTEGER NOT NULL,
    mark REAL NOT NULL,
    bid REAL NOT NULL,
    ask REAL NOT NULL,
    stop REAL NOT NULL,
    target REAL NOT NULL,
    qty INTEGER NOT NULL,
    fees REAL NOT NULL,
    funding REAL NOT NULL,
    fx REAL NOT NULL,
    action TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS brain_order ON brain_ticks (id, ts);

CREATE TABLE IF NOT EXISTS brain_conflicts (
    id TEXT NOT NULL,
    ts INTEGER NOT NULL,
    raw REAL NOT NULL,
    used REAL NOT NULL,
    PRIMARY KEY (id, ts)
);

CREATE TABLE IF NOT EXISTS brain_trials (
    id TEXT PRIMARY KEY,
    ts INTEGER NOT NULL,
    data TEXT NOT NULL
);
"""


def _pb_clip(val: float) -> float:
    return max(-1.0, min(1.0, float(val))) if math.isfinite(val) else 0.0


class ObservationOutcomeModel:
    """Observation-only 12-feature pooled online logistic regression with Brier score tracking.

    Strictly passive: never vetoes trades, never resizes lots, and never modifies stops.
    """

    def __init__(self) -> None:
        self._weights: list[float] = [0.0] * 12
        self._n: int = 0
        self._wins: int = 0
        self._model_loss: float = 0.0
        self._baseline_loss: float = 0.0

    def predict(
        self,
        *,
        side: str,
        entry_price: float,
        stop_price: float,
        target_price: float,
        confidence: float = 0.7,
        spread_bps: float = 0.0,
        atr: float = 0.0,
        flow: FlowSnapshot | None = None,
    ) -> dict[str, Any]:
        side_sign = 1.0 if side.upper() == "BUY" else -1.0
        risk = max(abs(entry_price - stop_price), 1e-9)
        verified = flow if (flow is not None and flow.ready) else None
        inputs = [
            1.0,
            side_sign,
            _pb_clip((float(confidence) - 0.7) * 3.0),
            _pb_clip(float(spread_bps) / 25.0),
            _pb_clip((risk / max(entry_price, 1e-9)) * 40.0),
            _pb_clip((abs(target_price - entry_price) / risk) / 4.0),
            _pb_clip(float(atr) / risk),
            1.0 if verified is not None else 0.0,
            _pb_clip(side_sign * float(verified.move or 0.0) * 100.0) if verified is not None else 0.0,
            _pb_clip(float(verified.oi_change or 0.0) * 100.0) if verified is not None else 0.0,
            _pb_clip(
                float(verified.ratio if verified.ratio is not None else 1.0) - 1.0
            )
            if verified is not None
            else 0.0,
            _pb_clip(side_sign * float(verified.imbalance or 0.0)) if verified is not None else 0.0,
        ]
        score = sum(x * w for x, w in zip(inputs, self._weights, strict=True))
        score = max(-30.0, min(30.0, score))
        prob = 1.0 / (1.0 + math.exp(-score))
        baseline = (self._wins + 4.0) / (self._n + 8.0)
        return {
            "version": 2,
            "inputs": [round(x, 6) for x in inputs],
            "trained": self._n,
            "probability": round(prob, 6),
            "baseline": round(baseline, 6),
        }

    def observe(self, forecast: dict[str, Any], net_pnl_inr: float) -> None:
        if not isinstance(forecast, dict) or not math.isfinite(net_pnl_inr):
            return
        ver = int(forecast.get("version") or 0)
        raw_inputs = list(forecast.get("inputs") or [])
        if ver == 1 and len(raw_inputs) == 7:
            raw_inputs = [*raw_inputs, 0.0, 0.0, 0.0, 0.0, 0.0]
            ver = 2
        if ver != 2 or len(raw_inputs) != len(self._weights):
            return
        inputs = [float(x) for x in raw_inputs]
        if not all(math.isfinite(x) and abs(x) <= 1.0001 for x in inputs):
            return
        prob = float(forecast.get("probability", -1.0))
        base = float(forecast.get("baseline", -1.0))
        if not (0.0 <= prob <= 1.0 and 0.0 <= base <= 1.0):
            return

        y = 1.0 if float(net_pnl_inr) > 0.0 else 0.0
        self._model_loss += (prob - y) ** 2
        self._baseline_loss += (base - y) ** 2

        score = sum(x * w for x, w in zip(inputs, self._weights, strict=True))
        score = max(-30.0, min(30.0, score))
        err = y - (1.0 / (1.0 + math.exp(-score)))
        lr = 0.12 / math.sqrt(1.0 + (self._n / 30.0))
        self._weights = [
            w + lr * (err * x - (0.01 * w if idx > 0 else 0.0))
            for idx, (w, x) in enumerate(zip(self._weights, inputs, strict=True))
        ]
        self._n += 1
        self._wins += int(y)

    def summary(self) -> dict[str, Any]:
        brier = round(self._model_loss / self._n, 5) if self._n else None
        base_brier = round(self._baseline_loss / self._n, 5) if self._n else None
        skill = (
            round(base_brier - brier, 5)
            if (brier is not None and base_brier is not None)
            else None
        )
        return {
            "mode": "observe",
            "trained": self._n,
            "brier": brier,
            "baseline_brier": base_brier,
            "skill_vs_baseline": skill,
            "beats_baseline": bool(skill is not None and skill > 0.0),
        }


@dataclass(frozen=True, slots=True)
class StrategyBrainPlan:
    """Bayesian Beta(4,4) win-rate estimate, adaptive risk cap multiplier, and profit-lock decision."""

    samples: int
    eligible: int
    probability: float
    verified_probability: float
    factor: float
    lock: float
    paired: int
    mean_delta_r: float
    lower_delta_r: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "samples": self.samples,
            "eligible": self.eligible,
            "probability": round(self.probability, 4),
            "verified_probability": round(self.verified_probability, 4),
            "factor": self.factor,
            "lock": self.lock,
            "paired": self.paired,
            "mean_delta_r": round(self.mean_delta_r, 4),
            "lower_delta_r": round(self.lower_delta_r, 4),
        }


def compute_bayesian_plan(
    history: list[dict[str, Any]],
    trials: list[dict[str, Any]],
) -> StrategyBrainPlan:
    """Compute Beta(4,4) win rate, adaptive risk-cap reduction, and 1R/50% lock promotion gate."""
    invalid_ids = {str(t["id"]) for t in trials if not t.get("clean")}
    sample = [row for row in history if str(row["id"]) not in invalid_ids][:60]
    wins = sum(1 for row in sample if float(row["net"]) > 0.0)
    probability = (4.0 + wins) / (8.0 + len(sample))

    verified_ids = {str(t["id"]) for t in trials if t.get("clean")}
    valid = [row for row in sample if str(row["id"]) in verified_ids]
    eligible = len(valid)
    v_wins = sum(1 for row in valid if float(row["net"]) > 0.0)
    verified_prob = (4.0 + v_wins) / (8.0 + eligible)

    per_lot = sum(float(row["net"]) / max(1, int(row["qty"])) for row in valid)
    if eligible >= 8 and per_lot < 0.0 and verified_prob < 0.45:
        factor = 0.8 if verified_prob < 0.35 else 0.9
    else:
        factor = 1.0

    paired = [t for t in trials if t.get("clean") and t.get("baseline")][:60]
    n = len(paired)
    mean_dr = sum(float(t["delta_r"]) for t in paired) / max(n, 1)
    var_dr = sum((float(t["delta_r"]) - mean_dr) ** 2 for t in paired) / max(n - 1, 1)
    lower_dr = mean_dr - 2.0 * math.sqrt(var_dr / max(n, 1))
    improvements = sum(1 for t in paired if float(t["delta_r"]) > 0.0)

    # Every 5th eligible entry stays on baseline as an ongoing control observation
    lock = (
        0.5
        if ((len(history) + 1) % 5 != 0 and n >= 25 and lower_dr > 0.03 and improvements >= 8)
        else 0.0
    )
    return StrategyBrainPlan(
        samples=len(sample),
        eligible=eligible,
        probability=probability,
        verified_probability=verified_prob,
        factor=factor,
        lock=lock,
        paired=n,
        mean_delta_r=mean_dr,
        lower_delta_r=lower_dr,
    )


def replay_position_profit_lock(
    entry: dict[str, Any],
    ticks: Iterable[dict[str, Any]],
    outcome: dict[str, Any],
    partials: list[dict[str, Any]],
    *,
    spec: ContractSpec | None = None,
) -> dict[str, Any]:
    """Replay recorded intratrade ticks to test a 1R/50% peak-retracement profit lock.

    Disqualifies paths (``clean=False``) with non-finite fields, invalid books, >15s tick gaps,
    >10s stale quotes, inconsistent quantity transitions, or missing EXIT observation.
    """
    p = entry.get("p") or {}
    side = str(p.get("side") or "BUY").upper()
    sign = 1.0 if side == "BUY" else -1.0
    entry_px = float(p.get("entry_price") or 0.0)
    init_stop = float(p.get("initial_stop_price") or p.get("stop_price") or 0.0)
    orig_qty = int(p.get("qty") or 0)
    cv = float(p.get("contract_value") or 1.0)
    opened_ts = int(p.get("opened_ts_ms") or 0)
    risk = abs(entry_px - init_stop)

    actual_net = float(outcome.get("net") or 0.0)
    outcome_qty = int(outcome.get("qty") or 0)
    closed_ts = int(outcome.get("closed") or 0)

    high = 0.0
    alternative = actual_net
    hit_ts: int | None = None
    count = 0
    last_ts = opened_ts
    fx = 85.0
    clean = risk > 0.0 and orig_qty > 0 and outcome_qty == orig_qty
    prev_qty = orig_qty
    action = ""

    for t in ticks:
        vals = (
            t.get("ts"),
            t.get("quote"),
            t.get("bid"),
            t.get("ask"),
            t.get("fx"),
            t.get("fees"),
            t.get("funding"),
            t.get("mark"),
            t.get("qty"),
        )
        if not all(v is not None and math.isfinite(float(v)) for v in vals):
            clean = False
            break
        ts = int(t["ts"])
        quote = int(t["quote"])
        bid = float(t["bid"])
        ask = float(t["ask"])
        mark = float(t["mark"])
        qty = int(t["qty"])
        fees = float(t["fees"])
        funding = float(t["funding"])
        cur_fx = float(t["fx"])
        cur_action = str(t.get("action") or "")

        # FIX-39: Validate quantity transition against cur_action (not previous tick's action)
        if (
            qty <= 0
            or (cur_action == "PARTIAL_EXIT" and qty >= prev_qty)
            or (cur_action not in {"", "PARTIAL_EXIT"} and qty != prev_qty)
            or action == "EXIT"
        ):
            clean = False
        prev_qty = qty
        action = cur_action

        if (
            quote <= 0
            or ts < last_ts
            or (ts - last_ts) > 15_000
            or (ts - quote) > 10_000
            or quote > (ts + 1_000)
            or bid <= 0.0
            or ask < bid
            or mark <= 0.0
            or cur_fx <= 0.0
        ):
            clean = False
        last_ts = ts
        if count == 0:
            fx = cur_fx
        count += 1

        move = sign * (mark - entry_px)
        if hit_ts is None and high >= risk and move <= (high * 0.5):
            hit_ts = ts
            # Reprice on the closing side using live recorded bid/ask
            exit_px = bid if sign == 1.0 else ask
            gross_inr = sign * (exit_px - entry_px) * qty * cv * cur_fx
            eff_spec = spec or ContractSpec(
                instrument_key=str(p.get("instrument_key") or ""),
                exchange="DELTA_INDIA",
                underlying=str(p.get("underlying") or "BTC").upper(),
                trading_symbol=str(p.get("instrument_key") or "BTCUSD").split(":", 1)[-1],
                instrument_type="FUTURES",
                contract_value=cv,
            )
            exit_ch = calculate_delta_charges(
                spec=eff_spec,
                fill_price=exit_px,
                qty=qty,
                usd_inr_rate=cur_fx,
                is_maker=False,
            )
            banked = sum(float(x["net"]) for x in partials if int(x["ts"]) < ts)
            alternative = round(banked + gross_inr - fees - exit_ch.total_charges_inr + funding, 2)
        if move > high:
            high = move

    clean = clean and count > 0 and last_ts == closed_ts and action == "EXIT"
    denom = max(1.0, risk * orig_qty * cv * fx)
    return {
        "id": str(outcome.get("id") or ""),
        "strategy": str(outcome.get("strategy") or ""),
        "ticks": count,
        "net": round(actual_net, 2),
        "alternative": round(alternative, 2),
        "delta_r": round((alternative - actual_net) / denom, 5),
        "hit": hit_ts,
        "clean": clean,
        "baseline": float(entry.get("lock") or 0.0) == 0.0,
    }


class PaperBrain:
    """SQLite-backed Bayesian paper learning, intratrade path recorder, and replay gate."""

    MAX_TICKS: int = 1_000_000
    TRIM_BATCH: int = 10_000

    def __init__(self, store: DeskStore, *, usd_inr_rate: float = 85.0, spec_resolver: Any = None) -> None:
        self.store = store
        self.usd_inr_rate = float(usd_inr_rate)
        self._spec_resolver = spec_resolver
        self.enabled: bool = True
        self._predictor = ObservationOutcomeModel()
        self._models: dict[str, StrategyBrainPlan] = {}
        self._last_tick_key: dict[str, str] = {}
        self._active: dict[str, dict[str, Any]] = {}
        self._recent_trials: list[dict[str, Any]] = []
        self._tick_count: int = 0
        self._latest_ts_ms: int = 0
        self._conflict_count: int = 0
        self._error: str = ""
        self._init_tables()
        self._hydrate_enabled_flag()

    def _init_tables(self) -> None:
        with self.store._lock, self.store.connect() as conn:
            conn.executescript(BRAIN_SCHEMA_SQL)

    def _hydrate_enabled_flag(self) -> None:
        try:
            rows = self.store.query(
                "SELECT value_json FROM risk_state WHERE key = ? LIMIT 1",
                ("paper_brain_enabled",),
            )
            if rows:
                val = json.loads(str(rows[0]["value_json"]))
                if isinstance(val, dict) and "enabled" in val:
                    self.enabled = bool(val["enabled"])
                elif isinstance(val, bool):
                    self.enabled = val
        except Exception:
            pass

    def set_enabled(self, enabled: bool, *, ts_ms: int) -> bool:
        self.enabled = bool(enabled)
        try:
            self.store.execute(
                "INSERT OR REPLACE INTO risk_state (key, value_json, updated_ts_ms) VALUES (?, ?, ?)",
                ("paper_brain_enabled", json.dumps({"enabled": self.enabled}), int(ts_ms)),
            )
        except Exception as exc:
            self._error = str(exc)[:180]
        return self.enabled

    def reset(self) -> None:
        self._error = ""
        with self.store._lock, self.store.connect() as conn:
            conn.executescript(
                "DELETE FROM brain_conflicts; DELETE FROM brain_entries; "
                "DELETE FROM brain_ticks; DELETE FROM brain_trials;"
            )
        self._models.clear()
        self._active.clear()
        self._last_tick_key.clear()
        self._recent_trials.clear()
        self._tick_count = 0
        self._conflict_count = 0
        self._latest_ts_ms = 0
        self._predictor = ObservationOutcomeModel()

    def plan(self, strategy_id: str, *, frozen: bool = False) -> StrategyBrainPlan:
        model = self._models.get(strategy_id) or compute_bayesian_plan([], [])
        if self.enabled and not frozen and not self._error:
            return model
        return StrategyBrainPlan(
            samples=model.samples,
            eligible=model.eligible,
            probability=model.probability,
            verified_probability=model.verified_probability,
            factor=1.0,
            lock=0.0,
            paired=model.paired,
            mean_delta_r=model.mean_delta_r,
            lower_delta_r=model.lower_delta_r,
        )

    def forecast(
        self,
        *,
        side: str,
        entry_price: float,
        stop_price: float,
        target_price: float,
        confidence: float = 0.7,
        spread_bps: float = 0.0,
        atr: float = 0.0,
        flow: FlowSnapshot | None = None,
    ) -> dict[str, Any]:
        return self._predictor.predict(
            side=side,
            entry_price=entry_price,
            stop_price=stop_price,
            target_price=target_price,
            confidence=confidence,
            spread_bps=spread_bps,
            atr=atr,
            flow=flow,
        )

    def record_entry(
        self,
        pos: Position,
        *,
        plan: StrategyBrainPlan,
        forecast: dict[str, Any] | None = None,
        base_risk_inr: float = 0.0,
    ) -> dict[str, Any]:
        sl_pct = float(pos.exit_plan.sl_pct) if (pos.exit_plan and pos.exit_plan.sl_pct > 0.0) else 0.0
        init_stop = (
            round(pos.entry_price * (1.0 - sl_pct), 6)
            if pos.side.upper() == "BUY"
            else round(pos.entry_price * (1.0 + sl_pct), 6)
        ) if sl_pct > 0.0 else float(pos.stop_price or pos.entry_price)
        entry_payload: dict[str, Any] = {
            "p": {
                "position_id": pos.position_id,
                "instrument_key": pos.instrument_key,
                "strategy_id": pos.strategy_id,
                "underlying": pos.underlying,
                "side": pos.side,
                "qty": pos.qty,
                "entry_price": pos.entry_price,
                "stop_price": pos.stop_price,
                "initial_stop_price": init_stop,
                "target_price": pos.target_price,
                "contract_value": pos.contract_value,
                "opened_ts_ms": pos.opened_ts_ms,
            },
            "forecast": forecast,
            "factor": plan.factor,
            "lock": plan.lock,
            "samples": plan.samples,
            "probability": round(plan.probability, 4),
            "base_risk": round(float(base_risk_inr or pos.initial_risk_inr), 2),
        }
        try:
            self.store.execute(
                "INSERT OR REPLACE INTO brain_entries (id, ts, data) VALUES (?, ?, ?)",
                (pos.position_id, int(pos.opened_ts_ms), json.dumps(entry_payload, separators=(",", ":"))),
            )
            self._active[pos.position_id] = entry_payload
        except Exception as exc:
            self._error = str(exc)[:180]
        return entry_payload

    def profit_lock_for(self, position_id: str) -> float:
        if not self.enabled or self._error:
            return 0.0
        entry = self._active.get(position_id)
        if not entry:
            return 0.0
        return float(entry.get("lock") or 0.0)

    def can_scale_position(self, position_id: str, *, frozen: bool = False) -> bool:
        if not self.enabled or self._error or frozen:
            return False
        entry = self._active.get(position_id)
        if not entry or float(entry.get("factor") or 0.0) != 1.0:
            return False
        sid = str((entry.get("p") or {}).get("strategy_id") or "")
        return self.plan(sid, frozen=frozen).factor == 1.0

    def record_tick(
        self,
        pos: Position,
        *,
        book: BookSnapshot | None,
        used_price: float,
        raw_conflict_ltp: float | None,
        ts_ms: int,
        entry_charges: float,
        fx: float,
        action: str = "HOLD",
    ) -> None:
        if pos.instrument_type.upper() != "FUTURES":
            return
        bid = float(book.bid_prices[0]) if (book and book.bid_prices) else 0.0
        ask = float(book.ask_prices[0]) if (book and book.ask_prices) else 0.0
        quote_ts = int(book.ts_ms) if (book and book.ts_ms > 0 and bid > 0.0 and ask >= bid) else 0
        stop_px = float(pos.stop_price or 0.0)
        tgt_px = float(pos.target_price or 0.0)
        key = (
            f"{quote_ts}/{raw_conflict_ltp}/{used_price}/{bid}/{ask}/"
            f"{stop_px}/{tgt_px}/{pos.qty}/{pos.funding_accrued}/{fx}/{action}"
        )
        if self._last_tick_key.get(pos.position_id) == key and action == "HOLD":
            return
        try:
            with self.store._lock, self.store.connect() as conn:
                conn.execute(
                    "INSERT INTO brain_ticks VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        pos.position_id,
                        int(ts_ms),
                        quote_ts,
                        float(used_price),
                        bid,
                        ask,
                        stop_px,
                        tgt_px,
                        int(pos.qty),
                        float(entry_charges),
                        float(pos.funding_accrued or 0.0),
                        float(fx),
                        str(action),
                    ),
                )
                if raw_conflict_ltp is not None:
                    conn.execute(
                        "INSERT OR IGNORE INTO brain_conflicts VALUES (?, ?, ?, ?)",
                        (pos.position_id, int(ts_ms), float(raw_conflict_ltp), float(used_price)),
                    )
                    self._conflict_count += 1
                self._tick_count += 1
                if self._tick_count > self.MAX_TICKS:
                    conn.execute(
                        "DELETE FROM brain_ticks WHERE rowid IN "
                        "(SELECT rowid FROM brain_ticks ORDER BY rowid LIMIT ?)",
                        (self.TRIM_BATCH,),
                    )
                    conn.execute(
                        "DELETE FROM brain_conflicts WHERE ts < "
                        "(SELECT COALESCE(MIN(ts), 0) FROM brain_ticks)"
                    )
                    self._tick_count -= self.TRIM_BATCH
            self._last_tick_key[pos.position_id] = key
            self._latest_ts_ms = int(ts_ms)
            if action == "EXIT":
                self._last_tick_key.pop(pos.position_id, None)
        except Exception as exc:
            self._error = str(exc)[:180]

    def get_ticks(self, position_id: str) -> list[dict[str, Any]]:
        return self.store.query(
            "SELECT * FROM brain_ticks WHERE id = ? ORDER BY ts ASC, rowid ASC",
            (position_id,),
        )

    def refresh(self, *, recount: bool = True) -> None:
        """Rebuild Bayesian strategy models, cached replays, and observation-only Brier scores."""
        try:
            c_rows = self.store.query("SELECT COUNT(*) AS n FROM brain_conflicts")
            self._conflict_count = int(c_rows[0]["n"]) if c_rows else 0
            if recount:
                t_rows = self.store.query("SELECT COUNT(*) AS n FROM brain_ticks")
                self._tick_count = int(t_rows[0]["n"]) if t_rows else 0
            l_rows = self.store.query("SELECT ts FROM brain_ticks ORDER BY rowid DESC LIMIT 1")
            self._latest_ts_ms = int(l_rows[0]["ts"]) if l_rows else 0

            self._models.clear()
            self._active.clear()
            for row in self.store.query(
                "SELECT e.id, e.data FROM brain_entries e JOIN positions p ON p.position_id = e.id"
            ):
                self._active[str(row["id"])] = json.loads(str(row["data"]))

            # Aggregate completed automatic PAPER FUTURES positions (exclude manual exits)
            raw_trades = self.store.query(
                "SELECT position_id, strategy_id, net_pnl, qty, exit_reason, closed_ts_ms "
                "FROM trades WHERE instrument_type = 'FUTURES' ORDER BY closed_ts_ms ASC"
            )
            by_pid: dict[str, dict[str, Any]] = {}
            partials_by_pid: dict[str, list[dict[str, Any]]] = {}
            for tr in raw_trades:
                raw_pid = str(tr.get("position_id") or "")
                if not raw_pid:
                    continue
                is_partial = raw_pid.endswith(":partial") or str(tr.get("exit_reason") or "").upper() in {
                    "PARTIAL_TP",
                    "PARTIAL_TP1",
                }
                base_pid = raw_pid[: -len(":partial")] if raw_pid.endswith(":partial") else raw_pid
                er = str(tr.get("exit_reason") or "").upper()
                if is_partial:
                    partials_by_pid.setdefault(base_pid, []).append(
                        {"ts": int(tr["closed_ts_ms"]), "net": float(tr["net_pnl"])}
                    )
                rec = by_pid.setdefault(
                    base_pid,
                    {
                        "id": base_pid,
                        "strategy": str(tr.get("strategy_id") or ""),
                        "net": 0.0,
                        "qty": 0,
                        "closed": 0,
                        "has_final": False,
                        "has_manual": False,
                    },
                )
                rec["net"] += float(tr["net_pnl"])
                rec["qty"] += int(tr["qty"])
                rec["closed"] = max(rec["closed"], int(tr["closed_ts_ms"]))
                if er.startswith("MANUAL"):
                    rec["has_manual"] = True
                if not is_partial:
                    rec["has_final"] = True

            outcomes = [
                r
                for r in by_pid.values()
                if r["has_final"] and not r["has_manual"] and r["strategy"]
            ]
            outcomes.sort(key=lambda r: (r["closed"], r["id"]), reverse=True)

            trials: list[dict[str, Any]] = []
            for row in outcomes:
                pid = str(row["id"])
                saved = self.store.query("SELECT data FROM brain_trials WHERE id = ? LIMIT 1", (pid,))
                if saved:
                    trials.append(json.loads(str(saved[0]["data"])))
                    continue
                entry_rows = self.store.query("SELECT data FROM brain_entries WHERE id = ? LIMIT 1", (pid,))
                if not entry_rows:
                    continue
                entry_obj = json.loads(str(entry_rows[0]["data"]))
                p_meta = entry_obj.get("p") or {}
                ikey = str(p_meta.get("instrument_key") or "")
                spec_obj = self._spec_resolver(ikey) if (self._spec_resolver is not None and ikey) else None
                if spec_obj is None and p_meta.get("underlying"):
                    u_sym = str(p_meta.get("underlying") or "").upper()
                    itype = str(p_meta.get("instrument_type") or "FUTURES").upper()
                    cv_val = float(p_meta.get("contract_value") or 0.001)
                    spec_obj = ContractSpec(
                        instrument_key=ikey or f"DELTA:{u_sym}USD",
                        trading_symbol=f"{u_sym}USD",
                        exchange="DELTA",
                        instrument_type=itype,
                        underlying=u_sym,
                        lot_size=1,
                        tick_size=0.01,
                        contract_value=cv_val,
                    )
                trial = replay_position_profit_lock(
                    entry_obj,
                    self.get_ticks(pid),
                    row,
                    partials_by_pid.get(pid, []),
                    spec=spec_obj,
                )
                self.store.execute(
                    "INSERT OR REPLACE INTO brain_trials (id, ts, data) VALUES (?, ?, ?)",
                    (pid, int(row["closed"]), json.dumps(trial, separators=(",", ":"))),
                )
                trials.append(trial)

            eligible_ids = {str(t["id"]) for t in trials if t.get("clean")}
            predictor = ObservationOutcomeModel()
            for row in reversed(outcomes):
                pid = str(row["id"])
                if pid not in eligible_ids:
                    continue
                e_rows = self.store.query("SELECT data FROM brain_entries WHERE id = ? LIMIT 1", (pid,))
                if not e_rows:
                    continue
                entry_obj = json.loads(str(e_rows[0]["data"]))
                fc = entry_obj.get("forecast")
                if isinstance(fc, dict):
                    predictor.observe(fc, float(row["net"]))
            self._predictor = predictor
            self._recent_trials = trials[:10]

            sids = sorted({str(r["strategy"]) for r in outcomes})
            for sid in sids:
                s_hist = [r for r in outcomes if r["strategy"] == sid]
                s_trials = [t for t in trials if t.get("strategy") == sid]
                self._models[sid] = compute_bayesian_plan(s_hist, s_trials)
            self._error = ""
        except Exception as exc:
            self._error = str(exc)[:180]

    def snapshot(self, frozen_strategies: set[str] | None = None) -> dict[str, Any]:
        frozen = frozen_strategies or set()
        return {
            "predictor": self._predictor.summary(),
            "enabled": self.enabled,
            "error": self._error,
            "ticks": self._tick_count,
            "conflicts": self._conflict_count,
            "latest_ts_ms": self._latest_ts_ms,
            "recent_trials": list(self._recent_trials),
            "models": [
                {"strategy": sid, **self.plan(sid, frozen=(sid in frozen)).to_dict()}
                for sid in sorted(self._models.keys())
            ],
            "active": [
                {
                    "id": str((e.get("p") or {}).get("position_id") or ""),
                    "strategy": str((e.get("p") or {}).get("strategy_id") or ""),
                    "forecast": (e.get("forecast") or {}).get("probability"),
                    "factor": e.get("factor"),
                    "lock": e.get("lock"),
                    "base_risk": e.get("base_risk"),
                    "samples": e.get("samples"),
                }
                for e in self._active.values()
            ],
        }
