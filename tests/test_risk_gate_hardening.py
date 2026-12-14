"""Regression tests for Phase 0 & Phase 1 RiskGate hardening and cartridge quarantine."""

from __future__ import annotations

import tomllib

from config import ROOT_DIR
from core.clock import now_ms
from core.models import ExitPlan, Position, Signal
from execution.risk_gate import RiskGate


def _make_pos(
    pid: str,
    underlying: str,
    side: str = "BUY",
    strategy_id: str | None = None,
) -> Position:
    return Position(
        position_id=pid,
        instrument_key=f"DELTA_PERP:{underlying}USD",
        side=side,
        qty=1,
        entry_price=100.0,
        opened_ts_ms=now_ms(),
        last_price=100.0,
        stop_price=99.0 if side == "BUY" else 101.0,
        target_price=103.0 if side == "BUY" else 97.0,
        strategy_id=strategy_id or f"{underlying.lower()}_fut_trend_breakout",
        underlying=underlying,
        direction="BULL" if side == "BUY" else "BEAR",
        instrument_type="FUTURES",
        contract_value=0.01,
    )


def _make_sig(
    underlying: str,
    side: str = "BUY",
    strategy_id: str | None = None,
    max_spread_bps: float = 50.0,
) -> Signal:
    return Signal(
        signal_id=f"sig_{underlying}_{side}",
        strategy_id=strategy_id or f"{underlying.lower()}_fut_trend_breakout",
        instrument_key=f"DELTA_PERP:{underlying}USD",
        side=side,
        qty=1,
        ref_price=100.0,
        ts_ms=now_ms(),
        exit_plan=ExitPlan(sl_pct=0.01, target_pct=0.03, max_spread_bps=max_spread_bps),
        underlying=underlying,
        direction="BULL" if side == "BUY" else "BEAR",
        instrument_type="FUTURES",
    )


def test_cluster_same_dir_cap_blocks_4th_crypto_beta_long() -> None:
    gate = RiskGate(initial_capital=50_000.0)
    open_positions = [
        _make_pos("p1", "BTC", "BUY"),
        _make_pos("p2", "ETH", "BUY"),
        _make_pos("p3", "SOL", "BUY"),
    ]
    dec = gate.evaluate(_make_sig("XRP", "BUY"), open_positions=open_positions, contract_value=0.01)
    assert dec.allowed is False
    assert dec.reason == "CLUSTER_SAME_DIR_CAP:CRYPTO_BETA:BULL:3"

    # Opposite direction (BEAR) in same cluster is allowed
    dec_short = gate.evaluate(_make_sig("XRP", "SELL"), open_positions=open_positions, contract_value=0.01)
    assert dec_short.allowed is True


def test_desk_same_direction_cap_blocks_5th_same_dir_across_clusters() -> None:
    gate = RiskGate(initial_capital=50_000.0)
    open_positions = [
        _make_pos("p1", "BTC", "BUY"),
        _make_pos("p2", "ETH", "BUY"),
        _make_pos("p3", "XAUT", "BUY"),
        _make_pos("p4", "CRUDE", "BUY"),
    ]
    dec = gate.evaluate(_make_sig("SOL", "BUY"), open_positions=open_positions, contract_value=0.01)
    assert dec.allowed is False
    assert dec.reason == "MAX_DESK_SAME_DIR:BULL:4"


def test_max_open_positions_cap_blocks_7th_position() -> None:
    gate = RiskGate(initial_capital=50_000.0)
    open_positions = [
        _make_pos("p1", "BTC", "BUY"),
        _make_pos("p2", "ETH", "BUY"),
        _make_pos("p3", "XAUT", "BUY"),
        _make_pos("p4", "SOL", "SELL"),
        _make_pos("p5", "XRP", "SELL"),
        _make_pos("p6", "CRUDE", "SELL"),
    ]
    dec = gate.evaluate(_make_sig("DOGE", "SELL"), open_positions=open_positions, contract_value=0.01)
    assert dec.allowed is False
    assert dec.reason == "MAX_OPEN_POSITIONS:6"


def test_strict_spread_guard_has_zero_silent_2x_relaxation() -> None:
    gate = RiskGate(initial_capital=50_000.0)
    sig = _make_sig("BTC", "BUY", max_spread_bps=50.0)
    dec_ok = gate.evaluate(sig, open_positions=[], contract_value=0.01, spread_bps=49.5)
    assert dec_ok.allowed is True

    # 55 bps exceeds 50 bps cap and must be rejected (previously silently allowed up to 100 bps)
    dec_wide = gate.evaluate(sig, open_positions=[], contract_value=0.01, spread_bps=55.0)
    assert dec_wide.allowed is False
    assert dec_wide.reason == "SPREAD_TOO_WIDE:55.0bps"


def test_restored_cartridges_have_safety_guardrails() -> None:
    for sid in ("eth_opt_gamma_squeeze", "btc_opt_gamma_squeeze"):
        cfg = tomllib.loads((ROOT_DIR / "strategy" / "plugins" / f"{sid}.toml").read_text(encoding="utf-8"))
        assert cfg["lifecycle_state"] == "PAPER"
        assert cfg["params"]["size_mult"] == 0.5
        assert cfg["exit_plan"]["max_spread_bps"] == 150.0
    sol_path = ROOT_DIR / "strategy" / "plugins" / "sol_fut_vol_squeeze.toml"
    sol_cfg = tomllib.loads(sol_path.read_text(encoding="utf-8"))
    assert sol_cfg["lifecycle_state"] == "PAPER"
    assert sol_cfg["params"]["order_type"] == "MAKER"
