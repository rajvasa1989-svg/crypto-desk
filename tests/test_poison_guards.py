"""Regression tests for fail-closed NaN/Inf poison guards in Crypto RiskGate & PaperBroker."""

from __future__ import annotations

import math

import pytest

from core.models import Position, Signal
from execution.paper_broker import (
    calculate_delta_charges,
    compute_liquidation_price,
    sweep_orderbook,
)
from execution.risk_gate import RiskGate


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf")])
def test_crypto_risk_gate_rejects_non_finite_signal_and_spread(bad: float) -> None:
    gate = RiskGate()
    bad_sig = Signal(
        signal_id="s1",
        strategy_id="btc_fut_trend_breakout",
        instrument_key="DELTA_PERP:BTCUSD",
        side="BUY",
        qty=1,
        ref_price=bad,
        ts_ms=1_700_000_000_000,
        underlying="BTC",
        instrument_type="FUTURES",
    )
    dec = gate.evaluate(bad_sig, open_positions=[])
    assert not dec.allowed
    assert dec.reason == "NON_FINITE_OR_INVALID_SIGNAL"

    ok_sig = Signal(
        signal_id="s2",
        strategy_id="btc_fut_trend_breakout",
        instrument_key="DELTA_PERP:BTCUSD",
        side="BUY",
        qty=1,
        ref_price=50_000.0,
        ts_ms=1_700_000_000_000,
        underlying="BTC",
        instrument_type="FUTURES",
    )
    dec_sp = gate.evaluate(ok_sig, open_positions=[], spread_bps=bad)
    assert not dec_sp.allowed
    assert dec_sp.reason == "NON_FINITE_SPREAD"

    bad_pos = Position(
        position_id="p1",
        strategy_id="eth_fut_trend_breakout",
        instrument_key="DELTA_PERP:ETHUSD",
        side="BUY",
        qty=1,
        entry_price=2000.0,
        opened_ts_ms=1_700_000_000_000,
        underlying="ETH",
        instrument_type="FUTURES",
        unrealized_pnl=bad,
    )
    assert gate.check_daily_drawdown([bad_pos]) is True
    assert gate.halted is True
    assert gate.halt_reason == "NON_FINITE_PNL"


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf")])
def test_crypto_paper_broker_guards_non_finite_inputs(bad: float) -> None:
    px, slip = sweep_orderbook(side="BUY", qty=1, ref_price=bad, book=None)
    assert px == 0.0 and slip == 0.0
    fees = calculate_delta_charges(spec=None, fill_price=bad, qty=1)
    assert fees.total_charges_inr == 0.0 and math.isfinite(fees.total_charges_inr)
    liq = compute_liquidation_price(entry_price=bad, side="BUY", qty=1, contract_value=0.001)
    assert liq == 0.0
