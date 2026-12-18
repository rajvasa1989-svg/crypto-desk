from pathlib import Path

import pytest

from strategy.base import StrategyRegistry
from strategy.checkmate_ml_shadow import CheckmateMLShadow
from strategy.loader import DEFAULT_PLUGINS_DIR, DynamicPluginManager
from strategy.staged_trade_manager import evaluate_staged_position_management, is_runner_archetype
from strategy.thesis_arbitrator import classify_archetype_family
from tests._factories import make_candle

SID = "slvon_fut_basis_spot_1h"


@pytest.fixture
def desk(tmp_path: Path):
    file = tmp_path / f"{SID}.toml"
    file.write_text((DEFAULT_PLUGINS_DIR / file.name).read_text())
    manager = DynamicPluginManager(StrategyRegistry(), plugins_dir=tmp_path)
    assert manager.bind_underlying("SLVON", perp_key="SLVONUSD") == [SID]
    return manager, file


@pytest.mark.parametrize("arch", ["basis_spot", "basis_clv"])
def test_basis_fade_family(arch):
    assert classify_archetype_family(arch) == "MEAN_REVERSION"
    assert not is_runner_archetype(arch)


def test_basis_no_synthetic_samples_and_reload(desk):
    manager, file = desk
    old = manager.registry.get(SID)
    for n in range(30):
        old.warm_candle(make_candle("SLVONUSD", 3600, n * 3600000, 40, 41, 39, 40 + n / 100))
    assert not old._basis_hist
    old._last_mark_price = old._last_spot_price = 40
    assert old._compute_basis_bps() == 0
    old._last_mark_price = 41
    assert old._compute_basis_bps() is None
    old._basis_hist.extend([0, 2])
    old._bars_since_signal = 1
    file.write_text(file.read_text().replace("0.01344", "0.01345"))
    assert manager.reconcile().reloaded == (SID,)
    new = manager.registry.get(SID)
    assert new._bars_since_signal == 1
    assert new._basis_hist == old._basis_hist and new._basis_hist is not old._basis_hist
    assert len(new._candles) == 30
    manager.bind_underlying("SLVON", perp_key="replacement")
    assert not manager.registry.get(SID)._basis_hist


@pytest.mark.parametrize("case", ["broken", "unbound", "draining"])
@pytest.mark.parametrize("opened", [True, False])
def test_registry_stops_dispatching_invalid_entries(desk, case, opened):
    manager, file = desk
    manager._has_open_position = lambda sid: opened
    if case == "unbound":
        manager.bind_underlying("SLVON")
    else:
        file.write_text("[" if case == "broken" else file.read_text().replace("PAPER", "DRAINING"))
        manager.reconcile()
    assert not manager.registry.list_ids(only_enabled=True)
    assert (manager.registry.get(SID) is not None) == opened


@pytest.mark.parametrize("side,sign", [("BUY", 1), ("SELL", -1)])
def test_target_precedence(side, sign):
    def decision(qty, move):
        return evaluate_staged_position_management(
            side=side,
            instrument_type="FUTURES",
            archetype="trend_breakout",
            entry_price=100,
            current_price=100 + sign * move,
            peak_price=100 + sign * move,
            initial_stop_price=100 - sign * 5,
            stop_price=100 - sign * 5,
            target_price=100 + sign * 10,
            qty=qty,
        )

    assert decision(1, 10).exit_reason == "TARGET"
    assert not decision(1, 8).runner_mode
    assert decision(4, 8).action == "PARTIAL_EXIT"


def test_shadow_direction_and_missing_features(tmp_path):
    obs = CheckmateMLShadow(models_dir=tmp_path, jsonl_path=tmp_path / "events.jsonl")
    args = dict(strategy_id="eth_opt_momentum", underlying="ETH", side="BUY")
    feats = dict(funding_zscore=0, oi_zscore=0, ret_1h=-0.1, ret_4h=0, basis_z=0, btc_1h_gap=0)
    assert obs.observe(**args, features=feats).verdict == "SKIPPED_DIRECTION"
    put = obs.observe(**args, features={**feats, "opt_delta": -0.5})
    assert put.verdict == "CONFIRM" and put.desk_direction == "BEAR"
    explicit = obs.observe(**args, direction="BEAR", features=feats)
    assert explicit.verdict == "CONFIRM"
    obs._weights_loaded = True
    obs._manifest = {"features": ["ret_1h"], "sym2id": {"ETHUSD": 0}}
    res = obs.observe(**args, direction="BEAR", features={**feats, "ret_1h": float("nan")})
    assert res.verdict == "SKIPPED_FEATURES" and res.missing_features == ("ret_1h",)
    assert res.fallback_reason == "INCOMPLETE_MODEL_INPUT"
