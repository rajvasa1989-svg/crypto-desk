import json
import sqlite3

import pytest

from config import Settings
from execution.governor import DuckDBGovernor, GovernancePolicy, _evaluate_cartridge_rows
from run_governor import audit_ledgers


def ledger_file(path, rows):
    db = sqlite3.connect(path)
    try:
        db.execute("""CREATE TABLE trades(strategy_id TEXT, net_pnl REAL, slippage_bps REAL,
            closed_ts_ms INTEGER, position_id TEXT, exit_reason TEXT, qty INTEGER)""")
        db.executemany("INSERT INTO trades VALUES (?,?,?,?,?,?,?)", rows)
        db.commit()
    finally:
        db.close()


def test_completed_positions_and_legacy_rows(tmp_path):
    path = tmp_path / "crypto_desk.db"
    ledger_file(
        path,
        [
            ("s", 100, 1, 10, "p:partial", "PARTIAL_TP1", 2),
            ("s", -130, 5, 40, "p", "STOP_LOSS", 6),
            ("s", 300, 4, 15, "unclosed:partial", "PARTIAL_TP", 2),
            ("s", 10, 1, 20, "", "TARGET", 1),
            ("s", 10, 1, 30, "", "TARGET", 1),
        ],
    )
    [c] = DuckDBGovernor().grade_trades(path)
    assert (c.trades, c.wins, c.losses, c.net_pnl, c.current_dd_inr) == (3, 2, 1, -10, -30)
    assert c.avg_slippage_bps == 2
    with pytest.raises(ValueError):
        DuckDBGovernor().grade_trades(path, ledger="SHADOW")


def test_review_clears_on_recovery_but_hard_breach_takes_priority():
    def grade(*pnl):
        return _evaluate_cartridge_rows("s", [(v, 0, i) for i, v in enumerate(pnl)], GovernancePolicy())

    assert grade(-2499).verdict == "COLLECTING"
    assert grade(1000, -2500).verdict == "REVIEW"
    recovered = grade(1000, -2500, 2500)
    assert recovered.max_dd_inr == -2500 and not recovered.review_required
    assert grade(-15000, 15000).verdict == "QUARANTINE"
    assert grade(*([1000] * 20), -2500).verdict == "REVIEW"


def test_isolated_report_only_and_retired_history(tmp_path):
    paper = tmp_path / "crypto_desk.db"
    shadow = tmp_path / "shadow_desk.db"
    ledger_file(paper, [("s", -100, 0, 1, "p", "STOP_LOSS", 1), ("retired_abc", -16000, 0, 2, "r", "STOP_LOSS", 1)])
    ledger_file(shadow, [("s", -15000, 0, 1, "p", "STOP_LOSS", 1)])
    assert audit_ledgers(Settings(data_dir=str(tmp_path), shadow_capital_pool=40000))
    main = json.loads((tmp_path / "governor_paper.json").read_text())
    other = json.loads((tmp_path / "governor_shadow.json").read_text())
    assert main["alerts"] == [] and main["counts"]["retired_positions"] == 1
    assert other["policy"]["review_drawdown_inr"] == -2000
    assert other["alerts"][0]["ledger"] == "SHADOW"
    (tmp_path / "s.toml").write_text('lifecycle_state = "PAPER"\n')
    gov = DuckDBGovernor()
    assert gov.apply_lifecycle_decisions(gov.grade_trades(shadow), tmp_path) == []
    assert "PAPER" in (tmp_path / "s.toml").read_text()


def test_missing_main_does_not_suppress_shadow_audit(tmp_path):
    ledger_file(tmp_path / "shadow_desk.db", [("s", -200, 0, i, str(i), "STOP_LOSS", 1) for i in range(20)])
    assert not audit_ledgers(Settings(data_dir=str(tmp_path)))
    shadow = json.loads((tmp_path / "governor_shadow.json").read_text())
    assert shadow["alerts"][0]["verdict"] == "HOLD_SHADOW"
    assert not (tmp_path / "crypto_desk.db").exists()
