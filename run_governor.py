"""Layer 6: Periodic report-only governor for the two isolated desk ledgers."""

from __future__ import annotations

import argparse
import logging
import time
from pathlib import Path

import msgspec

from config import ROOT_DIR, Settings, load_settings
from core.utils import atomic_write_text
from execution.governor import DuckDBGovernor, GovernancePolicy

logger = logging.getLogger("crypto.governor")


def run_governor_once(
    db_path: Path, *, ledger: str | None = None, policy: GovernancePolicy | None = None, report: Path | None = None
) -> dict[str, int]:
    """Grade one ledger. Never edit manifests or report retired history as actionable."""
    policy = policy or GovernancePolicy()
    cards = DuckDBGovernor(policy).grade_trades(db_path, ledger=ledger)
    label = cards[0].ledger if cards else (ledger or db_path.stem)
    active = [c for c in cards if not c.strategy_id.startswith("retired_")]
    flagged = [c for c in active if c.verdict not in {"COLLECTING", "HOLD"}]
    for card in flagged:
        log = logger.warning if card.review_required or card.verdict == "QUARANTINE" else logger.info
        log(
            "%s %s %s (positions=%d, pf=%.2f, net=%.2f, current DD=%.2f, review=%s, reason=%s)",
            label,
            card.strategy_id,
            card.verdict,
            card.trades,
            card.profit_factor,
            card.net_pnl,
            card.current_dd_inr,
            card.review_required,
            card.reason,
        )
    counts = {
        "trades": sum(c.trades for c in cards),
        "strategies": len(cards),
        "drifting": sum(c.drift_detected for c in active),
        "flagged": len(flagged),
        "review": sum(c.review_required for c in active),
        "retired_positions": sum(c.trades for c in cards if c.strategy_id.startswith("retired_")),
    }
    if report:
        payload = {
            "ledger": label,
            "as_of_ms": time.time_ns() // 1_000_000,
            "report_only": True,
            "policy": policy,
            "counts": counts,
            "alerts": flagged,
        }
        atomic_write_text(report, msgspec.json.format(msgspec.json.encode(payload), indent=2).decode() + "\n")
    logger.info("%s governor audit complete %s", label, counts)
    return counts


def audit_ledgers(settings: Settings) -> bool:
    data_dir = Path(settings.data_dir or (ROOT_DIR / "data"))
    success = True
    for label, filename, capital in (
        ("PAPER", "crypto_desk.db", settings.paper_capital_pool),
        ("SHADOW", "shadow_desk.db", settings.shadow_capital_pool),
    ):
        try:
            path = data_dir / filename
            if not path.is_file():
                raise FileNotFoundError(path)
            policy = GovernancePolicy(review_drawdown_inr=-capital * settings.daily_loss_limit_pct / 2)
            run_governor_once(path, ledger=label, policy=policy, report=data_dir / f"governor_{label.lower()}.json")
        except Exception:
            logger.exception("%s governor audit failed", label)
            success = False
    return success


def run_governor_main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="Write both reports and exit")
    args = parser.parse_args()
    settings = load_settings()
    while True:
        ok = audit_ledgers(settings)
        if args.once:
            if not ok:
                raise SystemExit(1)
            return
        time.sleep(3600)


if __name__ == "__main__":
    run_governor_main()
