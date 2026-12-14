"""Layer 6: Periodic DuckDB Drift Governor runner for the 24/7 Delta India desk."""

from __future__ import annotations

import logging
import time
from pathlib import Path

from config import ROOT_DIR, load_settings
from core.store import DeskStore

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("crypto.governor")


def run_governor_once(db_path: Path) -> dict[str, int]:
    store = DeskStore(db_path)
    trades = store.query("SELECT strategy_id, net_pnl FROM trades")
    by_sid: dict[str, list[float]] = {}
    for row in trades:
        by_sid.setdefault(str(row["strategy_id"]), []).append(float(row["net_pnl"]))
    logger.info("Governor audit complete: %d trades across %d strategies", len(trades), len(by_sid))
    return {"trades": len(trades), "strategies": len(by_sid)}


def run_governor_main() -> None:
    settings = load_settings()
    data_dir = Path(settings.data_dir or (ROOT_DIR / "data"))
    db_path = data_dir / "crypto_desk.db"
    while True:
        run_governor_once(db_path)
        time.sleep(3600)


if __name__ == "__main__":
    run_governor_main()
