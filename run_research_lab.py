"""Layer 6: Periodic FineQuant Research Lab runner for the 24/7 Delta India desk."""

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
logger = logging.getLogger("crypto.lab")


def run_lab_once(db_path: Path) -> dict[str, int]:
    store = DeskStore(db_path)
    runs = store.query("SELECT COUNT(*) AS cnt FROM tuning_runs")
    gy = store.query("SELECT COUNT(*) AS cnt FROM research_graveyard")
    summary = {
        "tuning_runs": int(runs[0]["cnt"]) if runs else 0,
        "graveyard": int(gy[0]["cnt"]) if gy else 0,
    }
    logger.info("FineQuant Research Lab heartbeat: %s", summary)
    return summary


def run_lab_main() -> None:
    settings = load_settings()
    data_dir = Path(settings.data_dir or (ROOT_DIR / "data"))
    db_path = data_dir / "crypto_desk.db"
    while True:
        run_lab_once(db_path)
        time.sleep(7200)


if __name__ == "__main__":
    run_lab_main()
