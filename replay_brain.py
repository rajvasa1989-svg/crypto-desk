"""Offline replay CLI for PaperBrain 1R/50% profit-lock evaluation.

Runs `PaperBrain.run_profit_lock_replay()` against the recorded `brain_entries` and
`brain_ticks` tables in `data/crypto_desk.db` and prints the statistical gate result.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from execution.paper_brain import PaperBrain


def run_brain_replay_cli() -> int:
    parser = argparse.ArgumentParser(description="Replay recorded PaperBrain ticks for 1R/50% profit-lock gate.")
    parser.add_argument(
        "--db",
        default=str(Path(__file__).resolve().parent / "data" / "crypto_desk.db"),
        help="Path to paper desk SQLite database.",
    )
    parser.add_argument("--symbol", default="", help="Optional underlying symbol filter (e.g. BTC).")
    args = parser.parse_args()

    brain = PaperBrain(args.db)
    try:
        summary = brain.run_profit_lock_replay(symbol=args.symbol or None)
        print(json.dumps(summary, indent=2, default=str))
        return 0
    finally:
        brain.close()


if __name__ == "__main__":
    raise SystemExit(run_brain_replay_cli())
