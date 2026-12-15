"""Isolated plug-and-play cartridge: btc_fut_monday_lowvol_trap_4h (BTC FUTURES)."""

from strategy.plugins._engines import FuturesMondayLowVolTrapStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
