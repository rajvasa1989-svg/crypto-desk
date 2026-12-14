"""Isolated plug-and-play cartridge: aave_fut_trend_breakout (AAVE FUTURES)."""

from strategy.plugins._engines import FuturesTrendBreakoutStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
