"""Isolated plug-and-play cartridge: crude_fut_trend_breakout (CRUDE FUTURES)."""

from strategy.plugins._engines import FuturesTrendBreakoutStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
