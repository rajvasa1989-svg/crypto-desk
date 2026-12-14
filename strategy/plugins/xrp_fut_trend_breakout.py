"""Isolated plug-and-play cartridge: xrp_fut_trend_breakout (XRP FUTURES)."""

from strategy.plugins._engines import FuturesTrendBreakoutStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
