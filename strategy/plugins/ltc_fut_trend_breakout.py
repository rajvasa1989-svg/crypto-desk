"""Isolated plug-and-play cartridge: ltc_fut_trend_breakout (LTC FUTURES)."""

from strategy.plugins._engines import FuturesTrendBreakoutStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
