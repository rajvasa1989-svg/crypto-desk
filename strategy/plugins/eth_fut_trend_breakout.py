"""Isolated plug-and-play cartridge: eth_fut_trend_breakout (ETH FUTURES)."""

from strategy.plugins._engines import FuturesTrendBreakoutStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
