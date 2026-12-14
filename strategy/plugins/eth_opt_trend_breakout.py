"""Isolated plug-and-play cartridge: eth_opt_trend_breakout (ETH OPTIONS)."""

from strategy.plugins._engines import OptionsTrendBreakoutStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
