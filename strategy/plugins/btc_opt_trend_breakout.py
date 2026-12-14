"""Isolated plug-and-play cartridge: btc_opt_trend_breakout (BTC OPTIONS)."""

from strategy.plugins._engines import OptionsTrendBreakoutStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
