"""Isolated plug-and-play cartridge: btc_fut_trend_breakout (BTC FUTURES)."""

from strategy.plugins._engines import FuturesTrendBreakoutStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
