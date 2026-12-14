"""Isolated plug-and-play cartridge: doge_fut_vol_squeeze (DOGE FUTURES)."""

from strategy.plugins._engines import FuturesVolatilitySqueezeStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
