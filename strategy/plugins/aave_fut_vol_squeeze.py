"""Isolated plug-and-play cartridge: aave_fut_vol_squeeze (AAVE FUTURES)."""

from strategy.plugins._engines import FuturesVolatilitySqueezeStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
