"""Isolated plug-and-play cartridge: zec_fut_vol_squeeze (ZEC FUTURES)."""

from strategy.plugins._engines import FuturesVolatilitySqueezeStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
