"""Isolated plug-and-play cartridge: sol_fut_vol_squeeze (SOL FUTURES)."""

from strategy.plugins._engines import FuturesVolatilitySqueezeStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
