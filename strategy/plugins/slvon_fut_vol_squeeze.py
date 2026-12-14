"""Isolated plug-and-play cartridge: slvon_fut_vol_squeeze (SLVON FUTURES)."""

from strategy.plugins._engines import FuturesVolatilitySqueezeStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
