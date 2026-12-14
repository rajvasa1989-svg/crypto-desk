"""Isolated plug-and-play cartridge: slvon_fut_basis_spot_1h (SLVON FUTURES)."""

from strategy.plugins._engines import FuturesBasisSpotFadeStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
