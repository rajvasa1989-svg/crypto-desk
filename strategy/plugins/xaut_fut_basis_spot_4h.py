"""Isolated plug-and-play cartridge: xaut_fut_basis_spot_4h (XAUT FUTURES)."""

from strategy.plugins._engines import FuturesBasisSpotFadeStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
