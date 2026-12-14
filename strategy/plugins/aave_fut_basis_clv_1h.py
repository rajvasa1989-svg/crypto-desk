"""Isolated plug-and-play cartridge: aave_fut_basis_clv_1h (AAVE FUTURES)."""

from strategy.plugins._engines import FuturesBasisCLVFadeStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
