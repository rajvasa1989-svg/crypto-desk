"""Isolated plug-and-play cartridge: ltc_fut_basis_clv_1h (LTC FUTURES)."""

from strategy.plugins._engines import FuturesBasisCLVFadeStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
