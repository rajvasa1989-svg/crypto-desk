"""Isolated plug-and-play cartridge: doge_fut_funding_clv_1h (DOGE FUTURES)."""

from strategy.plugins._engines import FuturesFundingCLVFadeStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
