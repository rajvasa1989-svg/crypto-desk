"""Isolated plug-and-play cartridge: xrp_fut_oi_momentum_1h (XRP FUTURES 1h OI Momentum Build)."""

from strategy.plugins._engines import FuturesOIMomentumBuildStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
