"""Isolated plug-and-play cartridge: xrp_fut_oi_momentum_4h (XRP FUTURES 4h OI Momentum Build)."""

from strategy.plugins._engines import FuturesOIMomentumBuildStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
