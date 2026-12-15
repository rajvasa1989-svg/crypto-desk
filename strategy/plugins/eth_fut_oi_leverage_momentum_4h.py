"""Isolated plug-and-play cartridge: eth_fut_oi_leverage_momentum_4h (ETH FUTURES)."""

from strategy.plugins._engines import FuturesOILeverageMomentumStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
