"""Isolated plug-and-play cartridge: eth_fut_inside_bar_4h (ETH FUTURES)."""

from strategy.plugins._engines import FuturesInsideBarBreakoutStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
