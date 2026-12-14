"""Isolated plug-and-play cartridge: btc_fut_inside_bar_4h (BTC FUTURES)."""

from strategy.plugins._engines import FuturesInsideBarBreakoutStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
