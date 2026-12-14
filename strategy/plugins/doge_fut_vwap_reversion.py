"""Isolated plug-and-play cartridge: doge_fut_vwap_reversion (DOGE FUTURES)."""

from strategy.plugins._engines import FuturesVWAPMeanReversionStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
