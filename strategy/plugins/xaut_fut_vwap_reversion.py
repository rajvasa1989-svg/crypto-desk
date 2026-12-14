"""Isolated plug-and-play cartridge: xaut_fut_vwap_reversion (XAUT FUTURES)."""

from strategy.plugins._engines import FuturesVWAPMeanReversionStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
