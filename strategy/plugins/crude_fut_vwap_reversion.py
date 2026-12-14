"""Isolated plug-and-play cartridge: crude_fut_vwap_reversion (CRUDE FUTURES)."""

from strategy.plugins._engines import FuturesVWAPMeanReversionStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
