"""Isolated plug-and-play cartridge: xrp_fut_vwap_reversion (XRP FUTURES)."""

from strategy.plugins._engines import FuturesVWAPMeanReversionStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
