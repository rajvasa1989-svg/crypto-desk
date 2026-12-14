"""Isolated plug-and-play cartridge: ltc_fut_vwap_reversion (LTC FUTURES)."""

from strategy.plugins._engines import FuturesVWAPMeanReversionStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
