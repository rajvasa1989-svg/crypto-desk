"""Isolated plug-and-play cartridge: btc_fut_vwap_reversion (BTC FUTURES)."""

from strategy.plugins._engines import FuturesVWAPMeanReversionStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
