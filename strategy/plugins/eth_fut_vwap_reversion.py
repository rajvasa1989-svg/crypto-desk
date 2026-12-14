"""Isolated plug-and-play cartridge: eth_fut_vwap_reversion (ETH FUTURES Trend-Pullback)."""

from strategy.plugins._engines import FuturesTrendPullbackStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
