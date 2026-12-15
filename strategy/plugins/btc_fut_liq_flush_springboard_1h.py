"""Isolated plug-and-play cartridge: btc_fut_liq_flush_springboard_1h (BTC FUTURES)."""

from strategy.plugins._engines import FuturesLiqFlushSpringboardStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
