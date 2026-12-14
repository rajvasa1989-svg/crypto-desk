"""Isolated plug-and-play cartridge: eth_fut_squeeze_funding_clv_1h (ETH FUTURES SHADOW)."""

from strategy.plugins._engines import FuturesSqueezeFundingCLVStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
