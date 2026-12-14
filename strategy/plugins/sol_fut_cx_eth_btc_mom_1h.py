"""Isolated plug-and-play cartridge: sol_fut_cx_eth_btc_mom_1h (SOL FUTURES SHADOW)."""

from strategy.plugins._engines import FuturesCrossAssetMomFadeStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
