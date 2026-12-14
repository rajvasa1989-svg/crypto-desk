"""Isolated plug-and-play cartridge: eth_opt_gamma_squeeze (ETH OPTIONS)."""

from strategy.plugins._engines import OptionsSqueezeBreakoutStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
