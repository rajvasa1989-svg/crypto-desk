"""Isolated plug-and-play cartridge: btc_opt_gamma_squeeze (BTC OPTIONS)."""

from strategy.plugins._engines import OptionsSqueezeBreakoutStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
