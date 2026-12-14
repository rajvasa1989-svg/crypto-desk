"""Isolated plug-and-play cartridge: btc_opt_momentum (BTC OPTIONS)."""

from strategy.plugins._engines import OptionsDirectionalMomentumStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
