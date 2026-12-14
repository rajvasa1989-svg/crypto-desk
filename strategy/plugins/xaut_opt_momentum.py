"""Isolated plug-and-play cartridge: xaut_opt_momentum (XAUT OPTIONS)."""

from strategy.plugins._engines import OptionsDirectionalMomentumStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
