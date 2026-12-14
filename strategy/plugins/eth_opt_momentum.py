"""Isolated plug-and-play cartridge: eth_opt_momentum (ETH OPTIONS)."""

from strategy.plugins._engines import OptionsDirectionalMomentumStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
