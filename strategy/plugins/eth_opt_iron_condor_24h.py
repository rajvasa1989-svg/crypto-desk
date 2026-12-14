"""Isolated plug-and-play cartridge: eth_opt_iron_condor_24h (ETH OPTIONS)."""

from strategy.plugins._engines import OptionsIronCondorStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
