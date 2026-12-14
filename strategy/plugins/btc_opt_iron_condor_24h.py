"""Isolated plug-and-play cartridge: btc_opt_iron_condor_24h (BTC OPTIONS)."""

from strategy.plugins._engines import OptionsIronCondorStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
