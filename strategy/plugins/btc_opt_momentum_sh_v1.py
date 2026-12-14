"""Shadow A/B variant (uncapped blow-off control): btc_opt_momentum_sh_v1 (BTC OPTIONS)."""

from strategy.plugins._engines import OptionsDirectionalMomentumStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
