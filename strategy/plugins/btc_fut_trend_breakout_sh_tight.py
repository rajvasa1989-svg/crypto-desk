"""Shadow A/B variant (tighter BE + ATR cap): btc_fut_trend_breakout_sh_tight (BTC FUTURES)."""

from strategy.plugins._engines import FuturesTrendBreakoutStrategy as StrategyImpl

__all__ = ["StrategyImpl"]
