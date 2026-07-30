"""
strategy — combines a built-in indicator (RSI, via ctx.ta.rsi at the Pipeline level)
with the custom StreakIndicator: RSI alone flags "stretched", streak confirms "and it
got there in a straight line, not chopping around" -- fewer, more deliberate signals
than either indicator would give alone.
"""
from __future__ import annotations

from typing import Optional

from tradingkit import Strategy, Signal, BarContext


class RsiStreakStrategy(Strategy):
    def __init__(self, rsi_oversold: float = 30, rsi_overbought: float = 70,
                 min_streak: int = 2) -> None:
        self.rsi_oversold   = rsi_oversold
        self.rsi_overbought = rsi_overbought
        self.min_streak     = min_streak

    async def on_bar(self, bar: BarContext) -> Optional[Signal]:
        rsi    = getattr(bar, "rsi", None)
        streak = getattr(bar, "streak", None)
        if rsi is None or streak is None:
            return None

        # A signal has no mandatory fields: every name below is this strategy's own
        # vocabulary, flat rather than buried in a metadata dict. The framework adds
        # only `timestamp`, so a price has to be put here deliberately -- it no longer
        # guesses one from a `close` column, which not every source even has.
        if rsi < self.rsi_oversold and streak <= -self.min_streak:
            return Signal(action="open_long", price=bar.close,
                          confidence=0.7, rsi=rsi, streak=streak)
        if rsi > self.rsi_overbought and streak >= self.min_streak:
            return Signal(action="close", price=bar.close,
                          confidence=0.7, rsi=rsi, streak=streak)
        return None