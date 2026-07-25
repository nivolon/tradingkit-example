"""
indicators — one custom Indicator, to go alongside a built-in one (ctx.ta.rsi, used
directly in strategy.py -- tradingkit ships 200+ TA-Lib functions, so most of the time
you don't need to write your own; this shows the case where you do).
"""
from __future__ import annotations

import numpy as np

from tradingkit import Indicator, IndicatorContext


class RSI(Indicator):
    """The built-in side of the pair: a thin wrapper around ctx.ta.rsi (TA-Lib) --
    tradingkit exposes 200+ of these; you still name/parametrize one as a Pipeline
    indicator, but you're not writing the RSI math yourself."""

    def compute(self, ctx: IndicatorContext) -> np.ndarray:
        return ctx.ta.rsi(ctx.np.close, self.params.get("period", 14))

    def required_periods(self) -> int:
        return int(self.params.get("period", 14)) + 1


class StreakIndicator(Indicator):
    """
    Consecutive same-direction closes ending at each bar: +3 means "closed higher three
    bars in a row", -2 means "closed lower two bars in a row", 0 at the first bar or on
    a flat close. Not in TA-Lib -- simple enough to write by hand, useful as a cheap
    "is this move already stretched" signal alongside RSI.
    """

    def compute(self, ctx: IndicatorContext) -> np.ndarray:
        close = ctx.np.close
        direction = np.sign(np.diff(close, prepend=close[0]))

        streak = np.zeros(len(close))
        for i in range(1, len(close)):
            if direction[i] == 0:
                streak[i] = 0
            elif direction[i] == direction[i - 1]:
                streak[i] = streak[i - 1] + direction[i]
            else:
                streak[i] = direction[i]
        return streak

    def required_periods(self) -> int:
        return 1