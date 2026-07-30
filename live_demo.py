"""
live_demo — same Strategy/Indicator pair as backtest_demo.py, this time fed live bars
from WhiteBit's WebSocket via Pipeline.run_live(), for several pairs concurrently.
Prints each Signal as it fires. Runs until Ctrl+C, or for --duration seconds.

Run: python live_demo.py [--duration 60]
"""
from __future__ import annotations

import argparse
import asyncio

from tradingkit import parse_timeframe
from tradingkit.pipeline import Pipeline

from indicators import RSI, StreakIndicator
from strategy import RsiStreakStrategy
from whitebit_source import WhiteBitDataSource

SYMBOLS = ["BTC_USDT", "ETH_USDT", "SOL_USDT"]
# Pipeline takes an integer step in the source's own timestamp unit (WhiteBit's is
# seconds), not a human string -- parse it here rather than having the framework guess.
TIMEFRAME = parse_timeframe("1m")


async def watch(symbol: str) -> None:
    pipeline = Pipeline(
        name="rsi-streak-demo",
        source=WhiteBitDataSource(),
        indicators={"rsi": RSI(period=14), "streak": StreakIndicator()},
        strategy=RsiStreakStrategy(),
    )
    print(f"[{symbol}] watching for signals...")
    async for sig in pipeline.run_live(symbol, TIMEFRAME):
        # Fields are whatever the strategy emitted, plus `timestamp` and
        # `gap_recovered` which the framework adds -- the latter marks a signal produced
        # from a bar backfilled after a stream gap rather than from a live tick.
        stale = " (gap-recovered)" if getattr(sig, "gap_recovered", False) else ""
        print(
            f"[{symbol}] {sig.action.upper()} price={sig.price} "
            f"rsi={sig.rsi:.1f} streak={sig.streak}{stale}"
        )


async def main(duration: float | None) -> None:
    tasks = [asyncio.create_task(watch(sym), name=sym) for sym in SYMBOLS]
    try:
        if duration is not None:
            await asyncio.wait_for(asyncio.gather(*tasks), timeout=duration)
        else:
            await asyncio.gather(*tasks)
    except (asyncio.TimeoutError, KeyboardInterrupt):
        pass
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=float, default=None,
                         help="stop after this many seconds (default: run until Ctrl+C)")
    args = parser.parse_args()
    asyncio.run(main(args.duration))
