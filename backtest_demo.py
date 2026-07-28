"""
backtest_demo — fetches recent history for a few pairs from WhiteBit and runs the same
RsiStreakStrategy through BacktestRunner via Pipeline.run(). This is the "research"
half of tradingkit's pitch: the exact same Strategy/Indicator code in live_demo.py runs
here unchanged, just fed historical bars instead of a live stream.

Run: python backtest_demo.py
"""
from __future__ import annotations

import asyncio
import time

from tradingkit import parse_timeframe
from tradingkit.pipeline import Pipeline

from indicators import RSI, StreakIndicator
from strategy import RsiStreakStrategy
from whitebit_source import WhiteBitDataSource

SYMBOLS = ["BTC_USDT", "ETH_USDT", "SOL_USDT"]
# Pipeline takes an integer step in the source's own timestamp unit (WhiteBit's is
# seconds), not a human string -- parse it here rather than having the framework guess.
TIMEFRAME = parse_timeframe("1m")
LOOKBACK_S = 24 * 3600  # 1 day of 1m bars -- WhiteBit's kline endpoint caps at 1440
                        # candles per request (verified directly), so this stays a
                        # single call; a real backtest wanting more history would need
                        # get_historical_data to paginate internally.


async def run_one(symbol: str) -> None:
    pipeline = Pipeline(
        name="rsi-streak-demo",
        source=WhiteBitDataSource(),
        indicators={"rsi": RSI(period=14), "streak": StreakIndicator()},
        strategy=RsiStreakStrategy(),
    )
    end_ts = int(time.time())
    start_ts = end_ts - LOOKBACK_S

    result = await pipeline.run(symbol, TIMEFRAME, start_ts, end_ts)

    print(f"\n=== {symbol}: {len(result.data)} bars, {len(result.signals)} signals ===")
    for sig in result.signals[-10:]:
        meta = sig.metadata or {}
        print(
            f"  {sig.type:>4} @ ts={sig.timestamp} price={sig.price} "
            f"rsi={meta.get('rsi', float('nan')):.1f} streak={meta.get('streak')}"
        )
    trades = result.trades
    if trades:
        pnl = sum(t.pnl for t in trades)
        print(f"  {len(trades)} closed trade(s), total pnl={pnl:.4f}")


async def main() -> None:
    for symbol in SYMBOLS:
        try:
            await run_one(symbol)
        except Exception as exc:
            print(f"\n=== {symbol}: failed ({exc}) ===")


if __name__ == "__main__":
    asyncio.run(main())