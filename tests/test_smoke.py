"""
Smoke tests for the example: runs the real Pipeline against tradingkit, whatever version
is installed (CI installs tradingkit-py straight from the framework repo's main branch, so
this is the framework's actual regression test for "does a real downstream user's code still
work" -- not just "do the framework's own unit tests still pass").

Hits WhiteBit's public API for real. No credentials needed, but that also means these are
not hermetic: a WhiteBit outage fails CI here same as a real regression would.
"""
from __future__ import annotations

import asyncio
import time

import pytest

from tradingkit import parse_timeframe
from tradingkit.pipeline import Pipeline

from indicators import RSI, StreakIndicator
from strategy import RsiStreakStrategy
from whitebit_source import WhiteBitDataSource

TIMEFRAME = parse_timeframe("1m")


async def test_backtest_pipeline_full_cycle():
    """source -> indicators -> strategy -> signals -> trades, end to end."""
    pipeline = Pipeline(
        name="ci-smoke-backtest",
        source=WhiteBitDataSource(),
        indicators={"rsi": RSI(period=14), "streak": StreakIndicator()},
        strategy=RsiStreakStrategy(),
    )
    end_ts = int(time.time())
    start_ts = end_ts - 3600  # 1h of 1m bars: enough for RSI(14) to warm up, one REST call

    result = await pipeline.run("BTC_USDT", TIMEFRAME, start_ts, end_ts)

    assert result.data.height > 0
    assert "rsi" in result.indicators
    assert "streak" in result.indicators
    for sig in result.signals:
        # This strategy's own vocabulary -- the framework mandates no field names.
        assert sig.action in ("open_long", "close")
        assert sig.price is not None

    # Signals as a table: the seam any analytics (PnL, equity curve) is computed over.
    # A real downstream call, not a framework-internal unit test.
    df = result.signals_df
    assert "timestamp" in df.columns
    if df.height:
        assert set(df.columns) >= {"action", "price", "rsi", "streak"}


async def test_stream_connects_and_yields_a_row():
    """Live path: WebSocket subscribe -> at least one parsed bar. Not signal generation --
    a strategy firing is rare within a short, CI-bounded window, so that's not asserted."""
    source = WhiteBitDataSource()
    agen = source.stream("BTC_USDT", 60)
    try:
        row = await asyncio.wait_for(agen.__anext__(), timeout=60)
    finally:
        await agen.aclose()

    assert "close" in row
    assert row["close"] > 0


@pytest.mark.parametrize("symbol", ["BTC_USDT", "ETH_USDT", "SOL_USDT"])
async def test_historical_data_shape_per_symbol(symbol):
    """All three pairs the demos advertise actually return usable OHLCV rows."""
    source = WhiteBitDataSource()
    end_ts = int(time.time())
    df = await source.get_historical_data(symbol, 60, end_ts - 900, end_ts)

    assert df.height > 0
    assert set(df.columns) == {"timestamp", "open", "high", "low", "close", "volume"}