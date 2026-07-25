"""
whitebit_source — a WhiteBit DataSource, demonstrating the two things tradingkit
expects from a real source: get_historical_data() for backtesting and stream() for
live signals. Both talk to WhiteBit's actual public API (no auth needed for market
data): REST /api/v1/public/kline for history, wss://api.whitebit.com/ws for streaming.

WhiteBit's raw candle shape is [time, open, close, high, low, vol_stock, vol_money, market]
-- note close comes before high/low, not the usual OHLC order. _parse_candle below is
the one place that matters.
"""
from __future__ import annotations

import asyncio
import json
from typing import AsyncIterator

import aiohttp
import polars as pl
import websockets

from tradingkit import DataSource

_SCHEMA = {
    "timestamp": pl.Int64,
    "open":      pl.Float64,
    "high":      pl.Float64,
    "low":       pl.Float64,
    "close":     pl.Float64,
    "volume":    pl.Float64,
}


def _parse_candle(c: list) -> dict | None:
    if len(c) < 6:
        return None
    try:
        return {
            "timestamp": int(float(c[0])),
            "open":      float(c[1]),
            "high":      float(c[3]),
            "low":       float(c[4]),
            "close":     float(c[2]),
            "volume":    float(c[5]),
        }
    except (ValueError, IndexError):
        return None


class WhiteBitDataSource(DataSource):
    """
    Always fetches/streams 1-minute candles -- tradingkit aggregates upward itself if
    you need a coarser timeframe, so a source doesn't need to implement that.
    """

    def __init__(self, config: dict | None = None) -> None:
        super().__init__(config)
        self._rest_base = self.config.get("historical_url", "https://whitebit.com")
        self._ws_url    = self.config.get("realtime_url", "wss://api.whitebit.com/ws")

    async def get_historical_data(
        self,
        symbol: str,
        timeframe_seconds: int,
        start_ts: int,
        end_ts: int,
        limit: int = 5000,
    ) -> pl.DataFrame:
        url = f"{self._rest_base}/api/v1/public/kline"
        params = {
            "market":   symbol.upper(),
            "interval": "1m",
            "start":    start_ts,
            "end":      end_ts,
            # WhiteBit rejects the whole request (success=False) above 1440, rather than
            # clamping server-side -- verified directly against the real endpoint. A
            # caller asking for more history than one request can cover (e.g. an
            # executor's default limit=5000) should get the API's actual max, not a
            # rejected call that looks like "no data" once the caller treats
            # success=False as an empty result.
            "limit":    min(limit, 1440),
        }
        timeout = aiohttp.ClientTimeout(total=30)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(url, params=params) as resp:
                data = await resp.json()

        if not data.get("success") or not isinstance(data.get("result"), list):
            return pl.DataFrame(schema=_SCHEMA)

        rows = [r for c in data["result"] if (r := _parse_candle(c)) is not None]
        rows.sort(key=lambda r: r["timestamp"])
        return pl.DataFrame(rows, schema=_SCHEMA) if rows else pl.DataFrame(schema=_SCHEMA)

    async def stream(self, symbol: str, timeframe_seconds: int) -> AsyncIterator[dict]:
        subscribe_msg = json.dumps({
            "id": 1,
            "method": "candles_subscribe",
            "params": [symbol.upper(), 60],  # source always streams 1m
        })
        backoff = 1.0
        while True:
            try:
                async with websockets.connect(
                    self._ws_url, ping_interval=None, open_timeout=30, close_timeout=10,
                ) as ws:
                    await ws.send(subscribe_msg)
                    backoff = 1.0
                    async for raw in ws:
                        try:
                            data = json.loads(raw)
                        except json.JSONDecodeError:
                            continue
                        if data.get("method") != "candles_update":
                            continue
                        params = data.get("params", [])
                        if not params or not isinstance(params[0], list):
                            continue
                        row = _parse_candle(params[0])
                        if row is not None:
                            row["timestamp"] = (row["timestamp"] // 60) * 60
                            yield row
            except asyncio.CancelledError:
                return
            except Exception:
                await asyncio.sleep(min(backoff, 60))
                backoff = min(backoff * 2, 60)