"""
aggregation_demo -- seeds BTC_USDT and ETH_USDT candles into ClickHouse (reusing the same
WhiteBitDataSource as the other demos), then uses tradingkit's Aggregation class to compute
a live BTC/ETH spread entirely inside ClickHouse -- no polling, no Python roundtrip. This is
the declarative, MV-native aggregation path (see the framework README's "Aggregation"
section): declare which sources you need, ClickHouse keeps the result current on every
future insert from here on.

Needs ClickHouse running: `docker compose up -d`, or point CLICKHOUSE_HOST/PORT/HTTP_PORT
at your own instance.

Run: python aggregation_demo.py
"""
from __future__ import annotations

import asyncio
import os
import time

from tradingkit.aggregation import Aggregation, SourceRef, query_aggregation, setup_aggregation
from tradingkit.core.clickhouse import ClickHouseManager

from whitebit_source import WhiteBitDataSource

EXCHANGE   = "whitebit"
BTC_TABLE  = "candles_btc_usdt"
ETH_TABLE  = "candles_eth_usdt"
LOOKBACK_S = 24 * 3600  # 1d of 1m bars -- WhiteBit's kline endpoint caps at 1440 candles
                        # per request (same limit backtest_demo.py hits), so this stays a
                        # single REST call per symbol while covering the full cap


class BtcEthSpread(Aggregation):
    OUTPUT_TABLE = "btc_eth_spread"
    btc = SourceRef(BTC_TABLE, field="close")
    eth = SourceRef(ETH_TABLE, field="close")

    def combine_sql(self) -> str:
        return "btc - eth"


async def seed(
    db: ClickHouseManager, source: WhiteBitDataSource, symbol: str, table: str,
    start_ts: int, end_ts: int,
) -> None:
    df = await source.get_historical_data(symbol, 60, start_ts, end_ts)
    if df.height == 0:
        raise RuntimeError(f"no data fetched for {symbol}")
    schema = dict(zip(df.columns, df.dtypes))
    await db.ensure_raw_table(table, schema)
    await db.insert_unit_batch(table, df, EXCHANGE, symbol)
    await db.flush()
    print(f"  seeded {symbol}: {df.height} bars")


async def main() -> None:
    db = ClickHouseManager(
        host=os.environ.get("CLICKHOUSE_HOST", "localhost"),
        port=int(os.environ.get("CLICKHOUSE_PORT", "9000")),
        http_port=int(os.environ.get("CLICKHOUSE_HTTP_PORT", "8123")),
    )
    await db.initialize()

    source = WhiteBitDataSource()
    end_ts = int(time.time())
    start_ts = end_ts - LOOKBACK_S

    print("Seeding ClickHouse from WhiteBit...")
    await seed(db, source, "BTC_USDT", BTC_TABLE, start_ts, end_ts)
    await seed(db, source, "ETH_USDT", ETH_TABLE, start_ts, end_ts)

    agg = BtcEthSpread()
    await setup_aggregation(db, agg)  # installs the gap-closing MVs, backfills what was just seeded
    print("setup_aggregation: spread is now live in ClickHouse, kept current on every future insert")

    rows = await query_aggregation(db, agg, start_ts, end_ts)
    print(f"\n=== BTC/ETH spread, {len(rows)} rows (last 10) ===")
    for r in rows[-10:]:
        print(f"  ts={r['timestamp']}  spread={r['value']:>10.2f}")

    await db.close()


if __name__ == "__main__":
    asyncio.run(main())
