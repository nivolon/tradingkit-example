# tradingkit-example

Minimal, complete example of using [tradingkit](https://github.com/nivolon/trading-framework):
a real `DataSource` (WhiteBit, REST + WebSocket), a custom `Indicator` next to a
built-in one, and a `Strategy` combining both — run unchanged against both historical
data and a live stream.

## Files

- [`whitebit_source.py`](whitebit_source.py) — `WhiteBitDataSource(DataSource)`.
  `get_historical_data()` hits WhiteBit's public REST kline endpoint; `stream()`
  subscribes over WebSocket. No API key needed — this is public market data.
- [`indicators.py`](indicators.py) — `RSI` (thin wrapper around the built-in
  `ctx.ta.rsi`) and `StreakIndicator` (a custom, non-TA-Lib indicator: consecutive
  same-direction closes).
- [`strategy.py`](strategy.py) — `RsiStreakStrategy`, combines both: RSI flags
  "stretched", the streak confirms it got there in a straight line.
- [`backtest_demo.py`](backtest_demo.py) — runs the strategy over the last 3 days of
  1-minute bars for BTC/ETH/SOL, prints signals and closed-trade P&L.
- [`live_demo.py`](live_demo.py) — the *same* strategy, fed live bars over WebSocket,
  printing signals as they fire.

## Run it

```bash
python -m venv venv && source venv/bin/activate
pip install -e .

python backtest_demo.py
python live_demo.py --duration 60   # or omit --duration to run until Ctrl+C
```

## Tests

[`tests/test_smoke.py`](tests/test_smoke.py) runs the same `Pipeline` for real against
WhiteBit's public API — no mocks — and checks the full cycle: historical fetch, both
indicators, the strategy, and `result.trades`. CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml))
installs tradingkit straight from the [framework repo's](https://github.com/nivolon/trading-framework)
`main` branch rather than the last PyPI release, on a push/PR and a weekly schedule, so this
is effectively the framework's own downstream regression test: a real breaking change here
gets caught before it ships to PyPI, not after.

```bash
pip install -e ".[dev]"
pytest -v
```

## The point

`backtest_demo.py` and `live_demo.py` build the identical `Pipeline` (same source class,
same indicators, same strategy) — one calls `pipeline.run(...)`, the other
`pipeline.run_live(...)`. Nothing about `RsiStreakStrategy` or the indicators changes
between research and live; only which data feeds them does.
