# hb-market-data

Live market data adapter for Hummingbot — implements `MarketDataProtocol` from [hb-strategy-framework](https://github.com/MementoRC/hb-strategy-framework).

## Overview

This package provides `LiveMarketData`, a concrete implementation that wraps Hummingbot's `MarketDataProvider` to satisfy the strategy framework's market data protocol.

## MarketSnapshot port

`market_data.MarketSnapshot` is a `runtime_checkable` Protocol covering only the
price and order-book snapshot surface: `get_mid_price`, `get_price_by_type` and
`get_order_book_snapshot`. Candles and lifecycle (ready/stop/time) are excluded.
`LiveMarketData` satisfies it; core `MarketDataProvider` stays the composer and
delegates snapshots to this port. Known divergence from upstream
`MarketDataProvider`:

- `get_order_book_snapshot` returns an `OrderBookSnapshot`, not upstream's `(DataFrame, DataFrame)` tuple.

Snapshot timestamp: `OrderBookSnapshot.timestamp` (ms) is taken from the order
book's own `timestamp` (seconds, converted to ms) when it is present and valid
(a positive number). Otherwise it falls back to wall-clock `time.time()` in ms.

## Installation

```bash
pip install hb-market-data
```

## Development

```bash
pixi install
pixi run check
```

## License

Apache-2.0
