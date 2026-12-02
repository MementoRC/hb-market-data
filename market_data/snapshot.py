"""MarketSnapshot port: the price / order-book snapshot surface.

Core ``MarketDataProvider`` stays the L3 composer and delegates price and
order-book snapshots to this port (MementoRC/hummingbot#74). Candles and
lifecycle (ready/stop/time) are deliberately not part of this Protocol.
"""

from __future__ import annotations

from decimal import Decimal  # noqa: TC003
from typing import Protocol, runtime_checkable

from data_type_primitives.order_book import OrderBookSnapshot  # noqa: TC002

from market_data.hb_compat.common import PriceType  # noqa: TC001


@runtime_checkable
class MarketSnapshot(Protocol):
    """Synchronous price and order-book snapshot access for a bound connector."""

    def get_mid_price(self, trading_pair: str) -> Decimal: ...

    def get_price_by_type(self, trading_pair: str, price_type: PriceType) -> Decimal: ...

    def get_order_book_snapshot(self, trading_pair: str) -> OrderBookSnapshot: ...
