"""Tests for the MarketSnapshot Protocol and LiveMarketData parity."""

from __future__ import annotations

import time
from decimal import Decimal
from unittest.mock import MagicMock

import pandas as pd
import pytest
from data_type_primitives.order_book import OrderBookSnapshot

from market_data import MarketSnapshot
from market_data.hb_compat.common import PriceType
from market_data.live_market_data import LiveMarketData


def _provider() -> MagicMock:
    provider = MagicMock()
    ob = MagicMock()
    ob.snapshot = (
        pd.DataFrame([(100.5, 2.0)], columns=["price", "quantity"]),
        pd.DataFrame([(101.5, 3.0)], columns=["price", "quantity"]),
    )
    ob.timestamp = 123.0
    provider.get_order_book.return_value = ob
    return provider


def test_live_market_data_is_market_snapshot() -> None:
    assert isinstance(LiveMarketData(_provider(), "binance"), MarketSnapshot)


def test_object_missing_method_is_not_market_snapshot() -> None:
    class Partial:
        def get_mid_price(self, trading_pair: str) -> Decimal:
            return Decimal(1)

    assert not isinstance(Partial(), MarketSnapshot)


def test_get_mid_price_delegates_with_bound_connector() -> None:
    provider = _provider()
    provider.get_price_by_type.return_value = Decimal("100")
    result = LiveMarketData(provider, "binance").get_mid_price("BTC-USDT")
    assert result == Decimal("100")
    provider.get_price_by_type.assert_called_once_with("binance", "BTC-USDT", PriceType.MidPrice)


@pytest.mark.parametrize("price_type", [PriceType.BestBid, PriceType.BestAsk, PriceType.LastTrade])
def test_get_price_by_type_delegates(price_type: PriceType) -> None:
    provider = _provider()
    provider.get_price_by_type.return_value = Decimal("42")
    result = LiveMarketData(provider, "kraken").get_price_by_type("ETH-USDT", price_type)
    assert result == Decimal("42")
    provider.get_price_by_type.assert_called_once_with("kraken", "ETH-USDT", price_type)


def test_get_order_book_snapshot_built_from_provider_order_book() -> None:
    provider = _provider()
    snap = LiveMarketData(provider, "binance").get_order_book_snapshot("BTC-USDT")
    provider.get_order_book.assert_called_once_with("binance", "BTC-USDT")
    assert isinstance(snap, OrderBookSnapshot)
    assert [(e.price, e.quantity) for e in snap.bids] == [(Decimal("100.5"), Decimal("2.0"))]
    assert [(e.price, e.quantity) for e in snap.asks] == [(Decimal("101.5"), Decimal("3.0"))]


def test_divergence_snapshot_is_not_dataframe_tuple() -> None:
    """Upstream returns (bids_df, asks_df); this port returns an OrderBookSnapshot."""
    snap = LiveMarketData(_provider(), "binance").get_order_book_snapshot("BTC-USDT")
    assert isinstance(snap, OrderBookSnapshot)
    assert not isinstance(snap, tuple)


def test_timestamp_from_order_book_in_ms(monkeypatch: pytest.MonkeyPatch) -> None:
    """Snapshot timestamp is the order book's own timestamp (s) normalised to ms."""
    monkeypatch.setattr(time, "time", lambda: 1_700_000_000.5)
    provider = _provider()
    provider.get_order_book.return_value.timestamp = 1_600_000_000.25
    snap = LiveMarketData(provider, "binance").get_order_book_snapshot("BTC-USDT")
    assert snap.timestamp == 1_600_000_000_250


def test_timestamp_falls_back_to_wall_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(time, "time", lambda: 1_700_000_000.5)
    provider = _provider()
    provider.get_order_book.return_value.timestamp = None
    snap = LiveMarketData(provider, "binance").get_order_book_snapshot("BTC-USDT")
    assert snap.timestamp == 1_700_000_000_500


def test_type_hints_resolve() -> None:
    import typing

    typing.get_type_hints(MarketSnapshot.get_order_book_snapshot)
    typing.get_type_hints(LiveMarketData.get_price_by_type)
