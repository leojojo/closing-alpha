from __future__ import annotations

from closing_alpha.domain import RawMarketEvent
from closing_alpha.normalization import (
    AUCTION_IMBALANCE,
    AUCTION_PRICE,
    AUCTION_VOLUME,
    RT_VOLUME,
    canonical_from_rt_volume,
    canonical_from_tick_price,
    canonical_from_tick_size,
)


def raw(event_type: str = "TEST", source_timestamp_ns: int | None = None) -> RawMarketEvent:
    return RawMarketEvent(
        session_id="session",
        provider="IBKR",
        instrument_id="instrument",
        request_id=100,
        callback_name="test",
        event_type=event_type,
        schema_version=1,
        source_timestamp_ns=source_timestamp_ns,
        receive_timestamp_ns=1_700_000_000_123_456_789,
        receive_monotonic_ns=12345,
        payload_json="{}",
    )


def test_auction_price_mapping() -> None:
    event = canonical_from_tick_price(raw(), AUCTION_PRICE, 3142.5)
    assert event is not None
    assert event.event_type == "AUCTION_PRICE"
    assert event.auction_price == 3142.5
    assert event.timestamp_basis == "receive"


def test_auction_size_mapping() -> None:
    volume = canonical_from_tick_size(raw(), AUCTION_VOLUME, 1_200_000)
    imbalance = canonical_from_tick_size(raw(), AUCTION_IMBALANCE, 180_000)
    assert volume is not None and volume.auction_volume == 1_200_000
    assert imbalance is not None and imbalance.auction_imbalance == 180_000


def test_rt_volume_preserves_source_timestamp() -> None:
    value = "3142.5;100;1700000000123;5678900;3138.25;true"
    event = canonical_from_rt_volume(raw(event_type=f"TICK_STRING_{RT_VOLUME}"), value)
    assert event is not None
    assert event.source_timestamp_ns == 1_700_000_000_123_000_000
    assert event.last_price == 3142.5
    assert event.last_size == 100
    assert event.cumulative_volume == 5_678_900
    assert event.rt_vwap == 3138.25
    assert event.timestamp_basis == "source"


def test_tick_size_none_returns_none() -> None:
    assert canonical_from_tick_size(raw(), AUCTION_VOLUME, None) is None
