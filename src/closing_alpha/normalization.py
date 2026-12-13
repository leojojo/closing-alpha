from __future__ import annotations

import json
from decimal import Decimal
from typing import Any

from closing_alpha.domain import CanonicalMarketEvent, RawMarketEvent

BID_SIZE = 0
BID_PRICE = 1
ASK_PRICE = 2
ASK_SIZE = 3
LAST_PRICE = 4
LAST_SIZE = 5
VOLUME = 8
AUCTION_VOLUME = 34
AUCTION_PRICE = 35
AUCTION_IMBALANCE = 36
RT_VOLUME = 48
REGULATORY_IMBALANCE = 61


def _number(value: Any) -> float:
    if value is None:
        return float("nan")
    if isinstance(value, Decimal):
        return float(value)
    return float(value)


def serialize_payload(payload: dict[str, Any]) -> str:
    def default(value: Any) -> Any:
        if isinstance(value, Decimal):
            return str(value)
        if hasattr(value, "__dict__"):
            return vars(value)
        return str(value)

    return json.dumps(payload, default=default, separators=(",", ":"), sort_keys=True)


def canonical_from_tick_price(
    raw: RawMarketEvent, tick_type: int, price: float
) -> CanonicalMarketEvent | None:
    fields: dict[str, float] = {}
    event_type = "PRICE"

    if tick_type == BID_PRICE:
        fields["bid_price"] = price
        event_type = "BID_PRICE"
    elif tick_type == ASK_PRICE:
        fields["ask_price"] = price
        event_type = "ASK_PRICE"
    elif tick_type == LAST_PRICE:
        fields["last_price"] = price
        event_type = "LAST_PRICE"
    elif tick_type == AUCTION_PRICE:
        fields["auction_price"] = price
        event_type = "AUCTION_PRICE"
    else:
        return None

    if raw.instrument_id is None:
        return None

    return CanonicalMarketEvent(
        session_id=raw.session_id,
        instrument_id=raw.instrument_id,
        event_type=event_type,
        source_timestamp_ns=raw.source_timestamp_ns,
        receive_timestamp_ns=raw.receive_timestamp_ns,
        receive_monotonic_ns=raw.receive_monotonic_ns,
        **fields,
    )


def canonical_from_tick_size(
    raw: RawMarketEvent, tick_type: int, size: Any
) -> CanonicalMarketEvent | None:
    if size is None:
        return None
    value = _number(size)
    fields: dict[str, float] = {}
    event_type = "SIZE"

    if tick_type == BID_SIZE:
        fields["bid_size"] = value
        event_type = "BID_SIZE"
    elif tick_type == ASK_SIZE:
        fields["ask_size"] = value
        event_type = "ASK_SIZE"
    elif tick_type == LAST_SIZE:
        fields["last_size"] = value
        event_type = "LAST_SIZE"
    elif tick_type == VOLUME:
        fields["cumulative_volume"] = value
        event_type = "VOLUME"
    elif tick_type == AUCTION_VOLUME:
        fields["auction_volume"] = value
        event_type = "AUCTION_VOLUME"
    elif tick_type == AUCTION_IMBALANCE:
        fields["auction_imbalance"] = value
        event_type = "AUCTION_IMBALANCE"
    elif tick_type == REGULATORY_IMBALANCE:
        fields["regulatory_imbalance"] = value
        event_type = "REGULATORY_IMBALANCE"
    else:
        return None

    if raw.instrument_id is None:
        return None

    return CanonicalMarketEvent(
        session_id=raw.session_id,
        instrument_id=raw.instrument_id,
        event_type=event_type,
        source_timestamp_ns=raw.source_timestamp_ns,
        receive_timestamp_ns=raw.receive_timestamp_ns,
        receive_monotonic_ns=raw.receive_monotonic_ns,
        **fields,
    )


def canonical_from_rt_volume(raw: RawMarketEvent, value: str) -> CanonicalMarketEvent | None:
    if raw.instrument_id is None or not value:
        return None

    parts = value.split(";")
    if len(parts) < 6:
        return None

    price_text, size_text, timestamp_ms_text, total_volume_text, vwap_text, _single_trade = parts[
        :6
    ]
    try:
        source_timestamp_ns = int(timestamp_ms_text) * 1_000_000
        price = float(price_text)
        size = float(size_text)
        total_volume = float(total_volume_text)
        vwap = float(vwap_text)
    except ValueError:
        return None

    return CanonicalMarketEvent(
        session_id=raw.session_id,
        instrument_id=raw.instrument_id,
        event_type="RT_VOLUME",
        source_timestamp_ns=source_timestamp_ns,
        receive_timestamp_ns=raw.receive_timestamp_ns,
        receive_monotonic_ns=raw.receive_monotonic_ns,
        last_price=price,
        last_size=size,
        cumulative_volume=total_volume,
        rt_vwap=vwap,
    )
