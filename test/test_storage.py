from __future__ import annotations

import time

import pytest

pl = pytest.importorskip("polars")

# E402: these imports must come after importorskip, otherwise importing
# closing_alpha.storage fails first when polars is not installed.
from closing_alpha.domain import CanonicalMarketEvent, RawMarketEvent  # noqa: E402
from closing_alpha.storage import ParquetEventStore  # noqa: E402


def test_parquet_store_writes_raw_and_canonical(tmp_path) -> None:
    store = ParquetEventStore(tmp_path, "session", batch_size=1, flush_interval_seconds=0.01)
    store.start()
    now = time.time_ns()
    raw = RawMarketEvent(
        session_id="session",
        provider="IBKR",
        instrument_id="instrument",
        request_id=1,
        callback_name="tickPrice",
        event_type="TICK_PRICE_35",
        schema_version=1,
        source_timestamp_ns=None,
        receive_timestamp_ns=now,
        receive_monotonic_ns=time.monotonic_ns(),
        payload_json='{"price":3142.5}',
    )
    canonical = CanonicalMarketEvent(
        session_id="session",
        instrument_id="instrument",
        event_type="AUCTION_PRICE",
        source_timestamp_ns=None,
        receive_timestamp_ns=now,
        receive_monotonic_ns=time.monotonic_ns(),
        auction_price=3142.5,
    )
    assert store.append(raw, canonical)
    store.close()

    raw_files = list(tmp_path.glob("raw_market_event/**/*.parquet"))
    canonical_files = list(tmp_path.glob("canonical_market_event/**/*.parquet"))
    assert len(raw_files) == 1
    assert len(canonical_files) == 1
    assert pl.read_parquet(raw_files[0]).height == 1
    assert pl.read_parquet(canonical_files[0])["auction_price"].to_list() == [3142.5]
