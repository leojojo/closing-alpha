from __future__ import annotations

import logging
import time

import pytest

pl = pytest.importorskip("polars")

# E402: these imports must come after importorskip, otherwise importing
# closing_alpha.storage fails first when polars is not installed.
from closing_alpha.domain import CanonicalMarketEvent, RawMarketEvent  # noqa: E402
from closing_alpha.storage import (  # noqa: E402
    CANONICAL_EVENT_SCHEMA,
    RAW_EVENT_SCHEMA,
    ParquetEventStore,
)


def _make_raw(
    session_id: str = "session",
    *,
    source_timestamp_ns: int | None = None,
    receive_timestamp_ns: int | None = None,
    instrument_id: str | None = "instrument",
    request_id: int | None = 1,
    callback_name: str = "tickPrice",
    event_type: str = "TICK_PRICE_1",
) -> RawMarketEvent:
    return RawMarketEvent(
        session_id=session_id,
        provider="IBKR",
        instrument_id=instrument_id,
        request_id=request_id,
        callback_name=callback_name,
        event_type=event_type,
        schema_version=1,
        source_timestamp_ns=source_timestamp_ns,
        receive_timestamp_ns=(
            receive_timestamp_ns if receive_timestamp_ns is not None else time.time_ns()
        ),
        receive_monotonic_ns=time.monotonic_ns(),
        payload_json='{"price":3142.5}',
    )


def _make_canonical(
    session_id: str = "session",
    *,
    event_type: str = "AUCTION_PRICE",
    source_timestamp_ns: int | None = None,
    receive_timestamp_ns: int | None = None,
    **fields: float | None,
) -> CanonicalMarketEvent:
    return CanonicalMarketEvent(
        session_id=session_id,
        instrument_id="instrument",
        event_type=event_type,
        source_timestamp_ns=source_timestamp_ns,
        receive_timestamp_ns=(
            receive_timestamp_ns if receive_timestamp_ns is not None else time.time_ns()
        ),
        receive_monotonic_ns=time.monotonic_ns(),
        **fields,
    )



def test_parquet_store_writes_raw_and_canonical(tmp_path) -> None:
    store = ParquetEventStore(tmp_path, "session", batch_size=1, flush_interval_seconds=0.01)
    store.start()
    now = time.time_ns()
    raw = _make_raw(event_type="TICK_PRICE_35", receive_timestamp_ns=now)
    canonical = _make_canonical(receive_timestamp_ns=now, auction_price=3142.5)
    assert store.append(raw, canonical)
    store.close()

    raw_files = list(tmp_path.glob("raw_market_event/**/*.parquet"))
    canonical_files = list(tmp_path.glob("canonical_market_event/**/*.parquet"))
    assert len(raw_files) == 1
    assert len(canonical_files) == 1
    assert pl.read_parquet(raw_files[0]).height == 1
    assert pl.read_parquet(canonical_files[0])["auction_price"].to_list() == [3142.5]
    assert store.stats() == {
        "raw_files_written": 1,
        "canonical_files_written": 1,
        "raw_events_written": 1,
        "canonical_events_written": 1,
        "unflushed_raw_events": 0,
        "unflushed_canonical_events": 0,
        "queued_events": 0,
        "failure_phase": None,
    }


def test_parquet_store_handles_non_null_after_100_nulls_in_same_batch(tmp_path) -> None:
    """Regression test for Polars default infer_schema_length=100 ComputeError."""
    store = ParquetEventStore(tmp_path, "session", batch_size=5000, flush_interval_seconds=60.0)
    store.start()
    now = time.time_ns()
    for _ in range(100):
        assert store.append(
            _make_raw(receive_timestamp_ns=now),
            _make_canonical(event_type="BID_PRICE", receive_timestamp_ns=now, bid_price=100),
        )
    source_ts = 1_700_000_000_123_000_000
    assert store.append(
        _make_raw(
            source_timestamp_ns=source_ts,
            receive_timestamp_ns=now,
            instrument_id="instrument-2",
            request_id=2,
            callback_name="tickString",
            event_type="TICK_STRING_48",
        ),
        _make_canonical(
            event_type="AUCTION_PRICE",
            source_timestamp_ns=source_ts,
            receive_timestamp_ns=now,
            bid_price=100.5,
            auction_price=3142.5,
            auction_volume=1000.0,
            auction_imbalance=50.0,
            regulatory_imbalance=10.0,
            rt_vwap=3140.25,
        ),
    )
    store.close()

    raw_df = pl.read_parquet(next(tmp_path.glob("raw_market_event/**/*.parquet")))
    canonical_df = pl.read_parquet(next(tmp_path.glob("canonical_market_event/**/*.parquet")))
    assert raw_df.schema == RAW_EVENT_SCHEMA
    assert canonical_df.schema == CANONICAL_EVENT_SCHEMA
    assert raw_df.height == 101
    assert canonical_df.height == 101
    assert raw_df["source_timestamp_ns"][-1] == source_ts
    assert canonical_df["bid_price"][-1] == 100.5
    assert canonical_df["auction_price"][-1] == 3142.5
    assert store.stats()["raw_events_written"] == 101
    assert store.stats()["canonical_events_written"] == 101


def test_parquet_store_all_null_nullable_columns_keep_schema(tmp_path) -> None:
    store = ParquetEventStore(tmp_path, "session", batch_size=5000, flush_interval_seconds=60.0)
    store.start()
    now = time.time_ns()
    assert store.append(
        _make_raw(receive_timestamp_ns=now, instrument_id=None, request_id=None),
        _make_canonical(event_type="BID_PRICE", receive_timestamp_ns=now, bid_price=100.0),
    )
    store.close()

    raw_df = pl.read_parquet(next(tmp_path.glob("raw_market_event/**/*.parquet")))
    canonical_df = pl.read_parquet(next(tmp_path.glob("canonical_market_event/**/*.parquet")))
    assert raw_df.schema == RAW_EVENT_SCHEMA
    assert canonical_df.schema == CANONICAL_EVENT_SCHEMA


def test_parquet_store_double_close_is_noop_when_healthy(tmp_path) -> None:
    store = ParquetEventStore(tmp_path, "session", batch_size=10, flush_interval_seconds=60.0)
    store.start()
    assert store.append(_make_raw(), _make_canonical(auction_price=100.0))
    store.close()
    store.close()
    assert store.queue.qsize() == 0
    assert not store.append(_make_raw(), None)


def test_parquet_store_shutdown_flush_failure_preserves_cause_and_stats(
    tmp_path, monkeypatch, caplog
) -> None:
    store = ParquetEventStore(tmp_path, "session", batch_size=5000, flush_interval_seconds=60.0)
    store.start()
    now = time.time_ns()
    assert store.append(
        _make_raw(receive_timestamp_ns=now), _make_canonical(receive_timestamp_ns=now)
    )

    def boom(*_args, **_kwargs) -> None:
        raise OSError("simulated disk full")

    monkeypatch.setattr(pl.DataFrame, "write_parquet", boom)

    with (
        caplog.at_level(logging.ERROR),
        pytest.raises(RuntimeError, match="event writer failed") as exc_info,
    ):
        store.close()

    exc = exc_info.value
    assert isinstance(exc.__cause__, OSError)
    assert "simulated disk full" in str(exc.__cause__)
    assert "phase=shutdown_flush" in str(exc)
    assert "raw_files=0" in str(exc)
    assert "canonical_files=0" in str(exc)
    assert "unflushed_raw=1" in str(exc)
    assert "unflushed_canonical=1" in str(exc)
    assert list(tmp_path.glob("**/*.tmp")) == []
    assert list(tmp_path.glob("**/*.parquet")) == []
    assert "event writer failed during shutdown_flush" in caplog.text

    # Calling close() again after failure still reports the original failure.
    with pytest.raises(RuntimeError, match="phase=shutdown_flush") as second_exc:
        store.close()
    assert isinstance(second_exc.value.__cause__, OSError)


def test_parquet_store_counts_partial_write_when_canonical_fails(tmp_path, monkeypatch) -> None:
    store = ParquetEventStore(tmp_path, "session", batch_size=5000, flush_interval_seconds=60.0)
    store.start()
    now = time.time_ns()
    assert store.append(
        _make_raw(receive_timestamp_ns=now), _make_canonical(receive_timestamp_ns=now)
    )

    original_write_parquet = pl.DataFrame.write_parquet
    calls = 0

    def fail_on_canonical(self, *args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise PermissionError("canonical file locked")
        return original_write_parquet(self, *args, **kwargs)

    monkeypatch.setattr(pl.DataFrame, "write_parquet", fail_on_canonical)

    with pytest.raises(RuntimeError, match="event writer failed") as exc_info:
        store.close()

    exc = exc_info.value
    assert isinstance(exc.__cause__, PermissionError)
    assert "raw_files=1" in str(exc)
    assert "canonical_files=0" in str(exc)
    assert "raw_events=1" in str(exc)
    assert "canonical_events=0" in str(exc)
    assert len(list(tmp_path.glob("raw_market_event/**/*.parquet"))) == 1
    assert len(list(tmp_path.glob("canonical_market_event/**/*.parquet"))) == 0
    assert list(tmp_path.glob("**/*.tmp")) == []
