from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

pl = pytest.importorskip("polars")

from closing_alpha.storage import CANONICAL_EVENT_SCHEMA, RAW_EVENT_SCHEMA  # noqa: E402

SCRIPT_PATH = Path(__file__).resolve().parent.parent / "scripts" / "dedup_events.py"


def _load_script_module():
    spec = importlib.util.spec_from_file_location("dedup_events", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    # Register in sys.modules so dataclasses work under Python 3.12+ with future annotations.
    import sys

    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


dedup_events_mod = _load_script_module()


def _write_raw_part(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows, schema=RAW_EVENT_SCHEMA).write_parquet(path, compression="zstd")


def _write_canonical_part(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows, schema=CANONICAL_EVENT_SCHEMA).write_parquet(path, compression="zstd")


def _raw_row(
    *,
    request_id: int,
    instrument_id: str = "inst-1",
    receive_timestamp_ns: int = 1000,
    receive_monotonic_ns: int = 2000,
    payload_json: str = '{"price":100.0,"tick_type":35}',
) -> dict:
    return {
        "session_id": "sess-1",
        "provider": "IBKR",
        "instrument_id": instrument_id,
        "request_id": request_id,
        "callback_name": "tickPrice",
        "event_type": "TICK_PRICE_35",
        "schema_version": 1,
        "source_timestamp_ns": None,
        "receive_timestamp_ns": receive_timestamp_ns,
        "receive_monotonic_ns": receive_monotonic_ns,
        "payload_json": payload_json,
    }


def _canonical_row(
    *,
    instrument_id: str = "inst-1",
    receive_timestamp_ns: int = 1000,
    receive_monotonic_ns: int = 2000,
    auction_price: float | None = 100.0,
) -> dict:
    return {
        "session_id": "sess-1",
        "instrument_id": instrument_id,
        "event_type": "AUCTION_PRICE",
        "source_timestamp_ns": None,
        "receive_timestamp_ns": receive_timestamp_ns,
        "receive_monotonic_ns": receive_monotonic_ns,
        "last_price": None,
        "last_size": None,
        "cumulative_volume": None,
        "bid_price": None,
        "bid_size": None,
        "ask_price": None,
        "ask_size": None,
        "auction_price": auction_price,
        "auction_volume": None,
        "auction_imbalance": None,
        "regulatory_imbalance": None,
        "rt_vwap": None,
        "event_timestamp_ns": receive_timestamp_ns,
        "timestamp_basis": "receive",
    }


def test_dry_run_reports_duplicates_without_modifying_files(tmp_path: Path, capsys) -> None:
    raw_path = (
        tmp_path
        / "raw_market_event"
        / "trading_date=2026-12-25"
        / "session_id=sess-1"
        / "part-000001.parquet"
    )
    can_path = (
        tmp_path
        / "canonical_market_event"
        / "trading_date=2026-12-25"
        / "session_id=sess-1"
        / "part-000001.parquet"
    )
    _write_raw_part(
        raw_path,
        [
            _raw_row(request_id=10001),
            _raw_row(request_id=10101),  # duplicate except request_id
        ],
    )
    _write_canonical_part(
        can_path,
        [
            _canonical_row(auction_price=100.0),
            _canonical_row(auction_price=100.0),  # exact duplicate
        ],
    )

    raw_bytes_before = raw_path.read_bytes()
    can_bytes_before = can_path.read_bytes()

    exit_code = dedup_events_mod.main(["--data-dir", str(tmp_path), "--date", "2026-12-25"])
    assert exit_code == 0

    out = capsys.readouterr().out
    assert "Mode: DRY-RUN" in out
    assert "duplicates=1" in out
    assert "duplicates=2" in out
    assert "no files were modified" in out

    assert raw_path.read_bytes() == raw_bytes_before
    assert can_path.read_bytes() == can_bytes_before
    assert list(tmp_path.rglob("*.tmp")) == []


def test_apply_deduplicates_within_and_across_parts_and_keeps_other_dates(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw_market_event" / "trading_date=2026-12-25" / "session_id=sess-1"
    can_dir = tmp_path / "canonical_market_event" / "trading_date=2026-12-25" / "session_id=sess-1"
    other_date_path = (
        tmp_path
        / "canonical_market_event"
        / "trading_date=2026-12-24"
        / "session_id=sess-0"
        / "part-000001.parquet"
    )

    # Raw: dup within part-1 (different request_id), cross-part dup in part-2, and unique row.
    _write_raw_part(
        raw_dir / "part-000001.parquet",
        [
            _raw_row(request_id=10001, receive_timestamp_ns=1000, receive_monotonic_ns=2000),
            _raw_row(request_id=10099, receive_timestamp_ns=1000, receive_monotonic_ns=2000),
            _raw_row(
                request_id=10002,
                instrument_id="inst-2",
                receive_timestamp_ns=1001,
                receive_monotonic_ns=2001,
            ),
        ],
    )
    _write_raw_part(
        raw_dir / "part-000002.parquet",
        [
            # Duplicate of row 1 in part-000001 (different request_id only)
            _raw_row(request_id=10200, receive_timestamp_ns=1000, receive_monotonic_ns=2000),
            # Different payload -> NOT a duplicate
            _raw_row(
                request_id=10201,
                receive_timestamp_ns=1000,
                receive_monotonic_ns=2000,
                payload_json='{"price":101.0,"tick_type":35}',
            ),
        ],
    )

    # Canonical: exact dup within part-1, cross-part dup in part-2, different price kept.
    _write_canonical_part(
        can_dir / "part-000001.parquet",
        [
            _canonical_row(auction_price=100.0, receive_timestamp_ns=1000),
            _canonical_row(auction_price=100.0, receive_timestamp_ns=1000),
        ],
    )
    _write_canonical_part(
        can_dir / "part-000002.parquet",
        [
            _canonical_row(auction_price=100.0, receive_timestamp_ns=1000),
            _canonical_row(auction_price=101.0, receive_timestamp_ns=1000),
        ],
    )

    # Other trading_date must never be touched even with duplicates.
    _write_canonical_part(
        other_date_path,
        [
            _canonical_row(auction_price=50.0),
            _canonical_row(auction_price=50.0),
        ],
    )
    other_bytes_before = other_date_path.read_bytes()

    exit_code = dedup_events_mod.main(
        ["--data-dir", str(tmp_path), "--date", "2026-12-25", "--apply"]
    )
    assert exit_code == 0

    raw_p1 = pl.read_parquet(raw_dir / "part-000001.parquet")
    raw_p2 = pl.read_parquet(raw_dir / "part-000002.parquet")
    assert raw_p1.schema == RAW_EVENT_SCHEMA
    assert raw_p2.schema == RAW_EVENT_SCHEMA
    assert raw_p1.height == 2
    assert raw_p2.height == 1
    assert raw_p1["request_id"].to_list() == [10001, 10002]
    assert raw_p2["request_id"].to_list() == [10201]

    can_p1 = pl.read_parquet(can_dir / "part-000001.parquet")
    can_p2 = pl.read_parquet(can_dir / "part-000002.parquet")
    assert can_p1.schema == CANONICAL_EVENT_SCHEMA
    assert can_p2.schema == CANONICAL_EVENT_SCHEMA
    assert can_p1.height == 1
    assert can_p2.height == 1
    assert can_p2["auction_price"].to_list() == [101.0]

    assert other_date_path.read_bytes() == other_bytes_before
    # No backup or temporary files left behind.
    assert list(tmp_path.rglob("*.tmp")) == []
    assert list(tmp_path.rglob("*.bak")) == []


def test_apply_handles_all_duplicate_second_part_with_empty_schema(tmp_path: Path) -> None:
    can_dir = tmp_path / "canonical_market_event" / "trading_date=2026-12-25" / "session_id=sess-1"
    _write_canonical_part(can_dir / "part-000001.parquet", [_canonical_row(auction_price=100.0)])
    _write_canonical_part(can_dir / "part-000002.parquet", [_canonical_row(auction_price=100.0)])

    exit_code = dedup_events_mod.main(
        ["--data-dir", str(tmp_path), "--date", "2026-12-25", "--apply"]
    )
    assert exit_code == 0

    p1 = pl.read_parquet(can_dir / "part-000001.parquet")
    p2 = pl.read_parquet(can_dir / "part-000002.parquet")
    assert p1.height == 1
    assert p2.height == 0
    assert p2.schema == CANONICAL_EVENT_SCHEMA


def test_missing_data_dir_and_invalid_date_return_nonzero(tmp_path: Path) -> None:
    assert (
        dedup_events_mod.main(["--data-dir", str(tmp_path / "missing"), "--date", "2026-12-25"])
        == 1
    )
    assert dedup_events_mod.main(["--data-dir", str(tmp_path), "--date", "not-a-date"]) == 1


def test_missing_partition_for_valid_date_is_clean_noop(tmp_path: Path, capsys) -> None:
    assert dedup_events_mod.main(["--data-dir", str(tmp_path), "--date", "2026-12-25"]) == 0
    out = capsys.readouterr().out
    assert "files=0" in out
    assert "duplicates=0" in out


def test_dedup_does_not_rewrite_clean_file(tmp_path: Path) -> None:
    can_path = (
        tmp_path
        / "canonical_market_event"
        / "trading_date=2026-12-25"
        / "session_id=sess-1"
        / "part-000001.parquet"
    )
    _write_canonical_part(
        can_path,
        [
            _canonical_row(auction_price=100.0, receive_timestamp_ns=1000),
            _canonical_row(auction_price=101.0, receive_timestamp_ns=1001),
        ],
    )
    before = can_path.read_bytes()
    exit_code = dedup_events_mod.main(
        ["--data-dir", str(tmp_path), "--date", "2026-12-25", "--apply"]
    )
    assert exit_code == 0
    assert can_path.read_bytes() == before
