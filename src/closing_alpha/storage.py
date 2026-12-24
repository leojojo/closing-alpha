from __future__ import annotations

import contextlib
import json
import logging
import threading
import time
from collections import defaultdict
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from queue import Empty, Full, Queue
from typing import Any
from zoneinfo import ZoneInfo

import polars as pl

from closing_alpha.domain import CanonicalMarketEvent, RawMarketEvent, SessionState

LOGGER = logging.getLogger(__name__)

_STOP = object()

RAW_EVENT_SCHEMA: dict[str, pl.DataType] = {
    "session_id": pl.String,
    "provider": pl.String,
    "instrument_id": pl.String,
    "request_id": pl.Int64,
    "callback_name": pl.String,
    "event_type": pl.String,
    "schema_version": pl.Int64,
    "source_timestamp_ns": pl.Int64,
    "receive_timestamp_ns": pl.Int64,
    "receive_monotonic_ns": pl.Int64,
    "payload_json": pl.String,
}

CANONICAL_EVENT_SCHEMA: dict[str, pl.DataType] = {
    "session_id": pl.String,
    "instrument_id": pl.String,
    "event_type": pl.String,
    "source_timestamp_ns": pl.Int64,
    "receive_timestamp_ns": pl.Int64,
    "receive_monotonic_ns": pl.Int64,
    "last_price": pl.Float64,
    "last_size": pl.Float64,
    "cumulative_volume": pl.Float64,
    "bid_price": pl.Float64,
    "bid_size": pl.Float64,
    "ask_price": pl.Float64,
    "ask_size": pl.Float64,
    "auction_price": pl.Float64,
    "auction_volume": pl.Float64,
    "auction_imbalance": pl.Float64,
    "regulatory_imbalance": pl.Float64,
    "rt_vwap": pl.Float64,
    "event_timestamp_ns": pl.Int64,
    "timestamp_basis": pl.String,
}


class SessionManifest:
    def __init__(self, path: Path, state: SessionState) -> None:
        self.path = path
        self.state = state
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.write()

    def write(self) -> None:
        temporary = self.path.with_suffix(".tmp")
        temporary.write_text(
            json.dumps(self.state.as_dict(), indent=2, sort_keys=True), encoding="utf-8"
        )
        temporary.replace(self.path)


class ParquetEventStore:
    """Asynchronous event persistence so IBKR callbacks do not perform disk I/O."""

    def __init__(
        self,
        root: str | Path,
        session_id: str,
        timezone_name: str = "Asia/Tokyo",
        batch_size: int = 5000,
        flush_interval_seconds: float = 2.0,
        queue_capacity: int = 200000,
    ) -> None:
        self.root = Path(root)
        self.session_id = session_id
        self.timezone = ZoneInfo(timezone_name)
        self.batch_size = batch_size
        self.flush_interval_seconds = flush_interval_seconds
        self.queue: Queue[tuple[RawMarketEvent, CanonicalMarketEvent | None] | object] = Queue(
            maxsize=queue_capacity
        )
        self._thread = threading.Thread(
            target=self._writer_loop, name="parquet-writer", daemon=True
        )
        self._part = 0
        self._raw_files_written = 0
        self._canonical_files_written = 0
        self._raw_events_written = 0
        self._canonical_events_written = 0
        self._unflushed_raw = 0
        self._unflushed_canonical = 0
        self._failure_phase: str | None = None
        self._failure: BaseException | None = None
        self._started = False
        self._closed = False

    @property
    def failure(self) -> BaseException | None:
        return self._failure

    def stats(self) -> dict[str, Any]:
        return {
            "raw_files_written": self._raw_files_written,
            "canonical_files_written": self._canonical_files_written,
            "raw_events_written": self._raw_events_written,
            "canonical_events_written": self._canonical_events_written,
            "unflushed_raw_events": self._unflushed_raw,
            "unflushed_canonical_events": self._unflushed_canonical,
            "queued_events": self.queue.qsize(),
            "failure_phase": self._failure_phase,
        }

    def _format_stats(self) -> str:
        info = self.stats()
        parts = []
        if info["failure_phase"] is not None:
            parts.append(f"phase={info['failure_phase']}")
        parts.extend(
            [
                f"raw_files={info['raw_files_written']}",
                f"canonical_files={info['canonical_files_written']}",
                f"raw_events={info['raw_events_written']}",
                f"canonical_events={info['canonical_events_written']}",
                f"unflushed_raw={info['unflushed_raw_events']}",
                f"unflushed_canonical={info['unflushed_canonical_events']}",
                f"queued={info['queued_events']}",
            ]
        )
        return ", ".join(parts)

    def _writer_error(self) -> RuntimeError:
        if self._failure is not None:
            detail = f"{type(self._failure).__name__}: {self._failure}"
            return RuntimeError(f"event writer failed: {detail} [{self._format_stats()}]")
        return RuntimeError(f"event writer failed [{self._format_stats()}]")

    def start(self) -> None:
        if self._started:
            return
        self._thread.start()
        self._started = True

    def append(self, raw: RawMarketEvent, canonical: CanonicalMarketEvent | None) -> bool:
        if self._failure is not None or self._closed:
            return False
        try:
            self.queue.put_nowait((raw, canonical))
            return True
        except Full:
            return False

    def close(self, timeout: float = 30.0) -> None:
        if not self._started:
            return
        if self._failure is not None:
            self._closed = True
            raise self._writer_error() from self._failure
        if self._closed:
            return
        try:
            self.queue.put_nowait(_STOP)
        except Full:
            # Queue is full and the writer may have died; do not block.
            # Drain one item to make room, then retry once.
            with contextlib.suppress(Empty):
                self.queue.get_nowait()
            try:
                self.queue.put_nowait(_STOP)
            except Full as exc:
                if self._failure is not None:
                    self._closed = True
                    raise self._writer_error() from self._failure
                raise TimeoutError(
                    f"event writer queue full; could not stop writer [{self._format_stats()}]"
                ) from exc
        self._thread.join(timeout=timeout)
        if self._thread.is_alive():
            raise TimeoutError(
                f"event writer did not stop within timeout [{self._format_stats()}]"
            )
        self._closed = True
        if self._failure is not None:
            raise self._writer_error() from self._failure

    def _writer_loop(self) -> None:
        raw_batch: list[RawMarketEvent] = []
        canonical_batch: list[CanonicalMarketEvent] = []
        deadline = time.monotonic() + self.flush_interval_seconds
        phase = "loop"

        try:
            while True:
                remaining = max(0.0, deadline - time.monotonic())
                try:
                    item = self.queue.get(timeout=remaining)
                except Empty:
                    item = None

                if item is _STOP:
                    phase = "shutdown_flush"
                    self._flush(raw_batch, canonical_batch)
                    return

                if item is not None:
                    raw, canonical = item
                    raw_batch.append(raw)
                    if canonical is not None:
                        canonical_batch.append(canonical)

                if len(raw_batch) >= self.batch_size or time.monotonic() >= deadline:
                    phase = "batch_flush" if len(raw_batch) >= self.batch_size else "interval_flush"
                    self._flush(raw_batch, canonical_batch)
                    raw_batch = []
                    canonical_batch = []
                    deadline = time.monotonic() + self.flush_interval_seconds
                    phase = "loop"
        except BaseException as exc:  # preserve writer failures for the owning process
            self._failure_phase = phase
            self._unflushed_raw = len(raw_batch)
            self._unflushed_canonical = len(canonical_batch)
            self._failure = exc
            LOGGER.exception("event writer failed during %s [%s]", phase, self._format_stats())

    def _flush(
        self,
        raw_events: Iterable[RawMarketEvent],
        canonical_events: Iterable[CanonicalMarketEvent],
    ) -> None:
        raw_rows = [event.as_row() for event in raw_events]
        canonical_rows = [event.as_row() for event in canonical_events]
        if not raw_rows and not canonical_rows:
            return

        self._part += 1
        if raw_rows:
            self._write_partitioned("raw_market_event", raw_rows, RAW_EVENT_SCHEMA)
        if canonical_rows:
            self._write_partitioned(
                "canonical_market_event", canonical_rows, CANONICAL_EVENT_SCHEMA
            )

    def _write_partitioned(
        self,
        table: str,
        rows: list[dict[str, Any]],
        schema: dict[str, pl.DataType],
    ) -> None:
        grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in rows:
            timestamp_ns = int(row["receive_timestamp_ns"])
            receive_time = datetime.fromtimestamp(timestamp_ns / 1_000_000_000, tz=UTC)
            trading_date = receive_time.astimezone(self.timezone).date().isoformat()
            grouped[trading_date].append(row)

        for trading_date, date_rows in grouped.items():
            directory = (
                self.root / table / f"trading_date={trading_date}" / f"session_id={self.session_id}"
            )
            directory.mkdir(parents=True, exist_ok=True)
            path = directory / f"part-{self._part:06d}.parquet"
            temporary = path.with_suffix(".tmp")
            try:
                pl.DataFrame(date_rows, schema=schema).write_parquet(
                    temporary, compression="zstd", statistics=True
                )
                temporary.replace(path)
            except BaseException:
                with contextlib.suppress(OSError):
                    temporary.unlink(missing_ok=True)
                raise
            if table == "raw_market_event":
                self._raw_files_written += 1
                self._raw_events_written += len(date_rows)
            else:
                self._canonical_files_written += 1
                self._canonical_events_written += len(date_rows)
