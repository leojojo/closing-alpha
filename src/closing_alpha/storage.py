from __future__ import annotations

import contextlib
import json
import threading
import time
from collections import defaultdict
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from queue import Empty, Full, Queue
from zoneinfo import ZoneInfo

import polars as pl

from closing_alpha.domain import CanonicalMarketEvent, RawMarketEvent, SessionState

_STOP = object()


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
        self._failure: BaseException | None = None
        self._started = False

    @property
    def failure(self) -> BaseException | None:
        return self._failure

    def start(self) -> None:
        if self._started:
            return
        self._thread.start()
        self._started = True

    def append(self, raw: RawMarketEvent, canonical: CanonicalMarketEvent | None) -> bool:
        if self._failure is not None:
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
            raise RuntimeError("event writer failed") from self._failure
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
                    raise RuntimeError("event writer failed") from self._failure
                raise TimeoutError("event writer queue full; could not stop writer") from exc
        self._thread.join(timeout=timeout)
        if self._thread.is_alive():
            raise TimeoutError("event writer did not stop within timeout")
        if self._failure is not None:
            raise RuntimeError("event writer failed") from self._failure

    def _writer_loop(self) -> None:
        raw_batch: list[RawMarketEvent] = []
        canonical_batch: list[CanonicalMarketEvent] = []
        deadline = time.monotonic() + self.flush_interval_seconds

        try:
            while True:
                remaining = max(0.0, deadline - time.monotonic())
                try:
                    item = self.queue.get(timeout=remaining)
                except Empty:
                    item = None

                if item is _STOP:
                    self._flush(raw_batch, canonical_batch)
                    return

                if item is not None:
                    raw, canonical = item
                    raw_batch.append(raw)
                    if canonical is not None:
                        canonical_batch.append(canonical)

                if len(raw_batch) >= self.batch_size or time.monotonic() >= deadline:
                    self._flush(raw_batch, canonical_batch)
                    raw_batch = []
                    canonical_batch = []
                    deadline = time.monotonic() + self.flush_interval_seconds
        except BaseException as exc:  # preserve writer failures for the owning process
            self._failure = exc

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
            self._write_partitioned("raw_market_event", raw_rows)
        if canonical_rows:
            self._write_partitioned("canonical_market_event", canonical_rows)

    def _write_partitioned(self, table: str, rows: list[dict]) -> None:
        grouped: dict[str, list[dict]] = defaultdict(list)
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
            pl.DataFrame(date_rows).write_parquet(path, compression="zstd", statistics=True)
