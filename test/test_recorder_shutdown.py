from __future__ import annotations

import logging
from datetime import UTC, datetime

from closing_alpha.domain import SessionState
from closing_alpha.recorder import _close_store


class _HealthyFakeStore:
    def __init__(self, stats: dict[str, object]) -> None:
        self._stats = stats
        self.closed = False

    def close(self) -> None:
        self.closed = True

    def stats(self) -> dict[str, object]:
        return dict(self._stats)


class _FailingFakeStore:
    def __init__(
        self,
        exc: BaseException,
        stats: dict[str, object] | None = None,
    ) -> None:
        self._exc = exc
        self._stats = stats

    def close(self) -> None:
        raise self._exc

    def stats(self) -> dict[str, object]:
        if self._stats is None:
            raise AssertionError("stats should not be called")
        return dict(self._stats)


class _MinimalFailingFakeStore:
    def __init__(self, exc: BaseException) -> None:
        self._exc = exc

    def close(self) -> None:
        raise self._exc


def _make_state(last_error: str | None = None, status: str = "RECORDING") -> SessionState:
    return SessionState(
        session_id="2026-12-24_IBKR_test",
        provider="IBKR",
        started_at=datetime(2026, 12, 24, 6, 15, tzinfo=UTC),
        status=status,
        last_error=last_error,
    )


def test_close_store_records_persistence_stats_on_success() -> None:
    stats = {
        "raw_files_written": 448,
        "canonical_files_written": 448,
        "raw_events_written": 12000,
        "canonical_events_written": 9500,
        "unflushed_raw_events": 0,
        "unflushed_canonical_events": 0,
        "queued_events": 0,
        "failure_phase": None,
    }
    store = _HealthyFakeStore(stats)
    state = _make_state()

    _close_store(store, state)

    assert store.closed
    assert state.status == "RECORDING"
    assert state.last_error is None
    assert state.metadata["persistence"] == stats


def test_close_store_preserves_cause_chain_stats_and_previous_error(caplog) -> None:
    root = OSError("disk full")
    wrapper = RuntimeError("event writer failed")
    wrapper.__cause__ = root
    stats = {
        "raw_files_written": 448,
        "canonical_files_written": 448,
        "raw_events_written": 12000,
        "canonical_events_written": 9500,
        "unflushed_raw_events": 12,
        "unflushed_canonical_events": 10,
        "queued_events": 0,
        "failure_phase": "shutdown_flush",
    }
    store = _FailingFakeStore(wrapper, stats=stats)
    state = _make_state(last_error="market-data persistence failed or queue overflowed")

    with caplog.at_level(logging.ERROR):
        _close_store(store, state)

    assert state.status == "FAILED"
    assert state.last_error is not None
    assert "persistence shutdown failed" in state.last_error
    assert "RuntimeError: event writer failed" in state.last_error
    assert "OSError: disk full" in state.last_error
    assert "raw_files=448" in state.last_error
    assert "canonical_files=448" in state.last_error
    assert "raw_events=12000" in state.last_error
    assert "canonical_events=9500" in state.last_error
    assert "previous_error=market-data persistence failed or queue overflowed" in state.last_error
    assert state.metadata["persistence"] == stats
    assert "persistence shutdown failed for session 2026-12-24_IBKR_test" in caplog.text


def test_close_store_works_with_minimal_fake_store_without_stats() -> None:
    root = ValueError("bad batch schema")
    wrapper = RuntimeError("event writer failed")
    wrapper.__cause__ = root
    state = _make_state()

    _close_store(_MinimalFailingFakeStore(wrapper), state)

    assert state.status == "FAILED"
    assert "persistence shutdown failed:" in state.last_error
    assert "RuntimeError: event writer failed" in state.last_error
    assert "ValueError: bad batch schema" in state.last_error
    assert "persistence" not in state.metadata


def test_close_store_indicates_successful_persistence_on_shutdown_failure(caplog) -> None:
    root = OSError("disk full")
    wrapper = RuntimeError("event writer failed: OSError: disk full")
    wrapper.__cause__ = root
    stats = {
        "raw_files_written": 448,
        "canonical_files_written": 448,
        "raw_events_written": 12000,
        "canonical_events_written": 9500,
        "unflushed_raw_events": 0,
        "unflushed_canonical_events": 0,
        "queued_events": 0,
        "failure_phase": "shutdown_flush",
    }
    store = _FailingFakeStore(wrapper, stats=stats)
    state = _make_state()

    with caplog.at_level(logging.ERROR):
        _close_store(store, state)

    assert state.status == "FAILED"
    expected = (
        "data successfully persisted: raw_files=448, canonical_files=448, "
        "raw_events=12000, canonical_events=9500"
    )
    assert expected in state.last_error


def test_close_store_indicates_no_persistence_when_no_files_written(caplog) -> None:
    root = RuntimeError("queue full")
    wrapper = RuntimeError("event writer failed")
    wrapper.__cause__ = root
    stats = {
        "raw_files_written": 0,
        "canonical_files_written": 0,
        "raw_events_written": 0,
        "canonical_events_written": 0,
        "unflushed_raw_events": 0,
        "unflushed_canonical_events": 0,
        "queued_events": 0,
        "failure_phase": "loop",
    }
    store = _FailingFakeStore(wrapper, stats=stats)
    state = _make_state()

    with caplog.at_level(logging.ERROR):
        _close_store(store, state)

    assert state.status == "FAILED"
    assert "no data successfully persisted" in state.last_error
