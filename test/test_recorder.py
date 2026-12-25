from __future__ import annotations

import json
import logging
import sys
import threading
import time
import types
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo


def _stub_ibapi() -> None:
    """Minimal ibapi stub so the recorder is testable without the official TWS API installed."""
    if "ibapi" in sys.modules:
        return
    ibapi = types.ModuleType("ibapi")
    client_mod = types.ModuleType("ibapi.client")
    contract_mod = types.ModuleType("ibapi.contract")
    wrapper_mod = types.ModuleType("ibapi.wrapper")

    class EClient:
        def __init__(self, wrapper=None):
            self._wrapper = wrapper

    class EWrapper:
        pass

    class Contract:
        def __init__(self):
            self.conId = 0
            self.symbol = ""
            self.secType = ""
            self.exchange = ""
            self.currency = ""

    class ContractDetails:
        def __init__(self):
            self.contract = Contract()
            self.longName = ""

    client_mod.EClient = EClient
    contract_mod.Contract = Contract
    contract_mod.ContractDetails = ContractDetails
    wrapper_mod.EWrapper = EWrapper
    ibapi.client = client_mod
    ibapi.contract = contract_mod
    ibapi.wrapper = wrapper_mod
    sys.modules["ibapi"] = ibapi
    sys.modules["ibapi.client"] = client_mod
    sys.modules["ibapi.contract"] = contract_mod
    sys.modules["ibapi.wrapper"] = wrapper_mod


_stub_ibapi()

from closing_alpha import recorder  # noqa: E402
from closing_alpha.config import AppConfig, HealthConfig, IBKRConfig, RecorderConfig  # noqa: E402
from closing_alpha.domain import Instrument, UniverseMembership  # noqa: E402
from closing_alpha.ibkr_adapter import ConnectionSettings  # noqa: E402
from closing_alpha.recorder import record_close_window  # noqa: E402
from closing_alpha.reference import ReferenceStore  # noqa: E402

JST = ZoneInfo("Asia/Tokyo")


class _FakeClock:
    def __init__(self, start: datetime) -> None:
        self.current = start
        self.monotonic_value = 0.0
        self.sleep_calls: list[float] = []

    def now(self, tz=None):
        if tz is None:
            return self.current.replace(tzinfo=None)
        return self.current.astimezone(tz)

    def monotonic(self) -> float:
        return self.monotonic_value

    def sleep(self, seconds: float) -> None:
        self.sleep_calls.append(seconds)
        self.monotonic_value += seconds
        self.current += timedelta(seconds=seconds)


class _FakeDateTime:
    clock: _FakeClock

    @classmethod
    def now(cls, tz=None):
        return cls.clock.now(tz)

    @classmethod
    def combine(cls, d, t, tzinfo=None):
        return datetime.combine(d, t, tzinfo=tzinfo)


class _FakeReferenceStore:
    def __init__(self, _path: Path) -> None:
        pass

    def load_universe(self, _universe_id: str, _on_date: date) -> list[Instrument]:
        return [
            Instrument(
                instrument_id="TSEJ:7203",
                security_code="7203",
                exchange="TSEJ",
                currency="JPY",
                ibkr_conid=12345,
                name="Toyota",
                valid_from=date(2026, 1, 1),
            )
        ]


class _FakeEventStore:
    def __init__(self, **_kwargs) -> None:
        self.failure = None
        self.started = False
        self.closed = False

    def start(self) -> None:
        self.started = True

    def close(self) -> None:
        self.closed = True


class _FakeClient:
    def __init__(
        self,
        *,
        index: int,
        events: list[str],
        clock: _FakeClock,
        connect_times: list[datetime],
        connect_error: Exception | None = None,
        on_connect=None,
    ) -> None:
        self.index = index
        self.events = events
        self.clock = clock
        self.connect_times = connect_times
        self.connect_error = connect_error
        self.on_connect = on_connect
        self.connection_lost = threading.Event()
        self.market_data_refused = threading.Event()
        self.writer_overflow = threading.Event()
        self.connect_settings: list[ConnectionSettings] = []
        self.market_data_types: list[int] = []
        self.subscribed: list[tuple[str, str]] = []
        self.stopped_count = 0
        self.canceled = False

    def connect_and_start(self, settings: ConnectionSettings) -> None:
        self.connect_settings.append(settings)
        self.connect_times.append(self.clock.now(JST))
        self.events.append(f"connect:{self.index}")
        if self.connect_error is not None:
            raise self.connect_error
        if self.on_connect is not None:
            self.on_connect(self)

    def reqMarketDataType(self, market_data_type: int) -> None:  # noqa: N802
        self.market_data_types.append(market_data_type)
        self.events.append(f"market_data_type:{self.index}:{market_data_type}")

    def subscribe(self, instrument: Instrument, generic_ticks: str) -> None:
        self.subscribed.append((instrument.security_code, generic_ticks))
        self.events.append(f"subscribe:{self.index}:{instrument.security_code}")

    def seconds_since_last_event(self) -> float | None:
        return 0.0

    def subscription_coverage(self) -> dict[str, object]:
        return {
            "subscribed_count": len(self.subscribed),
            "seen_count": len(self.subscribed),
            "unseen_security_codes": [],
        }

    def cancel_all(self, _rate_per_second: float = 40.0) -> None:
        self.canceled = True

    def stop(self) -> None:
        self.stopped_count += 1
        self.events.append(f"stop:{self.index}")


def _make_config(
    tmp_path: Path,
    window_start: str,
    window_end: str,
    *,
    stale_after_seconds: float = 15.0,
    stale_grace_before_end_seconds: float = 60.0,
) -> AppConfig:
    return AppConfig(
        ibkr=IBKRConfig(
            host="127.0.0.1",
            port=4001,
            client_id=7,
            exchange="TSEJ",
            currency="JPY",
            market_data_type=1,
            generic_ticks="225,233",
            subscription_rate_per_second=100.0,
        ),
        recorder=RecorderConfig(
            universe_id="TEST",
            data_dir=tmp_path,
            timezone=JST,
            window_start=window_start,
            window_end=window_end,
            batch_size=10,
            flush_interval_seconds=1.0,
            queue_capacity=100,
        ),
        health=HealthConfig(
            stale_after_seconds=stale_after_seconds,
            stale_grace_before_end_seconds=stale_grace_before_end_seconds,
        ),
    )


def _read_session_manifest(tmp_path: Path) -> dict:
    manifests = list((tmp_path / "sessions").glob("*/session.json"))
    assert len(manifests) == 1
    return json.loads(manifests[0].read_text(encoding="utf-8"))


def test_wait_phase_disconnect_reconnects_and_records(tmp_path: Path, monkeypatch) -> None:
    clock = _FakeClock(datetime(2026, 12, 23, 15, 13, 0, tzinfo=JST))
    _FakeDateTime.clock = clock
    events: list[str] = []
    connect_times: list[datetime] = []
    clients: list[_FakeClient] = []

    def make_client(**_kwargs) -> _FakeClient:
        idx = len(clients)
        if idx == 1:
            client = _FakeClient(
                index=idx,
                events=events,
                clock=clock,
                connect_times=connect_times,
                connect_error=TimeoutError("TWS not ready"),
            )
        else:
            client = _FakeClient(
                index=idx,
                events=events,
                clock=clock,
                connect_times=connect_times,
            )
        clients.append(client)
        return client

    original_sleep = clock.sleep

    def sleep_with_disconnect(seconds: float) -> None:
        original_sleep(seconds)
        # Trigger disconnect on initial client shortly after entering wait loop.
        if clients and len(clients) == 1 and not clients[0].connection_lost.is_set():
            clients[0].connection_lost.set()

    clock.sleep = sleep_with_disconnect

    monkeypatch.setattr(recorder, "datetime", _FakeDateTime)
    monkeypatch.setattr(recorder.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(recorder.time, "sleep", clock.sleep)
    monkeypatch.setattr(recorder, "ReferenceStore", _FakeReferenceStore)
    monkeypatch.setattr(recorder, "ParquetEventStore", _FakeEventStore)
    monkeypatch.setattr(recorder, "IBKRMarketDataClient", make_client)
    monkeypatch.setattr(recorder.signal, "signal", lambda *_args: None)

    config = _make_config(tmp_path, window_start="15:15:00", window_end="15:16:00")
    recorder.record_close_window(config)

    assert len(clients) == 3
    expected_settings = ConnectionSettings(host="127.0.0.1", port=4001, client_id=7)
    for client in clients:
        assert client.connect_settings == [expected_settings]

    # Old client is stopped before the first reconnect attempt.
    assert events.index("stop:0") < events.index("connect:1")
    # Failed attempt is stopped before retrying after the 30s interval.
    assert events.index("stop:1") < events.index("connect:2")
    assert connect_times[2] - connect_times[1] == timedelta(seconds=30)
    # Market data type is reapplied after reconnect, and subscription uses the new client.
    assert clients[2].market_data_types == [1]
    assert events.index("market_data_type:2:1") < events.index("subscribe:2:7203")
    assert clients[0].subscribed == []
    assert clients[2].subscribed == [("7203", "225,233")]

    manifest = _read_session_manifest(tmp_path)
    assert manifest["status"] == "COMPLETE"
    assert manifest["disconnect_count"] == 1
    assert manifest["last_error"] is None
    assert "last_disconnect_at" in manifest["metadata"]
    assert "last_reconnect_at" in manifest["metadata"]
    conn_events = manifest["metadata"]["connection_events"]
    assert [entry["event"] for entry in conn_events] == ["disconnect", "reconnect"]
    assert datetime.fromisoformat(conn_events[0]["at"]).tzinfo == UTC
    assert datetime.fromisoformat(conn_events[1]["at"]).tzinfo == UTC


def test_wait_phase_disconnect_unrecovered_fails_at_window_end(tmp_path: Path, monkeypatch) -> None:
    clock = _FakeClock(datetime(2026, 12, 23, 15, 14, 0, tzinfo=JST))
    _FakeDateTime.clock = clock
    events: list[str] = []
    connect_times: list[datetime] = []
    clients: list[_FakeClient] = []

    def make_client(**_kwargs) -> _FakeClient:
        idx = len(clients)
        if idx == 0:
            client = _FakeClient(
                index=idx,
                events=events,
                clock=clock,
                connect_times=connect_times,
            )
        else:
            client = _FakeClient(
                index=idx,
                events=events,
                clock=clock,
                connect_times=connect_times,
                connect_error=TimeoutError("connection refused"),
            )
        clients.append(client)
        return client

    original_sleep = clock.sleep

    def sleep_with_disconnect(seconds: float) -> None:
        original_sleep(seconds)
        if clients and len(clients) == 1 and not clients[0].connection_lost.is_set():
            clients[0].connection_lost.set()

    clock.sleep = sleep_with_disconnect

    monkeypatch.setattr(recorder, "datetime", _FakeDateTime)
    monkeypatch.setattr(recorder.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(recorder.time, "sleep", clock.sleep)
    monkeypatch.setattr(recorder, "ReferenceStore", _FakeReferenceStore)
    monkeypatch.setattr(recorder, "ParquetEventStore", _FakeEventStore)
    monkeypatch.setattr(recorder, "IBKRMarketDataClient", make_client)
    monkeypatch.setattr(recorder.signal, "signal", lambda *_args: None)

    config = _make_config(tmp_path, window_start="15:15:00", window_end="15:16:00")
    recorder.record_close_window(config)

    # Initial client + multiple retries at 30s intervals until 15:16:00.
    assert len(clients) >= 3
    assert connect_times[2] - connect_times[1] == timedelta(seconds=30)
    assert clients[0].stopped_count >= 1
    assert all(client.subscribed == [] for client in clients)
    assert all(client.stopped_count >= 1 for client in clients[1:])

    manifest = _read_session_manifest(tmp_path)
    assert manifest["status"] == "FAILED"
    assert manifest["disconnect_count"] == 1
    assert manifest["last_error"] is not None
    assert "reconnect" in manifest["last_error"].lower()
    assert "logged out" in manifest["last_error"].lower()
    assert "last_disconnect_at" in manifest["metadata"]
    assert "last_reconnect_at" not in manifest["metadata"]
    conn_events = manifest["metadata"]["connection_events"]
    assert [entry["event"] for entry in conn_events] == ["disconnect"]


def test_window_start_disconnected_reconnects_mid_window_and_records(
    tmp_path: Path, monkeypatch
) -> None:
    clock = _FakeClock(datetime(2026, 12, 23, 15, 14, 59, 750000, tzinfo=JST))
    _FakeDateTime.clock = clock
    events: list[str] = []
    connect_times: list[datetime] = []
    clients: list[_FakeClient] = []

    def make_client(**_kwargs) -> _FakeClient:
        idx = len(clients)
        if idx == 1:
            client = _FakeClient(
                index=idx,
                events=events,
                clock=clock,
                connect_times=connect_times,
                connect_error=TimeoutError("still restarting"),
            )
        else:
            client = _FakeClient(
                index=idx,
                events=events,
                clock=clock,
                connect_times=connect_times,
            )
        clients.append(client)
        return client

    original_sleep = clock.sleep

    def sleep_with_disconnect_at_start(seconds: float) -> None:
        original_sleep(seconds)
        if (
            clients
            and len(clients) == 1
            and clock.now(JST) >= datetime(2026, 12, 23, 15, 15, 0, tzinfo=JST)
        ):
            clients[0].connection_lost.set()

    clock.sleep = sleep_with_disconnect_at_start

    monkeypatch.setattr(recorder, "datetime", _FakeDateTime)
    monkeypatch.setattr(recorder.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(recorder.time, "sleep", clock.sleep)
    monkeypatch.setattr(recorder, "ReferenceStore", _FakeReferenceStore)
    monkeypatch.setattr(recorder, "ParquetEventStore", _FakeEventStore)
    monkeypatch.setattr(recorder, "IBKRMarketDataClient", make_client)
    monkeypatch.setattr(recorder.signal, "signal", lambda *_args: None)

    config = _make_config(tmp_path, window_start="15:15:00", window_end="15:16:00")
    recorder.record_close_window(config)

    assert len(clients) == 3
    assert connect_times[2] - connect_times[1] == timedelta(seconds=30)
    assert clients[2].market_data_types == [1]
    assert clients[2].subscribed == [("7203", "225,233")]

    manifest = _read_session_manifest(tmp_path)
    assert manifest["status"] == "COMPLETE"
    assert manifest["disconnect_count"] == 1
    assert [e["event"] for e in manifest["metadata"]["connection_events"]] == [
        "disconnect",
        "reconnect",
    ]
    assert datetime.fromisoformat(manifest["metadata"]["last_reconnect_at"]) > datetime(
        2026, 12, 23, 15, 15, 0, tzinfo=JST
    )

class StubClient:
    def __init__(
        self,
        session_id: str,
        store,
        fail_reconnect: bool = False,
        disconnect_once: bool = True,
    ) -> None:
        self.session_id = session_id
        self.store = store
        self.connection_lost = threading.Event()
        self.market_data_refused = threading.Event()
        self.writer_overflow = threading.Event()
        self.subscribed: list[Instrument] = []
        self.fail_reconnect = fail_reconnect
        self.disconnect_once = disconnect_once
        self._disconnected = False
        self._is_connected = True

    def connect_and_start(self, settings) -> None:
        if self.fail_reconnect:
            raise RuntimeError("Reconnect failed")
        self._is_connected = True

    def reqMarketDataType(self, t: int) -> None:
        pass

    def subscribe(self, instrument: Instrument, generic_ticks: str) -> int:
        self.subscribed.append(instrument)
        return 1001

    def cancel_all(self, rate_per_second: float = 40.0) -> None:
        pass

    def stop(self) -> None:
        self._is_connected = False

    def seconds_since_last_event(self) -> float | None:
        if self.disconnect_once and not self._disconnected:
            self._disconnected = True
            self.connection_lost.set()
        return 0.1

    def subscription_coverage(self) -> dict:
        return {
            "subscribed_count": len(self.subscribed),
            "seen_count": len(self.subscribed),
            "unseen_security_codes": [],
        }


def test_recorder_reconnect_success(tmp_path) -> None:
    ref_store = ReferenceStore(tmp_path / "reference")
    inst = Instrument(
        instrument_id=ReferenceStore.instrument_id("TSEJ", "9434"),
        security_code="9434",
        exchange="TSEJ",
        currency="JPY",
        ibkr_conid=9434,
        name="SoftBank",
        valid_from=date.today(),
    )
    ref_store.upsert_instruments([inst])
    ref_store.upsert_memberships(
        [
            UniverseMembership(
                universe_id="TOPIX100",
                instrument_id=inst.instrument_id,
                announcement_date=None,
                effective_from=date.today(),
            )
        ]
    )

    config = AppConfig(
        ibkr=IBKRConfig(
            host="127.0.0.1",
            port=4001,
            client_id=1,
            exchange="TSEJ",
            currency="JPY",
            market_data_type=1,
            generic_ticks="225,233",
            subscription_rate_per_second=100.0,
        ),
        recorder=RecorderConfig(
            universe_id="TOPIX100",
            data_dir=tmp_path,
            timezone=ZoneInfo("Asia/Tokyo"),
            window_start="00:00:00",
            window_end="23:59:59",
            batch_size=100,
            flush_interval_seconds=0.1,
            queue_capacity=1000,
        ),
        health=HealthConfig(stale_after_seconds=15.0),
    )

    created_clients: list[StubClient] = []

    def client_factory(session_id, store):
        fail = len(created_clients) > 0 and created_clients[-1].fail_reconnect
        client = StubClient(
            session_id,
            store,
            fail_reconnect=fail,
            disconnect_once=len(created_clients) == 0,
        )
        created_clients.append(client)
        return client

    import os
    import signal

    def stopper() -> None:
        time.sleep(0.4)
        os.kill(os.getpid(), signal.SIGINT)

    stop_thread = threading.Thread(target=stopper, daemon=True)
    stop_thread.start()

    record_close_window(
        config,
        client_factory=client_factory,
        reconnect_backoffs=[0.01, 0.02, 0.03],
    )

    import json

    session_dirs = list((tmp_path / "sessions").glob("*"))
    assert len(session_dirs) == 1
    manifest_path = session_dirs[0] / "session.json"
    manifest_data = json.loads(manifest_path.read_text(encoding="utf-8"))

    assert manifest_data["disconnect_count"] == 1
    assert manifest_data["reconnect_count"] == 1
    assert manifest_data["status"] in {"STOPPED", "COMPLETE"}


def test_recorder_reconnect_exhausted(tmp_path) -> None:
    ref_store = ReferenceStore(tmp_path / "reference")
    inst = Instrument(
        instrument_id=ReferenceStore.instrument_id("TSEJ", "9434"),
        security_code="9434",
        exchange="TSEJ",
        currency="JPY",
        ibkr_conid=9434,
        name="SoftBank",
        valid_from=date.today(),
    )
    ref_store.upsert_instruments([inst])
    ref_store.upsert_memberships(
        [
            UniverseMembership(
                universe_id="TOPIX100",
                instrument_id=inst.instrument_id,
                announcement_date=None,
                effective_from=date.today(),
            )
        ]
    )

    config = AppConfig(
        ibkr=IBKRConfig(
            host="127.0.0.1",
            port=4001,
            client_id=1,
            exchange="TSEJ",
            currency="JPY",
            market_data_type=1,
            generic_ticks="225,233",
            subscription_rate_per_second=100.0,
        ),
        recorder=RecorderConfig(
            universe_id="TOPIX100",
            data_dir=tmp_path,
            timezone=ZoneInfo("Asia/Tokyo"),
            window_start="00:00:00",
            window_end="23:59:59",
            batch_size=100,
            flush_interval_seconds=0.1,
            queue_capacity=1000,
        ),
        health=HealthConfig(stale_after_seconds=15.0),
    )

    created: list[StubClient] = []

    def client_factory(session_id, store):
        # First client connects fine and disconnects once; every reconnect
        # attempt client fails to connect, so all retries are exhausted.
        client = StubClient(
            session_id,
            store,
            fail_reconnect=len(created) > 0,
            disconnect_once=len(created) == 0,
        )
        created.append(client)
        return client

    record_close_window(
        config,
        client_factory=client_factory,
        reconnect_backoffs=[0.01, 0.01, 0.01],
    )

    import json

    session_dirs = list((tmp_path / "sessions").glob("*"))
    assert len(session_dirs) == 1
    manifest_path = session_dirs[0] / "session.json"
    manifest_data = json.loads(manifest_path.read_text(encoding="utf-8"))

    assert manifest_data["disconnect_count"] == 1
    assert manifest_data["reconnect_count"] == 0
    assert manifest_data["status"] == "DEGRADED"
    assert "max reconnect attempts exhausted" in manifest_data["last_error"]


class _SilenceClient(_FakeClient):
    def __init__(self, *, last_event_at: datetime, **kwargs) -> None:
        super().__init__(**kwargs)
        self._last_event_at = last_event_at

    def seconds_since_last_event(self) -> float | None:
        elapsed = (self.clock.now(JST) - self._last_event_at).total_seconds()
        return max(0.0, elapsed)


def test_stale_after_close_grace_window_completes(tmp_path: Path, monkeypatch, caplog) -> None:
    # Replay the 2026-12-25 timeline: callbacks stop at 15:30:04 (after TSE close),
    # hitting >15.0s silence around 15:30:19 with window_end at 15:31:00.
    clock = _FakeClock(datetime(2026, 12, 25, 15, 29, 50, tzinfo=JST))
    _FakeDateTime.clock = clock
    last_event_at = datetime(2026, 12, 25, 15, 30, 4, tzinfo=JST)

    def make_client(**_kwargs) -> _SilenceClient:
        return _SilenceClient(
            index=0,
            events=[],
            clock=clock,
            connect_times=[],
            last_event_at=last_event_at,
        )

    monkeypatch.setattr(recorder, "datetime", _FakeDateTime)
    monkeypatch.setattr(recorder.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(recorder.time, "sleep", clock.sleep)
    monkeypatch.setattr(recorder, "ReferenceStore", _FakeReferenceStore)
    monkeypatch.setattr(recorder, "ParquetEventStore", _FakeEventStore)
    monkeypatch.setattr(recorder, "IBKRMarketDataClient", make_client)
    monkeypatch.setattr(recorder.signal, "signal", lambda *_args: None)

    config = _make_config(
        tmp_path,
        window_start="15:15:00",
        window_end="15:31:00",
        stale_after_seconds=15.0,
        stale_grace_before_end_seconds=60.0,
    )
    with caplog.at_level(logging.INFO):
        recorder.record_close_window(config)

    assert clock.now(JST) >= datetime(2026, 12, 25, 15, 31, 0, tzinfo=JST)
    manifest = _read_session_manifest(tmp_path)
    assert manifest["status"] == "COMPLETE"
    assert manifest["last_error"] is None
    grace_logs = [
        rec.message for rec in caplog.records if "during post-close grace window" in rec.message
    ]
    assert len(grace_logs) == 1


def test_stale_before_grace_window_degrades(tmp_path: Path, monkeypatch) -> None:
    # A real callback stall during active trading (15:27:00) must still abort as DEGRADED.
    clock = _FakeClock(datetime(2026, 12, 25, 15, 27, 0, tzinfo=JST))
    _FakeDateTime.clock = clock
    last_event_at = datetime(2026, 12, 25, 15, 27, 0, tzinfo=JST)

    def make_client(**_kwargs) -> _SilenceClient:
        return _SilenceClient(
            index=0,
            events=[],
            clock=clock,
            connect_times=[],
            last_event_at=last_event_at,
        )

    monkeypatch.setattr(recorder, "datetime", _FakeDateTime)
    monkeypatch.setattr(recorder.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(recorder.time, "sleep", clock.sleep)
    monkeypatch.setattr(recorder, "ReferenceStore", _FakeReferenceStore)
    monkeypatch.setattr(recorder, "ParquetEventStore", _FakeEventStore)
    monkeypatch.setattr(recorder, "IBKRMarketDataClient", make_client)
    monkeypatch.setattr(recorder.signal, "signal", lambda *_args: None)

    config = _make_config(
        tmp_path,
        window_start="15:15:00",
        window_end="15:31:00",
        stale_after_seconds=15.0,
        stale_grace_before_end_seconds=60.0,
    )
    recorder.record_close_window(config)

    assert clock.now(JST) < datetime(2026, 12, 25, 15, 27, 20, tzinfo=JST)
    manifest = _read_session_manifest(tmp_path)
    assert manifest["status"] == "DEGRADED"
    assert manifest["last_error"] is not None
    assert manifest["last_error"].startswith("no IBKR market-data callback for ")


def test_stale_grace_zero_enforces_stale_until_window_end(tmp_path: Path, monkeypatch) -> None:
    # Setting stale_grace_before_end_seconds=0.0 restores strict stale cutoff until window_end.
    clock = _FakeClock(datetime(2026, 12, 25, 15, 29, 50, tzinfo=JST))
    _FakeDateTime.clock = clock
    last_event_at = datetime(2026, 12, 25, 15, 30, 4, tzinfo=JST)

    def make_client(**_kwargs) -> _SilenceClient:
        return _SilenceClient(
            index=0,
            events=[],
            clock=clock,
            connect_times=[],
            last_event_at=last_event_at,
        )

    monkeypatch.setattr(recorder, "datetime", _FakeDateTime)
    monkeypatch.setattr(recorder.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(recorder.time, "sleep", clock.sleep)
    monkeypatch.setattr(recorder, "ReferenceStore", _FakeReferenceStore)
    monkeypatch.setattr(recorder, "ParquetEventStore", _FakeEventStore)
    monkeypatch.setattr(recorder, "IBKRMarketDataClient", make_client)
    monkeypatch.setattr(recorder.signal, "signal", lambda *_args: None)

    config = _make_config(
        tmp_path,
        window_start="15:15:00",
        window_end="15:31:00",
        stale_after_seconds=15.0,
        stale_grace_before_end_seconds=0.0,
    )
    recorder.record_close_window(config)

    assert clock.now(JST) < datetime(2026, 12, 25, 15, 30, 25, tzinfo=JST)
    manifest = _read_session_manifest(tmp_path)
    assert manifest["status"] == "DEGRADED"
    assert manifest["last_error"] is not None
    assert manifest["last_error"].startswith("no IBKR market-data callback for ")
