from __future__ import annotations

import threading
import time
from datetime import date
from zoneinfo import ZoneInfo

from closing_alpha.config import AppConfig, HealthConfig, IBKRConfig, RecorderConfig
from closing_alpha.domain import Instrument, UniverseMembership
from closing_alpha.recorder import record_close_window
from closing_alpha.reference import ReferenceStore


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
