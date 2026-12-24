from __future__ import annotations

import logging
import signal
import threading
import time
import uuid
from collections.abc import Callable
from contextlib import suppress
from datetime import UTC, datetime
from datetime import time as wall_time

from closing_alpha.config import AppConfig
from closing_alpha.domain import SessionState
from closing_alpha.ibkr_adapter import ConnectionSettings, IBKRMarketDataClient
from closing_alpha.reference import ReferenceStore
from closing_alpha.storage import ParquetEventStore, SessionManifest

LOGGER = logging.getLogger(__name__)


def _parse_wall_time(value: str) -> wall_time:
    return wall_time.fromisoformat(value)


def _today_at(config: AppConfig, value: str) -> datetime:
    return datetime.combine(
        datetime.now(config.recorder.timezone).date(),
        _parse_wall_time(value),
        tzinfo=config.recorder.timezone,
    )


def record_close_window(
    config: AppConfig,
    *,
    client_factory: Callable[[str, ParquetEventStore], IBKRMarketDataClient] | None = None,
    reconnect_backoffs: list[float] | None = None,
) -> None:
    now = datetime.now(config.recorder.timezone)
    start = _today_at(config, config.recorder.window_start)
    end = _today_at(config, config.recorder.window_end)
    if now >= end:
        raise RuntimeError(f"recording window already ended at {end.isoformat()}")

    reference_store = ReferenceStore(config.recorder.data_dir / "reference")
    instruments = reference_store.load_universe(config.recorder.universe_id, now.date())
    if not instruments:
        raise RuntimeError(f"universe {config.recorder.universe_id} is empty")

    session_id = f"{now.date().isoformat()}_IBKR_{uuid.uuid4().hex[:10]}"
    state = SessionState(
        session_id=session_id,
        provider="IBKR",
        started_at=datetime.now(UTC),
        metadata={
            "universe_id": config.recorder.universe_id,
            "instrument_count": len(instruments),
            "generic_ticks": config.ibkr.generic_ticks,
            "exchange": config.ibkr.exchange,
            "market_data_type": config.ibkr.market_data_type,
        },
    )
    session_dir = config.recorder.data_dir / "sessions" / session_id
    manifest = SessionManifest(session_dir / "session.json", state)
    store = ParquetEventStore(
        root=config.recorder.data_dir,
        session_id=session_id,
        timezone_name=config.recorder.timezone.key,
        batch_size=config.recorder.batch_size,
        flush_interval_seconds=config.recorder.flush_interval_seconds,
        queue_capacity=config.recorder.queue_capacity,
    )
    store.start()

    def _default_client(sid: str, st: ParquetEventStore) -> IBKRMarketDataClient:
        return IBKRMarketDataClient(session_id=sid, store=st)

    client_maker = client_factory or _default_client
    client = client_maker(session_id, store)
    backoffs = reconnect_backoffs if reconnect_backoffs is not None else [2.0, 5.0, 10.0]
    stop_requested = threading.Event()

    def request_stop(_signum: int, _frame: object) -> None:
        stop_requested.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    try:
        client.connect_and_start(
            ConnectionSettings(
                host=config.ibkr.host,
                port=config.ibkr.port,
                client_id=config.ibkr.client_id,
            )
        )
        client.reqMarketDataType(config.ibkr.market_data_type)
        state.status = "CONNECTED"
        manifest.write()

        while datetime.now(config.recorder.timezone) < start and not stop_requested.is_set():
            time.sleep(0.25)

        if stop_requested.is_set():
            state.status = "STOPPED"
            return

        LOGGER.info("subscribing %d instruments", len(instruments))
        subscription_interval = 1.0 / config.ibkr.subscription_rate_per_second
        for instrument in instruments:
            client.subscribe(instrument, config.ibkr.generic_ticks)
            time.sleep(subscription_interval)
        state.status = "RECORDING"
        manifest.write()

        last_health_log = time.monotonic()
        while datetime.now(config.recorder.timezone) < end and not stop_requested.is_set():
            if client.connection_lost.is_set():
                state.disconnect_count += 1
                state.status = "DEGRADED"
                state.last_error = "IBKR connection lost"
                manifest.write()

                reconnected = False
                for attempt_idx, backoff_delay in enumerate(backoffs, start=1):
                    LOGGER.warning(
                        "IBKR connection lost (disconnect #%d). Reconnect %d/%d after %.1fs",
                        state.disconnect_count,
                        attempt_idx,
                        len(backoffs),
                        backoff_delay,
                    )
                    slept = 0.0
                    sleep_step = 0.05 if backoff_delay < 0.2 else 0.25
                    while slept < backoff_delay and not stop_requested.is_set():
                        time.sleep(sleep_step)
                        slept += sleep_step

                    if stop_requested.is_set() or datetime.now(config.recorder.timezone) >= end:
                        break

                    try:
                        with suppress(Exception):
                            client.cancel_all(config.ibkr.subscription_rate_per_second)
                        with suppress(Exception):
                            client.stop()

                        client = client_maker(session_id, store)
                        client.connect_and_start(
                            ConnectionSettings(
                                host=config.ibkr.host,
                                port=config.ibkr.port,
                                client_id=config.ibkr.client_id,
                            )
                        )
                        client.reqMarketDataType(config.ibkr.market_data_type)

                        for instrument in instruments:
                            if stop_requested.is_set():
                                break
                            if datetime.now(config.recorder.timezone) >= end:
                                break
                            client.subscribe(instrument, config.ibkr.generic_ticks)
                            time.sleep(subscription_interval)

                        if client.connection_lost.is_set():
                            raise RuntimeError("connection lost immediately after reconnect")

                        state.reconnect_count += 1
                        state.status = "RECORDING"
                        state.last_error = None
                        manifest.write()
                        LOGGER.info("IBKR reconnected (reconnect #%d)", state.reconnect_count)
                        reconnected = True
                        break
                    except BaseException as reconnect_exc:
                        state.last_error = (
                            f"reconnect attempt {attempt_idx} failed: "
                            f"{type(reconnect_exc).__name__}: {reconnect_exc}"
                        )
                        manifest.write()
                        LOGGER.warning(
                            "IBKR reconnect attempt %d failed: %s",
                            attempt_idx,
                            reconnect_exc,
                        )

                if not reconnected:
                    if stop_requested.is_set():
                        state.status = "STOPPED"
                        state.last_error = None
                    else:
                        state.status = "DEGRADED"
                        state.last_error = (
                            "IBKR connection lost and max reconnect attempts exhausted"
                        )
                    manifest.write()
                    break
                last_health_log = time.monotonic()
                continue

            if client.market_data_refused.is_set():
                state.status = "FAILED"
                state.last_error = (
                    "IBKR error 354: market data refused (no TSE real-time "
                    "subscription). Subscribe to TSE real-time market data, or set "
                    "market_data_type=3 explicitly for plumbing verification only. "
                    "No automatic fallback to delayed data."
                )
                manifest.write()
                break
            if client.writer_overflow.is_set() or store.failure is not None:
                state.status = "FAILED"
                state.last_error = "market-data persistence failed or queue overflowed"
                manifest.write()
                break
            seconds_since_event = client.seconds_since_last_event()
            if (
                seconds_since_event is not None
                and seconds_since_event > config.health.stale_after_seconds
            ):
                state.status = "DEGRADED"
                state.last_error = f"no IBKR market-data callback for {seconds_since_event:.1f}s"
                manifest.write()
                break
            if time.monotonic() - last_health_log >= 30:
                LOGGER.info("recording session %s is healthy", session_id)
                last_health_log = time.monotonic()
            time.sleep(0.25)
    except BaseException as exc:
        state.status = "FAILED"
        state.last_error = f"{type(exc).__name__}: {exc}"
        manifest.write()
        raise
    finally:
        state.metadata["subscription_coverage"] = client.subscription_coverage()
        try:
            client.cancel_all(config.ibkr.subscription_rate_per_second)
        finally:
            client.stop()
        try:
            store.close()
        except BaseException as exc:
            state.status = "FAILED"
            state.last_error = f"persistence shutdown failed: {type(exc).__name__}: {exc}"
        state.ended_at = datetime.now(UTC)
        if state.status not in {"DEGRADED", "FAILED", "STOPPED"}:
            state.status = "COMPLETE" if not stop_requested.is_set() else "STOPPED"
        manifest.write()
