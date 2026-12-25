from __future__ import annotations

import logging
import signal
import threading
import time
import uuid
from collections.abc import Callable
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from datetime import time as wall_time
from typing import Any
from zoneinfo import ZoneInfo

from closing_alpha.config import AppConfig
from closing_alpha.domain import SessionState
from closing_alpha.ibkr_adapter import ConnectionSettings, IBKRMarketDataClient
from closing_alpha.reference import ReferenceStore
from closing_alpha.storage import ParquetEventStore, SessionManifest

LOGGER = logging.getLogger(__name__)
RECONNECT_INTERVAL_SECONDS = 30.0


def _parse_wall_time(value: str) -> wall_time:
    return wall_time.fromisoformat(value)


def _today_at(config: AppConfig, value: str) -> datetime:
    return datetime.combine(
        datetime.now(config.recorder.timezone).date(),
        _parse_wall_time(value),
        tzinfo=config.recorder.timezone,
    )


def _format_exception_chain(exc: BaseException) -> str:
    parts: list[str] = []
    current: BaseException | None = exc
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        message = str(current)
        parts.append(f"{type(current).__name__}: {message}" if message else type(current).__name__)
        if current.__cause__ is not None:
            current = current.__cause__
        elif not current.__suppress_context__:
            current = current.__context__
        else:
            break
    return " <- ".join(parts)


def _close_store(store: Any, state: SessionState) -> None:
    try:
        store.close()
    except BaseException as exc:
        previous_error = state.last_error
        state.status = "FAILED"
        detail = _format_exception_chain(exc)
        stats = store.stats() if hasattr(store, "stats") else None
        data_status = ""
        if stats is not None:
            state.metadata["persistence"] = stats
            raw_files = stats.get("raw_files_written", 0)
            can_files = stats.get("canonical_files_written", 0)
            raw_ev = stats.get("raw_events_written", 0)
            can_ev = stats.get("canonical_events_written", 0)
            if raw_files > 0 or can_files > 0 or raw_ev > 0 or can_ev > 0:
                data_status = (
                    f" (data successfully persisted: raw_files={raw_files}, "
                    f"canonical_files={can_files}, raw_events={raw_ev}, "
                    f"canonical_events={can_ev})"
                )
            else:
                data_status = " (no data successfully persisted)"

        message = f"persistence shutdown failed{data_status}: {detail}"
        if stats is not None and "raw_files=" not in message:
            message = (
                f"{message} ["
                f"raw_files={stats['raw_files_written']}, "
                f"canonical_files={stats['canonical_files_written']}, "
                f"raw_events={stats['raw_events_written']}, "
                f"canonical_events={stats['canonical_events_written']}]"
            )
        if previous_error:
            message = f"{message}; previous_error={previous_error}"
        state.last_error = message
        LOGGER.exception(
            "persistence shutdown failed for session %s: %s",
            state.session_id,
            message,
        )
    else:
        if hasattr(store, "stats"):
            state.metadata["persistence"] = store.stats()


def _record_connection_event(state: SessionState, event: str) -> None:
    timestamp = datetime.now(UTC).isoformat()
    events = state.metadata.setdefault("connection_events", [])
    events.append({"event": event, "at": timestamp})
    if event == "disconnect":
        state.metadata["last_disconnect_at"] = timestamp
    elif event == "reconnect":
        state.metadata["last_reconnect_at"] = timestamp


def _stop_client_safely(client: IBKRMarketDataClient) -> None:
    try:
        client.stop()
    except Exception as exc:
        LOGGER.warning("error while stopping disconnected IBKR client: %s", exc)


def _wait_before_retry(
    interval_seconds: float,
    end: datetime,
    timezone: ZoneInfo,
    stop_requested: threading.Event,
) -> None:
    deadline = time.monotonic() + interval_seconds
    while not stop_requested.is_set() and datetime.now(timezone) < end:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return
        time.sleep(min(0.25, remaining))


def _reconnect_until_window_end(
    *,
    old_client: IBKRMarketDataClient,
    session_id: str,
    store: ParquetEventStore,
    connection_settings: ConnectionSettings,
    market_data_type: int,
    end: datetime,
    config: AppConfig,
    state: SessionState,
    manifest: SessionManifest,
    stop_requested: threading.Event,
) -> IBKRMarketDataClient | None:
    state.disconnect_count += 1
    _record_connection_event(state, "disconnect")
    state.status = "RECONNECTING"
    manifest.write()
    LOGGER.warning(
        "IBKR connection lost before recording started (disconnect_count=%d); "
        "closing stale client and retrying every %.0fs until %s",
        state.disconnect_count,
        RECONNECT_INTERVAL_SECONDS,
        end.isoformat(),
    )
    _stop_client_safely(old_client)

    attempt = 0
    while not stop_requested.is_set() and datetime.now(config.recorder.timezone) < end:
        attempt += 1
        LOGGER.info(
            "IBKR reconnect attempt %d for session %s (%s:%d client_id=%d)",
            attempt,
            session_id,
            connection_settings.host,
            connection_settings.port,
            connection_settings.client_id,
        )
        candidate = IBKRMarketDataClient(session_id=session_id, store=store)
        try:
            candidate.connect_and_start(connection_settings)
            candidate.reqMarketDataType(market_data_type)
        except Exception as exc:
            LOGGER.warning("IBKR reconnect attempt %d failed: %s", attempt, exc)
            _stop_client_safely(candidate)
            _wait_before_retry(
                RECONNECT_INTERVAL_SECONDS,
                end,
                config.recorder.timezone,
                stop_requested,
            )
            continue

        if datetime.now(config.recorder.timezone) >= end:
            LOGGER.warning(
                "IBKR reconnect attempt %d succeeded after window end %s; aborting",
                attempt,
                end.isoformat(),
            )
            _stop_client_safely(candidate)
            return None

        _record_connection_event(state, "reconnect")
        state.status = "CONNECTED"
        manifest.write()
        LOGGER.info("IBKR reconnect attempt %d succeeded for session %s", attempt, session_id)
        return candidate

    return None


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

    connection_settings = ConnectionSettings(
        host=config.ibkr.host,
        port=config.ibkr.port,
        client_id=config.ibkr.client_id,
    )

    try:
        client.connect_and_start(connection_settings)
        client.reqMarketDataType(config.ibkr.market_data_type)
        state.status = "CONNECTED"
        manifest.write()

        while not stop_requested.is_set():
            if client.connection_lost.is_set():
                recovered_client = _reconnect_until_window_end(
                    old_client=client,
                    session_id=session_id,
                    store=store,
                    connection_settings=connection_settings,
                    market_data_type=config.ibkr.market_data_type,
                    end=end,
                    config=config,
                    state=state,
                    manifest=manifest,
                    stop_requested=stop_requested,
                )
                if recovered_client is not None:
                    client = recovered_client
                if stop_requested.is_set():
                    state.status = "STOPPED"
                    return
                if recovered_client is None:
                    state.status = "FAILED"
                    state.last_error = (
                        "IBKR connection lost before recording started and failed to reconnect "
                        f"before window end at {end.isoformat()} "
                        "(TWS may be logged out or unreachable)"
                    )
                    manifest.write()
                    return
                continue

            if datetime.now(config.recorder.timezone) >= start:
                break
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

        stale_check_until = end - timedelta(seconds=config.health.stale_grace_before_end_seconds)
        stale_grace_logged = False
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
                if datetime.now(config.recorder.timezone) < stale_check_until:
                    state.status = "DEGRADED"
                    state.last_error = (
                        f"no IBKR market-data callback for {seconds_since_event:.1f}s"
                    )
                    manifest.write()
                    break
                if not stale_grace_logged:
                    LOGGER.info(
                        "no IBKR market-data callback for %.1fs during post-close grace "
                        "window (after %s, waiting until %s)",
                        seconds_since_event,
                        stale_check_until.isoformat(),
                        end.isoformat(),
                    )
                    stale_grace_logged = True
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
        _close_store(store, state)
        state.ended_at = datetime.now(UTC)
        if state.status not in {"DEGRADED", "FAILED", "STOPPED"}:
            state.status = "COMPLETE" if not stop_requested.is_set() else "STOPPED"
        manifest.write()
