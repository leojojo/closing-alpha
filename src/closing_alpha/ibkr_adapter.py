from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass
from datetime import date
from typing import Any

try:
    from ibapi.client import EClient
    from ibapi.contract import Contract, ContractDetails
    from ibapi.wrapper import EWrapper
except ImportError as exc:  # official IBKR API is installed separately from the project
    raise RuntimeError(
        "The official IBKR TWS Python API is not installed. Install it from the TWS API ZIP "
        "published by Interactive Brokers before using the IBKR adapter."
    ) from exc

from closing_alpha.domain import Instrument, RawMarketEvent
from closing_alpha.normalization import (
    RT_VOLUME,
    canonical_from_rt_volume,
    canonical_from_tick_price,
    canonical_from_tick_size,
    serialize_payload,
)
from closing_alpha.reference import ReferenceStore
from closing_alpha.storage import ParquetEventStore

LOGGER = logging.getLogger(__name__)

IBKR_INFORMATIONAL_CODES = {2104, 2106, 2107, 2108, 2158}
IBKR_CONNECTIVITY_LOSS_CODES = {1100, 1300, 502, 504}
IBKR_CONNECTIVITY_RESTORED_CODES = {1101, 1102}
# 354: market data not subscribed / not allowed for this account.
IBKR_MARKET_DATA_REFUSED_CODE = 354


@dataclass(frozen=True, slots=True)
class ConnectionSettings:
    host: str
    port: int
    client_id: int


class IBKRBase(EWrapper, EClient):
    def __init__(self) -> None:
        EWrapper.__init__(self)
        EClient.__init__(self, self)
        self.ready = threading.Event()
        self.connection_lost = threading.Event()
        self.market_data_refused = threading.Event()
        self._network_thread: threading.Thread | None = None

    def nextValidId(self, orderId: int) -> None:  # noqa: N802 - IBKR callback name
        super().nextValidId(orderId)
        self.ready.set()

    def connectionClosed(self) -> None:  # noqa: N802 - IBKR callback name
        super().connectionClosed()
        self.connection_lost.set()

    def error(
        self,
        reqId: int,
        errorTime: int,
        errorCode: int,
        errorString: str,
        advancedOrderRejectJson: str = "",
    ) -> None:
        if errorCode in IBKR_INFORMATIONAL_CODES:
            LOGGER.info("IBKR %s at %s: %s", errorCode, errorTime, errorString)
            return

        if errorCode in IBKR_CONNECTIVITY_RESTORED_CODES:
            LOGGER.info("IBKR %s at %s: %s", errorCode, errorTime, errorString)
            self.connection_lost.clear()
            return

        LOGGER.warning(
            "IBKR error req=%s time=%s code=%s: %s",
            reqId,
            errorTime,
            errorCode,
            errorString,
        )
        if errorCode in IBKR_CONNECTIVITY_LOSS_CODES:
            self.connection_lost.set()
        if errorCode == IBKR_MARKET_DATA_REFUSED_CODE:
            self.market_data_refused.set()
            LOGGER.error(
                "IBKR refused market data (error 354): no TSE real-time subscription "
                "for this account. Subscribe to TSE real-time market data, or set "
                "market_data_type=3 explicitly for plumbing verification only "
                "(delayed values are stale and must never be used as live data). "
                "There is no automatic fallback to delayed data."
            )

    def connect_and_start(self, settings: ConnectionSettings, timeout: float = 15.0) -> None:
        self.connect(settings.host, settings.port, settings.client_id)
        self._network_thread = threading.Thread(target=self.run, name="ibkr-network", daemon=True)
        self._network_thread.start()
        if not self.ready.wait(timeout=timeout):
            self.disconnect()
            raise TimeoutError("IBKR connection did not become ready within timeout")

    def stop(self) -> None:
        if self.isConnected():
            self.disconnect()
        if self._network_thread and self._network_thread.is_alive():
            self._network_thread.join(timeout=5.0)


class IBKRMarketDataClient(IBKRBase):
    def __init__(self, session_id: str, store: ParquetEventStore) -> None:
        super().__init__()
        self.session_id = session_id
        self.store = store
        self._instrument_by_request: dict[int, Instrument] = {}
        self._next_request_id = 10_000
        self.writer_overflow = threading.Event()
        self.last_event_monotonic_ns: int | None = None
        self.subscription_started_monotonic_ns: int | None = None
        self.last_event_by_request_ns: dict[int, int] = {}

    def subscribe(self, instrument: Instrument, generic_ticks: str) -> int:
        request_id = self._next_request_id
        self._next_request_id += 1
        self._instrument_by_request[request_id] = instrument
        if self.subscription_started_monotonic_ns is None:
            self.subscription_started_monotonic_ns = time.monotonic_ns()

        contract = Contract()
        contract.conId = int(instrument.ibkr_conid)
        contract.symbol = instrument.security_code
        contract.secType = "STK"
        contract.exchange = instrument.exchange
        contract.currency = instrument.currency

        self.reqMktData(request_id, contract, generic_ticks, False, False, [])
        return request_id

    def cancel_all(self, rate_per_second: float = 40.0) -> None:
        interval = 1.0 / rate_per_second if rate_per_second > 0 else 0.0
        for request_id in tuple(self._instrument_by_request):
            self.cancelMktData(request_id)
            if interval:
                time.sleep(interval)

    def _make_raw_event(
        self,
        req_id: int | None,
        callback_name: str,
        event_type: str,
        payload: dict[str, Any],
        source_timestamp_ns: int | None = None,
    ) -> RawMarketEvent:
        receive_ns = time.time_ns()
        monotonic_ns = time.monotonic_ns()
        self.last_event_monotonic_ns = monotonic_ns
        if req_id is not None:
            self.last_event_by_request_ns[req_id] = monotonic_ns
        instrument = self._instrument_by_request.get(req_id) if req_id is not None else None
        return RawMarketEvent(
            session_id=self.session_id,
            provider="IBKR",
            instrument_id=instrument.instrument_id if instrument else None,
            request_id=req_id,
            callback_name=callback_name,
            event_type=event_type,
            schema_version=1,
            source_timestamp_ns=source_timestamp_ns,
            receive_timestamp_ns=receive_ns,
            receive_monotonic_ns=monotonic_ns,
            payload_json=serialize_payload(payload),
        )

    def seconds_since_last_event(self) -> float | None:
        reference_ns = self.last_event_monotonic_ns or self.subscription_started_monotonic_ns
        if reference_ns is None:
            return None
        return (time.monotonic_ns() - reference_ns) / 1_000_000_000

    def subscription_coverage(self) -> dict[str, Any]:
        seen_request_ids = set(self.last_event_by_request_ns)
        unseen = [
            instrument.security_code
            for request_id, instrument in self._instrument_by_request.items()
            if request_id not in seen_request_ids
        ]
        return {
            "subscribed_count": len(self._instrument_by_request),
            "seen_count": len(seen_request_ids & set(self._instrument_by_request)),
            "unseen_security_codes": unseen,
        }

    def tickPrice(self, reqId: int, tickType: int, price: float, attrib: Any) -> None:  # noqa: N802
        super().tickPrice(reqId, tickType, price, attrib)
        raw = self._make_raw_event(
            req_id=reqId,
            callback_name="tickPrice",
            event_type=f"TICK_PRICE_{tickType}",
            payload={
                "tick_type": tickType,
                "price": price,
                "attrib": {
                    "can_auto_execute": getattr(attrib, "canAutoExecute", None),
                    "past_limit": getattr(attrib, "pastLimit", None),
                    "pre_open": getattr(attrib, "preOpen", None),
                },
            },
        )
        self._persist(raw, canonical_from_tick_price(raw, tickType, price))

    def tickSize(self, reqId: int, tickType: int, size: Any) -> None:  # noqa: N802
        super().tickSize(reqId, tickType, size)
        raw = self._make_raw_event(
            req_id=reqId,
            callback_name="tickSize",
            event_type=f"TICK_SIZE_{tickType}",
            payload={"tick_type": tickType, "size": size},
        )
        self._persist(raw, canonical_from_tick_size(raw, tickType, size))

    def tickString(self, reqId: int, tickType: int, value: str) -> None:  # noqa: N802
        super().tickString(reqId, tickType, value)
        source_timestamp_ns = None
        if tickType == RT_VOLUME:
            parts = value.split(";")
            if len(parts) >= 3:
                try:
                    source_timestamp_ns = int(parts[2]) * 1_000_000
                except ValueError:
                    source_timestamp_ns = None

        raw = self._make_raw_event(
            req_id=reqId,
            callback_name="tickString",
            event_type=f"TICK_STRING_{tickType}",
            payload={"tick_type": tickType, "value": value},
            source_timestamp_ns=source_timestamp_ns,
        )
        canonical = canonical_from_rt_volume(raw, value) if tickType == RT_VOLUME else None
        self._persist(raw, canonical)

    def tickGeneric(self, reqId: int, tickType: int, value: float) -> None:  # noqa: N802
        super().tickGeneric(reqId, tickType, value)
        raw = self._make_raw_event(
            req_id=reqId,
            callback_name="tickGeneric",
            event_type=f"TICK_GENERIC_{tickType}",
            payload={"tick_type": tickType, "value": value},
        )
        self._persist(raw, None)

    def tickReqParams(  # noqa: N802
        self,
        tickerId: int,
        minTick: float,
        bboExchange: str,
        snapshotPermissions: int,
    ) -> None:
        super().tickReqParams(tickerId, minTick, bboExchange, snapshotPermissions)
        raw = self._make_raw_event(
            req_id=tickerId,
            callback_name="tickReqParams",
            event_type="TICK_REQUEST_PARAMETERS",
            payload={
                "min_tick": minTick,
                "bbo_exchange": bboExchange,
                "snapshot_permissions": snapshotPermissions,
            },
        )
        self._persist(raw, None)

    def marketDataType(self, reqId: int, marketDataType: int) -> None:  # noqa: N802
        super().marketDataType(reqId, marketDataType)
        raw = self._make_raw_event(
            req_id=reqId,
            callback_name="marketDataType",
            event_type="MARKET_DATA_TYPE",
            payload={"market_data_type": marketDataType},
        )
        self._persist(raw, None)

    def _persist(self, raw: RawMarketEvent, canonical: Any) -> None:
        if not self.store.append(raw, canonical):
            self.writer_overflow.set()
            LOGGER.error("market-data writer cannot accept more events")


class IBKRContractResolver(IBKRBase):
    def __init__(self, exchange: str, currency: str) -> None:
        super().__init__()
        self.exchange = exchange
        self.currency = currency
        self._request_id = 1
        self._details: dict[int, list[ContractDetails]] = {}
        self._done: dict[int, threading.Event] = {}

    def contractDetails(self, reqId: int, contractDetails: ContractDetails) -> None:  # noqa: N802
        self._details.setdefault(reqId, []).append(contractDetails)

    def contractDetailsEnd(self, reqId: int) -> None:  # noqa: N802
        event = self._done.get(reqId)
        if event:
            event.set()

    def resolve(self, security_code: str, timeout: float = 10.0) -> Instrument:
        request_id = self._request_id
        self._request_id += 1
        done = threading.Event()
        self._done[request_id] = done
        self._details[request_id] = []

        query = Contract()
        query.symbol = security_code
        query.secType = "STK"
        query.exchange = self.exchange
        query.currency = self.currency
        self.reqContractDetails(request_id, query)

        if not done.wait(timeout=timeout):
            raise TimeoutError(f"contract lookup timed out for {security_code}")

        details = self._details.pop(request_id)
        self._done.pop(request_id, None)
        if not details:
            raise LookupError(f"no IBKR contract found for {security_code}@{self.exchange}")

        exact = [item for item in details if item.contract.exchange == self.exchange]
        selected = exact[0] if exact else details[0]
        contract = selected.contract
        instrument_id = ReferenceStore.instrument_id(self.exchange, security_code)
        return Instrument(
            instrument_id=instrument_id,
            security_code=security_code,
            exchange=self.exchange,
            currency=self.currency,
            ibkr_conid=int(contract.conId),
            name=selected.longName or security_code,
            valid_from=date.today(),
        )
