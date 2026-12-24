from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import date, datetime
from typing import Any


@dataclass(frozen=True, slots=True)
class Instrument:
    instrument_id: str
    security_code: str
    exchange: str
    currency: str
    ibkr_conid: int
    name: str
    valid_from: date
    valid_to: date | None = None


@dataclass(frozen=True, slots=True)
class UniverseMembership:
    universe_id: str
    instrument_id: str
    announcement_date: date | None
    effective_from: date
    effective_to: date | None = None


@dataclass(frozen=True, slots=True)
class RawMarketEvent:
    session_id: str
    provider: str
    instrument_id: str | None
    request_id: int | None
    callback_name: str
    event_type: str
    schema_version: int
    source_timestamp_ns: int | None
    receive_timestamp_ns: int
    receive_monotonic_ns: int
    payload_json: str

    def as_row(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class CanonicalMarketEvent:
    session_id: str
    instrument_id: str
    event_type: str
    source_timestamp_ns: int | None
    receive_timestamp_ns: int
    receive_monotonic_ns: int
    last_price: float | None = None
    last_size: float | None = None
    cumulative_volume: float | None = None
    bid_price: float | None = None
    bid_size: float | None = None
    ask_price: float | None = None
    ask_size: float | None = None
    auction_price: float | None = None
    auction_volume: float | None = None
    auction_imbalance: float | None = None
    regulatory_imbalance: float | None = None
    rt_vwap: float | None = None

    @property
    def event_timestamp_ns(self) -> int:
        return self.source_timestamp_ns or self.receive_timestamp_ns

    @property
    def timestamp_basis(self) -> str:
        return "source" if self.source_timestamp_ns is not None else "receive"

    def as_row(self) -> dict[str, Any]:
        row = asdict(self)
        row["event_timestamp_ns"] = self.event_timestamp_ns
        row["timestamp_basis"] = self.timestamp_basis
        return row


@dataclass(slots=True)
class SessionState:
    session_id: str
    provider: str
    started_at: datetime
    ended_at: datetime | None = None
    status: str = "STARTING"
    disconnect_count: int = 0
    reconnect_count: int = 0
    last_error: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "provider": self.provider,
            "started_at": self.started_at.isoformat(),
            "ended_at": self.ended_at.isoformat() if self.ended_at else None,
            "status": self.status,
            "disconnect_count": self.disconnect_count,
            "reconnect_count": self.reconnect_count,
            "last_error": self.last_error,
            "metadata": self.metadata,
        }
