from __future__ import annotations

import tomllib
from dataclasses import dataclass
from pathlib import Path
from zoneinfo import ZoneInfo


@dataclass(frozen=True, slots=True)
class IBKRConfig:
    host: str
    port: int
    client_id: int
    exchange: str
    currency: str
    market_data_type: int
    generic_ticks: str
    subscription_rate_per_second: float


@dataclass(frozen=True, slots=True)
class RecorderConfig:
    universe_id: str
    data_dir: Path
    timezone: ZoneInfo
    window_start: str
    window_end: str
    batch_size: int
    flush_interval_seconds: float
    queue_capacity: int


@dataclass(frozen=True, slots=True)
class HealthConfig:
    stale_after_seconds: float
    stale_grace_before_end_seconds: float = 60.0


@dataclass(frozen=True, slots=True)
class AppConfig:
    ibkr: IBKRConfig
    recorder: RecorderConfig
    health: HealthConfig


def load_config(path: str | Path) -> AppConfig:
    config_path = Path(path)
    with config_path.open("rb") as file_handle:
        raw = tomllib.load(file_handle)

    ibkr = raw["ibkr"]
    recorder = raw["recorder"]
    health = raw.get("health", {})

    subscription_rate = float(ibkr.get("subscription_rate_per_second", 40.0))
    if subscription_rate <= 0:
        raise ValueError("ibkr.subscription_rate_per_second must be > 0")

    stale_grace_before_end = float(health.get("stale_grace_before_end_seconds", 60.0))
    if stale_grace_before_end < 0:
        raise ValueError("health.stale_grace_before_end_seconds must be >= 0")

    return AppConfig(
        ibkr=IBKRConfig(
            host=str(ibkr["host"]),
            port=int(ibkr["port"]),
            client_id=int(ibkr["client_id"]),
            exchange=str(ibkr.get("exchange", "TSEJ")),
            currency=str(ibkr.get("currency", "JPY")),
            market_data_type=int(ibkr.get("market_data_type", 1)),
            generic_ticks=str(ibkr.get("generic_ticks", "225,233")),
            subscription_rate_per_second=subscription_rate,
        ),
        recorder=RecorderConfig(
            universe_id=str(recorder.get("universe_id", "TOPIX100")),
            data_dir=Path(recorder.get("data_dir", "data")),
            timezone=ZoneInfo(str(recorder.get("timezone", "Asia/Tokyo"))),
            window_start=str(recorder.get("window_start", "15:15:00")),
            window_end=str(recorder.get("window_end", "15:31:00")),
            batch_size=int(recorder.get("batch_size", 5000)),
            flush_interval_seconds=float(recorder.get("flush_interval_seconds", 2.0)),
            queue_capacity=int(recorder.get("queue_capacity", 200000)),
        ),
        health=HealthConfig(
            stale_after_seconds=float(health.get("stale_after_seconds", 15.0)),
            stale_grace_before_end_seconds=stale_grace_before_end,
        ),
    )
