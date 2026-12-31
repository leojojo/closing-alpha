#!/usr/bin/env python3
"""Compute daily closing-auction features, labels, reports, and run manifests.

CLI:
    compute_features.py --data-dir DIR [--date YYYY-MM-DD]

When ``--date`` is omitted, every trading_date under
``<data-dir>/canonical_market_event/`` that is either unprocessed or whose input
fingerprint differs from the latest manifest for ``feature_version = "v0"`` is
processed.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import math
import os
import shutil
import subprocess
import sys
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import polars as pl

FEATURE_VERSION = "v0"
MARKET_TIMEZONE = ZoneInfo("Asia/Tokyo")
_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=UTC)

# (snapshot_name, hour, minute, second, strict_lt)
SNAPSHOT_SPECS: tuple[tuple[str, int, int, int, bool], ...] = (
    ("152500", 15, 25, 0, False),
    ("152600", 15, 26, 0, False),
    ("152700", 15, 27, 0, False),
    ("152800", 15, 28, 0, False),
    ("152900", 15, 29, 0, False),
    ("152930", 15, 29, 30, False),
    ("preclose", 15, 30, 0, True),
)
SNAPSHOT_NAMES: tuple[str, ...] = tuple(spec[0] for spec in SNAPSHOT_SPECS)

REQUIRED_CANONICAL_COLUMNS: tuple[str, ...] = (
    "session_id",
    "instrument_id",
    "event_type",
    "source_timestamp_ns",
    "receive_timestamp_ns",
    "receive_monotonic_ns",
    "last_price",
    "last_size",
    "cumulative_volume",
    "bid_price",
    "bid_size",
    "ask_price",
    "ask_size",
    "auction_price",
    "auction_volume",
    "auction_imbalance",
    "regulatory_imbalance",
    "rt_vwap",
)

FEATURE_SCHEMA: dict[str, pl.DataType] = {
    "trading_date": pl.String,
    "instrument_id": pl.String,
    "snapshot": pl.String,
    "snapshot_cutoff_ns": pl.Int64,
    "snapshot_last_receive_ns": pl.Int64,
    "feature_version": pl.String,
    "auction_price": pl.Float64,
    "auction_volume": pl.Float64,
    "auction_imbalance": pl.Float64,
    "regulatory_imbalance": pl.Float64,
    "last_price": pl.Float64,
    "bid_price": pl.Float64,
    "ask_price": pl.Float64,
    "auction_imbalance_abs": pl.Float64,
    "auction_imbalance_ratio": pl.Float64,
    "auction_imbalance_delta_prev": pl.Float64,
    "auction_imbalance_delta_from_1525": pl.Float64,
    "auction_price_change_from_1525_bp": pl.Float64,
    "auction_price_vs_last_bp": pl.Float64,
    "auction_volume_log": pl.Float64,
    "auction_volume_ratio_from_1525": pl.Float64,
    "bid_ask_spread_bp": pl.Float64,
    "seconds_to_close": pl.Float64,
}

LABEL_SCHEMA: dict[str, pl.DataType] = {
    "trading_date": pl.String,
    "instrument_id": pl.String,
    "snapshot": pl.String,
    "close_price": pl.Float64,
    "last_price_1525": pl.Float64,
    "auction_price": pl.Float64,
    "auction_executed": pl.Boolean,
    "auction_execution_price": pl.Float64,
    "auction_execution_basis": pl.String,
    "closing_return_bp": pl.Float64,
    "auction_return_bp": pl.Float64,
}


@dataclass(frozen=True, slots=True)
class InputFileRecord:
    rel_path: str
    size: int
    sha256: str


@dataclass(frozen=True, slots=True)
class DateInput:
    trading_date: str
    canonical_files: tuple[Path, ...]
    raw_files: tuple[Path, ...]
    session_files: tuple[Path, ...]
    session_ids: tuple[str, ...]
    session_records: tuple[dict[str, Any], ...]
    input_files: tuple[InputFileRecord, ...]
    input_fingerprint: str


@dataclass(frozen=True, slots=True)
class DateRunResult:
    trading_date: str
    reason: str
    sessions: tuple[str, ...]
    input_fingerprint: str
    input_files: tuple[InputFileRecord, ...]
    feature_rows: int
    label_rows: int
    canonical_events: int
    raw_events: int | None
    instruments: int
    report_rel_path: str


def _timestamp_ns(
    trading_date: date,
    hour: int,
    minute: int,
    second: int,
    tz: ZoneInfo = MARKET_TIMEZONE,
) -> int:
    dt_utc = datetime(
        trading_date.year, trading_date.month, trading_date.day, hour, minute, second, tzinfo=tz
    ).astimezone(UTC)
    delta = dt_utc - _EPOCH_UTC
    return (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1_000


def _format_jst(timestamp_ns: int | None) -> str:
    if timestamp_ns is None:
        return "n/a"
    seconds, rem_ns = divmod(int(timestamp_ns), 1_000_000_000)
    dt = datetime.fromtimestamp(seconds, tz=UTC).astimezone(MARKET_TIMEZONE)
    return f"{dt.strftime('%H:%M:%S')}.{rem_ns:09d}"


def _clean_float(value: Any) -> float | None:
    if value is None:
        return None
    f = float(value)
    if not math.isfinite(f):
        return None
    return f


def _clean_price(value: Any) -> float | None:
    f = _clean_float(value)
    if f is None or f <= 0.0:
        return None
    return f


def _clean_non_negative(value: Any) -> float | None:
    f = _clean_float(value)
    if f is None or f < 0.0:
        return None
    return f


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _fingerprint_files(
    data_dir: Path, paths: list[Path]
) -> tuple[tuple[InputFileRecord, ...], str]:
    records: list[InputFileRecord] = []
    for path in sorted(paths, key=lambda p: p.relative_to(data_dir).as_posix()):
        rel_path = path.relative_to(data_dir).as_posix()
        stat = path.stat()
        records.append(
            InputFileRecord(
                rel_path=rel_path,
                size=stat.st_size,
                sha256=_sha256_file(path),
            )
        )
    payload = [
        {"path": rec.rel_path, "size": rec.size, "sha256": rec.sha256} for rec in records
    ]
    digest = hashlib.sha256(
        json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    ).hexdigest()
    return tuple(records), digest


def _git_commit() -> str:
    repo_root = Path(__file__).resolve().parent.parent
    try:
        completed = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=True,
            timeout=5,
        )
        return completed.stdout.strip() or "unknown"
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.parent / f".tmp-{path.name}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    try:
        tmp_path.write_text(content, encoding="utf-8")
        tmp_path.replace(path)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp_path.unlink(missing_ok=True)
        raise


def _atomic_replace_dir_with_parquet(target_dir: Path, df: pl.DataFrame, filename: str) -> None:
    """Atomically write ``df`` into ``target_dir/filename`` via sibling tmp directory rename."""
    target_dir.parent.mkdir(parents=True, exist_ok=True)
    token = f"{os.getpid()}-{uuid.uuid4().hex[:8]}"
    tmp_dir = target_dir.parent / f".tmp-{target_dir.name}-{token}"
    backup_dir = target_dir.parent / f".old-{target_dir.name}-{token}"
    try:
        tmp_dir.mkdir(parents=False, exist_ok=False)
        df.write_parquet(tmp_dir / filename, compression="zstd", statistics=True)

        if not target_dir.exists():
            tmp_dir.rename(target_dir)
            return

        target_dir.rename(backup_dir)
        try:
            tmp_dir.rename(target_dir)
        except BaseException:
            with contextlib.suppress(OSError):
                if not target_dir.exists() and backup_dir.exists():
                    backup_dir.rename(target_dir)
            raise
        shutil.rmtree(backup_dir, ignore_errors=True)
    except BaseException:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        raise


def _load_latest_fingerprints(data_dir: Path, feature_version: str) -> dict[str, str]:
    runs_dir = data_dir / "features" / "_runs"
    if not runs_dir.is_dir():
        return {}

    manifests: list[tuple[str, str, dict[str, Any]]] = []
    for path in sorted(runs_dir.glob("*.json")):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if data.get("feature_version") != feature_version:
            continue
        created_at = str(data.get("created_at", ""))
        manifests.append((created_at, path.name, data))

    manifests.sort(key=lambda item: (item[0], item[1]))
    latest: dict[str, str] = {}
    for _, _, manifest in manifests:
        dates = manifest.get("dates")
        if not isinstance(dates, dict):
            continue
        for trading_date, entry in dates.items():
            if isinstance(entry, dict) and isinstance(entry.get("input_fingerprint"), str):
                latest[trading_date] = entry["input_fingerprint"]
    return latest


def _outputs_present(data_dir: Path, trading_date: str, feature_version: str) -> bool:
    features_dir = (
        data_dir
        / "features"
        / f"feature_version={feature_version}"
        / f"trading_date={trading_date}"
    )
    labels_dir = data_dir / "labels" / f"trading_date={trading_date}"
    report_path = data_dir / "reports" / f"{trading_date}.md"
    return (
        features_dir.is_dir()
        and any(features_dir.glob("*.parquet"))
        and labels_dir.is_dir()
        and any(labels_dir.glob("*.parquet"))
        and report_path.is_file()
    )


def _discover_canonical_dates(data_dir: Path) -> list[str]:
    canonical_root = data_dir / "canonical_market_event"
    if not canonical_root.is_dir():
        return []
    dates: list[str] = []
    for child in sorted(canonical_root.iterdir()):
        if not child.is_dir() or not child.name.startswith("trading_date="):
            continue
        trading_date = child.name.removeprefix("trading_date=")
        try:
            date.fromisoformat(trading_date)
        except ValueError:
            continue
        if any(child.rglob("*.parquet")):
            dates.append(trading_date)
    return dates


def _parse_session_date_jst(started_at: Any) -> str | None:
    if not isinstance(started_at, str) or not started_at:
        return None
    try:
        dt = datetime.fromisoformat(started_at)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=MARKET_TIMEZONE)
    return dt.astimezone(MARKET_TIMEZONE).date().isoformat()


def _session_ids_from_partition(partition_dir: Path) -> set[str]:
    session_ids: set[str] = set()
    if not partition_dir.is_dir():
        return session_ids
    for path in partition_dir.rglob("*.parquet"):
        for part in path.parts:
            if part.startswith("session_id="):
                session_ids.add(part.removeprefix("session_id="))
    return session_ids


def _collect_date_input(data_dir: Path, trading_date: str) -> DateInput:
    canonical_dir = data_dir / "canonical_market_event" / f"trading_date={trading_date}"
    if not canonical_dir.is_dir():
        raise FileNotFoundError(f"canonical partition does not exist: {canonical_dir}")
    canonical_files = sorted(canonical_dir.rglob("*.parquet"))
    if not canonical_files:
        raise FileNotFoundError(f"no canonical parquet files found under: {canonical_dir}")

    raw_dir = data_dir / "raw_market_event" / f"trading_date={trading_date}"
    raw_files = sorted(raw_dir.rglob("*.parquet")) if raw_dir.is_dir() else []

    observed_session_ids = _session_ids_from_partition(canonical_dir) | _session_ids_from_partition(
        raw_dir
    )

    session_files: list[Path] = []
    session_records: list[dict[str, Any]] = []
    sessions_root = data_dir / "sessions"
    matched_session_ids: set[str] = set(observed_session_ids)
    if sessions_root.is_dir():
        for session_json in sorted(sessions_root.glob("*/session.json")):
            try:
                record = json.loads(session_json.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            sid = str(record.get("session_id") or session_json.parent.name)
            started_date = _parse_session_date_jst(record.get("started_at"))
            if sid in observed_session_ids or started_date == trading_date:
                session_files.append(session_json)
                session_records.append(record)
                matched_session_ids.add(sid)

    all_input_paths = list(canonical_files) + list(raw_files) + list(session_files)
    input_records, fingerprint = _fingerprint_files(data_dir, all_input_paths)

    return DateInput(
        trading_date=trading_date,
        canonical_files=tuple(canonical_files),
        raw_files=tuple(raw_files),
        session_files=tuple(session_files),
        session_ids=tuple(sorted(matched_session_ids)),
        session_records=tuple(
            sorted(session_records, key=lambda rec: str(rec.get("session_id", "")))
        ),
        input_files=input_records,
        input_fingerprint=fingerprint,
    )


def _read_canonical_events(canonical_files: tuple[Path, ...]) -> pl.DataFrame:
    frames = [pl.read_parquet(path) for path in canonical_files]
    combined = pl.concat(frames, how="vertical") if len(frames) > 1 else frames[0]
    missing = [col for col in REQUIRED_CANONICAL_COLUMNS if col not in combined.columns]
    if missing:
        raise ValueError(f"canonical data is missing required column(s): {missing}")
    return combined.sort(
        ["instrument_id", "receive_timestamp_ns", "receive_monotonic_ns", "session_id"]
    )


def _count_raw_events(date_input: DateInput) -> int | None:
    if date_input.raw_files:
        total = 0
        for path in date_input.raw_files:
            total += int(pl.scan_parquet(path).select(pl.len()).collect().item())
        return total
    counts: list[int] = []
    for record in date_input.session_records:
        metadata = record.get("metadata")
        if isinstance(metadata, dict):
            persistence = metadata.get("persistence")
            if isinstance(persistence, dict) and isinstance(
                persistence.get("raw_events_written"), int
            ):
                counts.append(persistence["raw_events_written"])
    if counts:
        return sum(counts)
    return None


def _bp_return(price: float | None, base: float | None) -> float | None:
    if price is None or base is None or base <= 0.0:
        return None
    return (price / base - 1.0) * 10_000.0


def _spread_bp(bid_price: float | None, ask_price: float | None) -> float | None:
    if bid_price is None or ask_price is None:
        return None
    mid = (bid_price + ask_price) / 2.0
    if mid <= 0.0:
        return None
    return (ask_price - bid_price) / mid * 10_000.0


def _compute_instrument_rows(
    trading_date: str,
    close_ts_ns: int,
    cutoffs: tuple[tuple[str, int, bool], ...],
    day_max_receive_ns: int,
    instrument_id: str,
    events: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    # Per-field LOCF state scanned strictly by receive_timestamp_ns.
    state: dict[str, float | None] = {
        "auction_price": None,
        "auction_volume": None,
        "auction_imbalance": None,
        "regulatory_imbalance": None,
        "last_price": None,
        "bid_price": None,
        "ask_price": None,
    }
    last_receive_ns: int | None = None
    event_idx = 0
    num_events = len(events)

    snapshot_states: dict[str, dict[str, Any]] = {}

    for snap_name, cutoff_ns, strict_lt in cutoffs:
        while event_idx < num_events:
            row = events[event_idx]
            recv_ns = int(row["receive_timestamp_ns"])
            in_window = recv_ns < cutoff_ns if strict_lt else recv_ns <= cutoff_ns
            if not in_window:
                break
            last_receive_ns = recv_ns

            ap = _clean_price(row["auction_price"])
            if ap is not None:
                state["auction_price"] = ap
            av = _clean_non_negative(row["auction_volume"])
            if av is not None:
                state["auction_volume"] = av
            ai = _clean_float(row["auction_imbalance"])
            if ai is not None:
                state["auction_imbalance"] = ai
            ri = _clean_float(row["regulatory_imbalance"])
            if ri is not None:
                state["regulatory_imbalance"] = ri
            lp = _clean_price(row["last_price"])
            if lp is not None:
                state["last_price"] = lp
            bp = _clean_price(row["bid_price"])
            if bp is not None:
                state["bid_price"] = bp
            ask = _clean_price(row["ask_price"])
            if ask is not None:
                state["ask_price"] = ask
            event_idx += 1

        snapshot_states[snap_name] = {
            "cutoff_ns": cutoff_ns,
            "last_receive_ns": last_receive_ns,
            **state,
        }

    # Price columns and closing-auction execution determination (spec C).
    close_price: float | None = None
    preclose_max_cum_vol: float | None = None
    has_post_close_rt_trade = False
    post_close_rt_trade_price: float | None = None
    post_close_last_price: float | None = None
    has_cum_vol_increase = False
    saw_post_close_vol_event = False

    for row in events:
        recv_ns = int(row["receive_timestamp_ns"])
        event_type = row["event_type"]
        source_ts = row["source_timestamp_ns"]
        source_ts_ns = int(source_ts) if source_ts is not None else None
        lp = _clean_price(row["last_price"])
        last_size = _clean_non_negative(row["last_size"])
        cum_vol = _clean_non_negative(row["cumulative_volume"])

        if lp is not None:
            close_price = lp

        if recv_ns < close_ts_ns:
            if cum_vol is not None and (
                preclose_max_cum_vol is None or cum_vol > preclose_max_cum_vol
            ):
                preclose_max_cum_vol = cum_vol
        else:
            if lp is not None:
                post_close_last_price = lp

            is_preclose_late_rt = (
                event_type == "RT_VOLUME"
                and source_ts_ns is not None
                and source_ts_ns < close_ts_ns
            )
            if cum_vol is not None and not is_preclose_late_rt:
                saw_post_close_vol_event = True
                if preclose_max_cum_vol is not None and cum_vol > preclose_max_cum_vol:
                    has_cum_vol_increase = True

        if (
            event_type == "RT_VOLUME"
            and source_ts_ns is not None
            and source_ts_ns >= close_ts_ns
            and (last_size is None or last_size > 0.0)
        ):
            has_post_close_rt_trade = True
            if lp is not None:
                post_close_rt_trade_price = lp

    if has_post_close_rt_trade:
        auction_executed: bool | None = True
        auction_execution_price = (
            post_close_rt_trade_price
            if post_close_rt_trade_price is not None
            else post_close_last_price
        )
        auction_execution_basis = (
            "rt_trade_ts_and_volume" if has_cum_vol_increase else "rt_trade_ts"
        )
    elif has_cum_vol_increase:
        auction_executed = True
        auction_execution_price = post_close_last_price
        auction_execution_basis = "volume_increase"
    elif day_max_receive_ns < close_ts_ns:
        auction_executed = None
        auction_execution_price = None
        auction_execution_basis = "no_post_close_observation"
    elif preclose_max_cum_vol is None:
        auction_executed = None
        auction_execution_price = None
        auction_execution_basis = "missing_preclose_volume_baseline"
    elif saw_post_close_vol_event:
        auction_executed = False
        auction_execution_price = None
        auction_execution_basis = "no_volume_increase"
    else:
        auction_executed = None
        auction_execution_price = None
        auction_execution_basis = "no_post_close_instrument_events"

    snap_1525 = snapshot_states["152500"]
    last_price_1525: float | None = snap_1525["last_price"]
    auction_price_1525: float | None = snap_1525["auction_price"]
    auction_volume_1525: float | None = snap_1525["auction_volume"]
    imbalance_1525: float | None = snap_1525["auction_imbalance"]
    closing_return_bp = _bp_return(close_price, last_price_1525)

    feature_rows: list[dict[str, Any]] = []
    label_rows: list[dict[str, Any]] = []
    prev_imbalance: float | None = None

    for snap_name in SNAPSHOT_NAMES:
        cur = snapshot_states[snap_name]
        ap = cur["auction_price"]
        av = cur["auction_volume"]
        ai = cur["auction_imbalance"]
        ri = cur["regulatory_imbalance"]
        lp = cur["last_price"]
        bp = cur["bid_price"]
        ask = cur["ask_price"]

        imbalance_abs = abs(ai) if ai is not None else None
        imbalance_ratio = ai / av if (ai is not None and av is not None and av > 0.0) else None
        imbalance_delta_prev = (
            ai - prev_imbalance if (ai is not None and prev_imbalance is not None) else None
        )
        imbalance_delta_from_1525 = (
            ai - imbalance_1525 if (ai is not None and imbalance_1525 is not None) else None
        )
        auction_volume_log = math.log(av) if (av is not None and av > 0.0) else None
        auction_volume_ratio_from_1525 = (
            av / auction_volume_1525
            if (av is not None and auction_volume_1525 is not None and auction_volume_1525 > 0.0)
            else None
        )
        seconds_to_close = (close_ts_ns - int(cur["cutoff_ns"])) / 1_000_000_000.0

        feature_rows.append(
            {
                "trading_date": trading_date,
                "instrument_id": instrument_id,
                "snapshot": snap_name,
                "snapshot_cutoff_ns": int(cur["cutoff_ns"]),
                "snapshot_last_receive_ns": cur["last_receive_ns"],
                "feature_version": FEATURE_VERSION,
                "auction_price": ap,
                "auction_volume": av,
                "auction_imbalance": ai,
                "regulatory_imbalance": ri,
                "last_price": lp,
                "bid_price": bp,
                "ask_price": ask,
                "auction_imbalance_abs": imbalance_abs,
                "auction_imbalance_ratio": imbalance_ratio,
                "auction_imbalance_delta_prev": imbalance_delta_prev,
                "auction_imbalance_delta_from_1525": imbalance_delta_from_1525,
                "auction_price_change_from_1525_bp": _bp_return(ap, auction_price_1525),
                "auction_price_vs_last_bp": _bp_return(ap, lp),
                "auction_volume_log": auction_volume_log,
                "auction_volume_ratio_from_1525": auction_volume_ratio_from_1525,
                "bid_ask_spread_bp": _spread_bp(bp, ask),
                "seconds_to_close": seconds_to_close,
            }
        )

        label_rows.append(
            {
                "trading_date": trading_date,
                "instrument_id": instrument_id,
                "snapshot": snap_name,
                "close_price": close_price,
                "last_price_1525": last_price_1525,
                "auction_price": ap,
                "auction_executed": auction_executed,
                "auction_execution_price": auction_execution_price,
                "auction_execution_basis": auction_execution_basis,
                "closing_return_bp": closing_return_bp,
                "auction_return_bp": _bp_return(close_price, ap),
            }
        )

        prev_imbalance = ai

    return feature_rows, label_rows


def _build_features_and_labels(
    trading_date: str,
    canonical_df: pl.DataFrame,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    td = date.fromisoformat(trading_date)
    close_ts_ns = _timestamp_ns(td, 15, 30, 0)
    cutoffs = tuple(
        (name, _timestamp_ns(td, hour, minute, second), strict_lt)
        for name, hour, minute, second, strict_lt in SNAPSHOT_SPECS
    )

    if canonical_df.height == 0:
        return (
            pl.DataFrame(schema=FEATURE_SCHEMA),
            pl.DataFrame(schema=LABEL_SCHEMA),
        )

    day_max_receive_ns = int(canonical_df["receive_timestamp_ns"].max())
    grouped_rows: dict[str, list[dict[str, Any]]] = {}
    for row in canonical_df.to_dicts():
        instrument_id = str(row["instrument_id"])
        grouped_rows.setdefault(instrument_id, []).append(row)

    all_features: list[dict[str, Any]] = []
    all_labels: list[dict[str, Any]] = []
    for instrument_id in sorted(grouped_rows):
        f_rows, l_rows = _compute_instrument_rows(
            trading_date=trading_date,
            close_ts_ns=close_ts_ns,
            cutoffs=cutoffs,
            day_max_receive_ns=day_max_receive_ns,
            instrument_id=instrument_id,
            events=grouped_rows[instrument_id],
        )
        all_features.extend(f_rows)
        all_labels.extend(l_rows)

    features_df = pl.DataFrame(all_features, schema=FEATURE_SCHEMA)
    labels_df = pl.DataFrame(all_labels, schema=LABEL_SCHEMA)
    return features_df, labels_df


def _fmt_num(value: float | None, decimals: int = 2) -> str:
    if value is None or not math.isfinite(value):
        return "n/a"
    return f"{value:.{decimals}f}"


def _fmt_pct(numerator: int, denominator: int) -> str:
    if denominator <= 0:
        return "n/a"
    return f"{100.0 * numerator / denominator:.1f}% ({numerator}/{denominator})"


def _quantile_summary(series: pl.Series) -> dict[str, Any]:
    clean = series.drop_nulls().drop_nans()
    if clean.len() == 0:
        return {"n": 0}
    return {
        "n": int(clean.len()),
        "min": float(clean.min()),
        "p10": float(clean.quantile(0.10, interpolation="linear")),
        "p25": float(clean.quantile(0.25, interpolation="linear")),
        "p50": float(clean.quantile(0.50, interpolation="linear")),
        "p75": float(clean.quantile(0.75, interpolation="linear")),
        "p90": float(clean.quantile(0.90, interpolation="linear")),
        "max": float(clean.max()),
    }


def _sign_agreement(df: pl.DataFrame, col_a: str, col_b: str) -> tuple[int, int, int]:
    """Return (matched, total_nonzero, excluded_zero_or_null)."""
    sub = df.select([col_a, col_b])
    matched = 0
    total = 0
    for a, b in sub.iter_rows():
        if a is None or b is None or not math.isfinite(a) or not math.isfinite(b):
            continue
        if a == 0.0 or b == 0.0:
            continue
        total += 1
        if (a > 0.0 and b > 0.0) or (a < 0.0 and b < 0.0):
            matched += 1
    excluded = sub.height - total
    return matched, total, excluded


def _render_daily_report(
    date_input: DateInput,
    canonical_df: pl.DataFrame,
    features_df: pl.DataFrame,
    labels_df: pl.DataFrame,
    raw_event_count: int | None,
) -> str:
    trading_date = date_input.trading_date
    td = date.fromisoformat(trading_date)
    close_ts_ns = _timestamp_ns(td, 15, 30, 0)
    window_start_ns = _timestamp_ns(td, 15, 15, 0)
    window_end_ns = _timestamp_ns(td, 15, 31, 0)

    canonical_count = canonical_df.height
    instrument_count = (
        int(canonical_df["instrument_id"].n_unique()) if canonical_count > 0 else 0
    )
    disconnect_total = sum(int(r.get("disconnect_count") or 0) for r in date_input.session_records)
    reconnect_total = sum(int(r.get("reconnect_count") or 0) for r in date_input.session_records)

    raw_label = str(raw_event_count) if raw_event_count is not None else "n/a"

    # Execution summary (instrument-day level).
    day_labels = labels_df.select(
        ["instrument_id", "auction_executed", "auction_execution_basis", "closing_return_bp"]
    ).unique(subset=["instrument_id"], keep="first")
    exec_true = int(day_labels.filter(pl.col("auction_executed").eq(True)).height)
    exec_false = int(day_labels.filter(pl.col("auction_executed").eq(False)).height)
    exec_null = int(day_labels.filter(pl.col("auction_executed").is_null()).height)

    joined = features_df.select(
        ["trading_date", "instrument_id", "snapshot", "auction_imbalance", "bid_ask_spread_bp"]
    ).join(
        labels_df.select(["trading_date", "instrument_id", "snapshot", "auction_return_bp"]),
        on=["trading_date", "instrument_id", "snapshot"],
        how="inner",
    )
    all_matched, all_total, _ = _sign_agreement(joined, "auction_imbalance", "auction_return_bp")
    sign_headline = _fmt_pct(all_matched, all_total)

    lines: list[str] = [
        f"# Daily Report: {trading_date}",
        "",
        (
            f"Summary: canonical={canonical_count}, raw={raw_label}, "
            f"instruments={instrument_count}, disconnects={disconnect_total}, "
            f"features={features_df.height}, labels={labels_df.height}, "
            f"auction_executed={exec_true}/{exec_false}/{exec_null} (T/F/null), "
            f"imbalance_sign_match={sign_headline}"
        ),
        "",
        "## A. Data Quality Summary",
        "",
        f"- feature_version: `{FEATURE_VERSION}`",
        f"- sessions: {len(date_input.session_ids)}",
        f"- raw_events: {raw_label}",
        f"- canonical_events: {canonical_count}",
        f"- instruments: {instrument_count}",
        f"- disconnect_count_total: {disconnect_total}",
        f"- reconnect_count_total: {reconnect_total}",
        f"- feature_rows: {features_df.height}",
        f"- label_rows: {labels_df.height}",
        "",
        "### Sessions",
        "",
    ]

    if date_input.session_records:
        lines.extend(
            [
                "| session_id | status | started_at | ended_at | disconnects | reconnects |",
                "| --- | --- | --- | --- | ---: | ---: |",
            ]
        )
        for rec in date_input.session_records:
            lines.append(
                f"| {rec.get('session_id', 'n/a')} | {rec.get('status', 'n/a')} | "
                f"{rec.get('started_at', 'n/a')} | {rec.get('ended_at') or 'n/a'} | "
                f"{int(rec.get('disconnect_count') or 0)} | "
                f"{int(rec.get('reconnect_count') or 0)} |"
            )
    else:
        lines.append("No matching `session.json` records found.")

    lines.extend(["", "### Auction Field Non-Null Rates", ""])
    lines.extend(
        [
            "| field | canonical event rate | feature snapshot rate |",
            "| --- | --- | --- |",
        ]
    )
    for field_name in (
        "auction_price",
        "auction_volume",
        "auction_imbalance",
        "regulatory_imbalance",
    ):
        can_non_null = (
            int(canonical_df[field_name].is_not_null().sum()) if canonical_count > 0 else 0
        )
        feat_non_null = (
            int(features_df[field_name].is_not_null().sum()) if features_df.height > 0 else 0
        )
        lines.append(
            f"| `{field_name}` | {_fmt_pct(can_non_null, canonical_count)} | "
            f"{_fmt_pct(feat_non_null, features_df.height)} |"
        )

    lines.extend(["", "### Window Coverage (15:15:00-15:31:00 JST)", ""])
    if canonical_count > 0:
        min_recv = int(canonical_df["receive_timestamp_ns"].min())
        max_recv = int(canonical_df["receive_timestamp_ns"].max())
        in_window_count = int(
            canonical_df.filter(
                (pl.col("receive_timestamp_ns") >= window_start_ns)
                & (pl.col("receive_timestamp_ns") <= window_end_ns)
            ).height
        )
        per_inst_last = (
            canonical_df.group_by("instrument_id")
            .agg(pl.col("receive_timestamp_ns").max().alias("last_recv"))
            .sort("instrument_id")
        )
        last_min = int(per_inst_last["last_recv"].min())
        last_median = int(per_inst_last["last_recv"].median())
        last_max = int(per_inst_last["last_recv"].max())
        reached_close = int(per_inst_last.filter(pl.col("last_recv") >= close_ts_ns).height)
        lines.extend(
            [
                f"- first_receive_jst: `{_format_jst(min_recv)}`",
                f"- last_receive_jst: `{_format_jst(max_recv)}`",
                f"- events_in_1515_1531_window: {_fmt_pct(in_window_count, canonical_count)}",
                f"- instrument_last_event_jst (min / median / max): "
                f"`{_format_jst(last_min)}` / `{_format_jst(last_median)}` / "
                f"`{_format_jst(last_max)}`",
                f"- instruments_with_event_at_or_after_153000: "
                f"{_fmt_pct(reached_close, instrument_count)}",
            ]
        )
    else:
        lines.append("No canonical events found.")

    lines.extend(["", "### Auction Execution Determination (instrument-day)", ""])
    lines.append(f"- executed (`true`): {exec_true}")
    lines.append(f"- not executed (`false`): {exec_false}")
    lines.append(f"- undetermined (`null`): {exec_null}")
    if day_labels.height > 0:
        basis_counts = (
            day_labels.group_by("auction_execution_basis")
            .len()
            .sort("auction_execution_basis")
            .to_dicts()
        )
        for item in basis_counts:
            lines.append(f"  - `{item['auction_execution_basis']}`: {item['len']}")

    lines.extend(["", "## E. Distributions & Sign Agreement", ""])
    lines.extend(
        [
            "| metric | n | min | p10 | p25 | p50 | p75 | p90 | max |",
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
    )
    for label, series in (
        ("auction_imbalance (all snapshots)", features_df["auction_imbalance"]),
        (
            "auction_imbalance (preclose)",
            features_df.filter(pl.col("snapshot") == "preclose")["auction_imbalance"],
        ),
        ("bid_ask_spread_bp (all snapshots)", features_df["bid_ask_spread_bp"]),
        ("closing_return_bp (instrument-day)", day_labels["closing_return_bp"]),
        ("auction_return_bp (all snapshots)", labels_df["auction_return_bp"]),
    ):
        q = _quantile_summary(series)
        if q["n"] == 0:
            lines.append(f"| {label} | 0 | n/a | n/a | n/a | n/a | n/a | n/a | n/a |")
        else:
            lines.append(
                f"| {label} | {q['n']} | {_fmt_num(q['min'])} | {_fmt_num(q['p10'])} | "
                f"{_fmt_num(q['p25'])} | {_fmt_num(q['p50'])} | {_fmt_num(q['p75'])} | "
                f"{_fmt_num(q['p90'])} | {_fmt_num(q['max'])} |"
            )

    lines.extend(["", "### Imbalance Sign vs `auction_return_bp` Sign Agreement", ""])
    lines.extend(
        [
            "| snapshot | agreement | matched / n_nonzero | excluded (zero/null) |",
            "| --- | --- | ---: | ---: |",
        ]
    )
    for snap_name in SNAPSHOT_NAMES:
        snap_df = joined.filter(pl.col("snapshot") == snap_name)
        m, t, ex = _sign_agreement(snap_df, "auction_imbalance", "auction_return_bp")
        rate = f"{100.0 * m / t:.1f}%" if t > 0 else "n/a"
        lines.append(f"| `{snap_name}` | {rate} | {m} / {t} | {ex} |")
    all_rate = f"{100.0 * all_matched / all_total:.1f}%" if all_total > 0 else "n/a"
    lines.append(
        f"| `ALL` | {all_rate} | {all_matched} / {all_total} | {joined.height - all_total} |"
    )
    lines.append("")
    return "\n".join(lines)


def _select_target_dates(
    data_dir: Path,
    explicit_date: str | None,
) -> list[tuple[str, str]]:
    if explicit_date is not None:
        date.fromisoformat(explicit_date)
        return [(explicit_date, "explicit")]

    latest_fingerprints = _load_latest_fingerprints(data_dir, FEATURE_VERSION)
    targets: list[tuple[str, str]] = []
    for trading_date in _discover_canonical_dates(data_dir):
        if trading_date not in latest_fingerprints or not _outputs_present(
            data_dir, trading_date, FEATURE_VERSION
        ):
            targets.append((trading_date, "new"))
            continue
        date_input = _collect_date_input(data_dir, trading_date)
        if date_input.input_fingerprint != latest_fingerprints[trading_date]:
            targets.append((trading_date, "input_changed"))
    return targets


def _write_run_manifest(
    data_dir: Path,
    mode: str,
    git_commit: str,
    results: list[DateRunResult],
) -> Path:
    now_utc = datetime.now(UTC)
    run_id = f"{now_utc.strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
    manifest = {
        "run_id": run_id,
        "created_at": now_utc.isoformat(),
        "feature_version": FEATURE_VERSION,
        "git_commit": git_commit,
        "mode": mode,
        "dates": {
            res.trading_date: {
                "trading_date": res.trading_date,
                "reason": res.reason,
                "sessions": list(res.sessions),
                "input_fingerprint": res.input_fingerprint,
                "input_files": [
                    {"path": f.rel_path, "size": f.size, "sha256": f.sha256}
                    for f in res.input_files
                ],
                "feature_rows": res.feature_rows,
                "label_rows": res.label_rows,
                "canonical_events": res.canonical_events,
                "raw_events": res.raw_events,
                "instruments": res.instruments,
                "report_path": res.report_rel_path,
            }
            for res in results
        },
    }
    manifest_path = data_dir / "features" / "_runs" / f"{run_id}.json"
    _atomic_write_text(
        manifest_path,
        json.dumps(manifest, indent=2, sort_keys=True) + "\n",
    )
    return manifest_path


def compute_features(
    data_dir: Path,
    explicit_date: str | None = None,
) -> tuple[list[DateRunResult], Path | None]:
    if not data_dir.is_dir():
        raise FileNotFoundError(f"data directory does not exist: {data_dir}")

    targets = _select_target_dates(data_dir, explicit_date)
    if not targets:
        return [], None

    git_commit = _git_commit()
    results: list[DateRunResult] = []
    for trading_date, reason in targets:
        date_input = _collect_date_input(data_dir, trading_date)
        canonical_df = _read_canonical_events(date_input.canonical_files)
        raw_event_count = _count_raw_events(date_input)
        features_df, labels_df = _build_features_and_labels(trading_date, canonical_df)
        report_md = _render_daily_report(
            date_input=date_input,
            canonical_df=canonical_df,
            features_df=features_df,
            labels_df=labels_df,
            raw_event_count=raw_event_count,
        )

        features_dir = (
            data_dir
            / "features"
            / f"feature_version={FEATURE_VERSION}"
            / f"trading_date={trading_date}"
        )
        labels_dir = data_dir / "labels" / f"trading_date={trading_date}"
        report_rel_path = f"reports/{trading_date}.md"
        report_path = data_dir / report_rel_path

        _atomic_replace_dir_with_parquet(features_dir, features_df, "part-000001.parquet")
        _atomic_replace_dir_with_parquet(labels_dir, labels_df, "part-000001.parquet")
        _atomic_write_text(report_path, report_md)

        instrument_count = (
            int(canonical_df["instrument_id"].n_unique()) if canonical_df.height > 0 else 0
        )
        results.append(
            DateRunResult(
                trading_date=trading_date,
                reason=reason,
                sessions=date_input.session_ids,
                input_fingerprint=date_input.input_fingerprint,
                input_files=date_input.input_files,
                feature_rows=features_df.height,
                label_rows=labels_df.height,
                canonical_events=canonical_df.height,
                raw_events=raw_event_count,
                instruments=instrument_count,
                report_rel_path=report_rel_path,
            )
        )

    mode = "explicit_date" if explicit_date is not None else "auto"
    manifest_path = _write_run_manifest(data_dir, mode, git_commit, results)
    return results, manifest_path


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Compute closing-auction v0 feature snapshots, labels, daily markdown reports, "
            "and run manifests from canonical_market_event Parquet partitions."
        )
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        required=True,
        help="Path to the recorder data directory (containing canonical_market_event/, etc.)",
    )
    parser.add_argument(
        "--date",
        default=None,
        help="Optional trading_date (YYYY-MM-DD). If omitted, process new and changed dates.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        results, manifest_path = compute_features(args.data_dir, explicit_date=args.date)
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    if not results:
        print("Up to date: 0 trading dates to process.")
        return 0

    for res in results:
        print(
            f"[{res.trading_date}] reason={res.reason} "
            f"canonical={res.canonical_events} instruments={res.instruments} "
            f"features={res.feature_rows} labels={res.label_rows} "
            f"fingerprint={res.input_fingerprint[:12]} report={res.report_rel_path}"
        )
    if manifest_path is not None:
        print(f"Manifest: {manifest_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
