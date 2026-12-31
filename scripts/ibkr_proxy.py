"""Derive L1 proxy features and phase-specific diagnostics from IBKR raw Parquet.

No IBKR connection, trading, label generation or source mutation. Each session
is evaluated independently. The input contract is the original closing-alpha
raw_market_event schema; see README for exact fields and semantics.
"""
from __future__ import annotations

import argparse
import json
import math
import sys
from bisect import bisect_left
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from itertools import groupby
from pathlib import Path

JST = timezone(timedelta(hours=9))
NS = 1_000_000_000
GRID = (
    ("152500", "15:25:00"),
    ("152600", "15:26:00"),
    ("152700", "15:27:00"),
    ("152800", "15:28:00"),
    ("152900", "15:29:00"),
    ("152930", "15:29:30"),
    ("preclose", "15:30:00"),
)
PHASES = ("continuous", "preclosing", "postclose")


def number(value: object) -> float | None:
    try:
        n = float(value)
    except (ValueError, TypeError, OverflowError):
        return None
    return n if math.isfinite(n) else None


def ratio(numerator: float, denominator: float) -> float | None:
    return numerator / denominator if denominator > 0 else None


@dataclass(frozen=True)
class Event:
    receive_ns: int
    callback: str
    payload: dict


@dataclass
class Side:
    price: float | None = None
    size: float | None = None
    updated_ns: int | None = None
    previous: tuple[float, float] | None = None

    def update(self, *, price_event: bool, value: float | None, at: int, bid: bool):
        # A price change must not be paired with the previous price's size.
        if price_event:
            if value is None or value <= 0:
                self.price = self.size = self.updated_ns = self.previous = None
                return None
            if self.price != value:
                self.price, self.size = value, None
        else:
            if value is None or value < 0:
                self.size = self.updated_ns = self.previous = None
                return None
            self.size = value
        if self.price is None or self.size is None:
            return None
        self.updated_ns = at
        current = (self.price, self.size)
        previous, self.previous = self.previous, current
        if previous is None or current == previous:
            return None
        old_price, old_size = previous
        price, size = current
        # Cont-style best-quote OFI: a quote-event proxy, not exchange order flow.
        if bid:
            return (
                size
                if price > old_price
                else -old_size if price < old_price else size - old_size
            )
        return -size if price < old_price else old_size if price > old_price else old_size - size

    @property
    def complete(self) -> bool:
        return self.price is not None and self.size is not None and self.updated_ns is not None


@dataclass(frozen=True)
class Quote:
    bid_price: float
    ask_price: float
    bid_size: float
    ask_size: float
    oldest_update_ns: int

    @property
    def midpoint(self) -> float:
        return (self.bid_price + self.ask_price) / 2

    @property
    def imbalance(self) -> float | None:
        return ratio(self.bid_size - self.ask_size, self.bid_size + self.ask_size)

    @property
    def gap_bps(self) -> float:
        return 10_000 * (self.ask_price - self.bid_price) / self.midpoint


def analyze(events: Iterable[Event], day: date, quote_max_age_seconds: float = 5.0):
    midnight = int(datetime.combine(day, datetime.min.time(), JST).timestamp()) * NS
    start = midnight + (15 * 3600 + 15 * 60) * NS
    preclose = midnight + (15 * 3600 + 25 * 60) * NS
    close = midnight + (15 * 3600 + 30 * 60) * NS
    end = close + 60 * NS
    grid = [
        midnight + sum(int(x) * y for x, y in zip(t.split(":"), (3600, 60, 1), strict=True)) * NS
        for _, t in GRID
    ]
    bid, ask = Side(), Side()
    quote_times: list[int] = []
    quote_history: list[Quote | None] = []
    counters = {phase: Counter() for phase in PHASES}
    last_native_volume = {phase: None for phase in PHASES}
    last_price = baseline = None
    ofi = ofi_abs = buy = sell = reported = total_delta = 0.0
    ofi_count = 0
    previous_total = None
    previous_event = None
    snapshots = []

    def current_quote() -> Quote | None:
        if not (bid.complete and ask.complete):
            return None
        return Quote(bid.price, ask.price, bid.size, ask.size, min(bid.updated_ns, ask.updated_ns))

    def snapshot(at: int, label: str) -> None:
        nonlocal baseline
        quote = current_quote()
        imbalance = quote.imbalance if quote else None
        if at == preclose:
            baseline = imbalance
        mid = quote.midpoint if quote and quote.bid_price <= quote.ask_price else None
        gap = quote.gap_bps if quote else None
        snapshots.append({
            "snapshot_time": label,
            "snapshot_timestamp_ns": at,
            "quote_imbalance": imbalance,
            "quote_imbalance_shift": (
                imbalance - baseline
                if at > preclose and imbalance is not None and baseline is not None
                else None
            ),
            "quote_age_seconds": (at - quote.oldest_update_ns) / NS if quote else None,
            "bid_price": quote.bid_price if quote else None,
            "ask_price": quote.ask_price if quote else None,
            "bid_size": quote.bid_size if quote else None,
            "ask_size": quote.ask_size if quote else None,
            "raw_quote_gap_bps": gap,
            "spread_bps": gap if gap is not None and gap >= 0 else None,
            "preclose_price": last_price,
            "midprice_dislocation_bps": (
                10_000 * (mid / last_price - 1) if mid is not None and last_price else None
            ),
            "order_flow_imbalance": ratio(ofi, ofi_abs),
            "ofi_raw": ofi if ofi_count else None,
            "ofi_update_count": ofi_count,
            "signed_trade_flow": ratio(buy - sell, buy + sell),
            "classified_volume_ratio": ratio(buy + sell, reported),
            "rt_reported_volume": reported,
            "rt_cumulative_delta": total_delta,
            "rt_reported_to_delta_ratio": ratio(reported, total_delta),
        })

    for event in events:
        t = event.receive_ns
        if previous_event is not None and t < previous_event:
            raise ValueError("Events must be sorted by receive time within a session")
        previous_event = t
        while len(snapshots) < len(grid) and grid[len(snapshots)] <= t:
            index = len(snapshots)
            snapshot(grid[index], GRID[index][0])
        if not start <= t < end:
            continue
        phase = "continuous" if t < preclose else "preclosing" if t < close else "postclose"
        c = counters[phase]
        c["events"] += 1
        p = event.payload
        tick = p.get("tick_type")
        if tick in (34, 35, 36):
            c[f"auction_tick_{tick}"] += 1
        if (event.callback, tick) in (
            ("tickPrice", 1),
            ("tickPrice", 2),
            ("tickSize", 0),
            ("tickSize", 3),
        ):
            price_event = event.callback == "tickPrice"
            is_bid = tick in (0, 1)
            side = bid if is_bid else ask
            before = (side.price, side.size)
            value = number(p.get("price" if price_event else "size"))
            delta = side.update(price_event=price_event, value=value, at=t, bid=is_bid)
            c["quote_callbacks"] += 1
            c[f"tick_{tick}"] += 1
            if before != (side.price, side.size):
                c["quote_changes"] += 1
            quote = current_quote()
            if quote:
                c["complete_quote_observations"] += 1
                if quote.gap_bps < 0:
                    c["crossed_quote_observations"] += 1
                elif quote.gap_bps == 0:
                    c["locked_quote_observations"] += 1
            else:
                c["incomplete_quote_observations"] += 1
            if phase == "continuous":
                quote_times.append(t)
                quote_history.append(quote)
                if delta is not None:
                    ofi += delta
                    ofi_abs += abs(delta)
                    ofi_count += 1
        elif event.callback == "tickPrice" and tick == 4 and phase == "continuous":
            value = number(p.get("price"))
            if value is not None and value > 0:
                last_price = value
        elif event.callback == "tickSize" and tick == 8:
            volume = number(p.get("size"))
            if volume is not None and volume >= 0:
                last_native_volume[phase] = volume
        elif event.callback == "tickString" and tick == 48:
            c["rtvolume_callbacks"] += 1
            try:
                fields = p["value"].split(";")
                price, size, total = (number(fields[i]) for i in (0, 1, 3))
                source = int(fields[2]) * 1_000_000
                if (
                    price is None
                    or size is None
                    or total is None
                    or price <= 0
                    or size < 0
                    or total < 0
                ):
                    raise ValueError("invalid trade")
            except (KeyError, AttributeError, IndexError, TypeError, ValueError, OverflowError):
                c["rtvolume_invalid"] += 1
                continue
            if phase != "continuous":
                continue
            # The initial cumulative value is a baseline, not a window trade.
            prior, previous_total = previous_total, total
            if prior is None:
                c["rtvolume_baseline"] += 1
                continue
            delta = total - prior
            if delta < 0:
                c["rtvolume_reset"] += 1
                continue
            if delta == 0:
                c["rtvolume_nonadvancing"] += 1
                continue
            total_delta += delta
            if size > delta:
                c["rtvolume_size_gt_delta"] += 1
                continue
            if not start <= source < preclose or source > t:
                c["rtvolume_source_outside_window"] += 1
                continue
            reported += size
            # Only use a quote received strictly before the source trade time.
            # Quotes and trades remain aggregated, and clock alignment is assumed.
            index = bisect_left(quote_times, source) - 1
            quote = quote_history[index] if index >= 0 else None
            if (
                quote is None
                or quote.gap_bps <= 0
                or source - quote.oldest_update_ns > quote_max_age_seconds * NS
            ):
                c["rtvolume_unclassified"] += 1
            elif price > quote.midpoint:
                buy += size
            elif price < quote.midpoint:
                sell += size
            else:
                c["rtvolume_unclassified"] += 1

    while len(snapshots) < len(grid):
        index = len(snapshots)
        snapshot(grid[index], GRID[index][0])
    before_close = last_native_volume["preclosing"]
    if before_close is None:
        before_close = last_native_volume["continuous"]
    after_close = last_native_volume["postclose"]
    diagnostics = []
    keys = (
        "events", "quote_callbacks", "quote_changes", "tick_0", "tick_1", "tick_2", "tick_3",
        "complete_quote_observations", "incomplete_quote_observations",
        "crossed_quote_observations",
        "locked_quote_observations", "auction_tick_34", "auction_tick_35", "auction_tick_36",
        "rtvolume_callbacks", "rtvolume_invalid", "rtvolume_baseline", "rtvolume_reset",
        "rtvolume_nonadvancing", "rtvolume_size_gt_delta",
        "rtvolume_source_outside_window", "rtvolume_unclassified",
    )
    for phase in PHASES:
        row = {"phase": phase, **{key: counters[phase][key] for key in keys}}
        row["native_volume_last"] = last_native_volume[phase]
        row["observed_close_volume_delta"] = (
            after_close - before_close
            if (
                phase == "postclose"
                and after_close is not None
                and before_close is not None
                and after_close >= before_close
            )
            else None
        )
        diagnostics.append(row)
    return snapshots, diagnostics


def write_parquet(connection, rows: list[dict], path: Path) -> None:
    # Explicit types keep all-null columns consistent between partitions.
    if not rows:
        raise ValueError(f"No rows for {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    output = path.with_suffix(".parquet.tmp")
    string_keys = {"trading_date", "session_id", "instrument_id", "snapshot_time", "phase"}
    int_keys = {
        "snapshot_timestamp_ns",
        "ofi_update_count",
        "events",
        "quote_callbacks",
        "quote_changes",
        "complete_quote_observations",
        "incomplete_quote_observations",
        "crossed_quote_observations",
        "locked_quote_observations",
    }
    types = {
        key: (
            "VARCHAR"
            if key in string_keys
            else (
                "BIGINT"
                if key in int_keys or key.startswith(("tick_", "auction_tick_", "rtvolume_"))
                else "DOUBLE"
            )
        )
        for key in rows[0]
    }
    definitions = ", ".join(f'"{key}" {dtype}' for key, dtype in types.items())
    placeholders = ", ".join("?" for _ in types)
    destination = "'" + str(output).replace("'", "''") + "'"
    try:
        output.unlink(missing_ok=True)
        connection.execute("DROP TABLE IF EXISTS output_rows")
        connection.execute(f"CREATE TEMP TABLE output_rows ({definitions})")
        connection.executemany(
            f"INSERT INTO output_rows VALUES ({placeholders})",
            [tuple(row[key] for key in types) for row in rows],
        )
        connection.execute(f"COPY output_rows TO {destination} (FORMAT PARQUET, COMPRESSION ZSTD)")
        output.replace(path)
    finally:
        output.unlink(missing_ok=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--output-dir", type=Path, default=Path("data/ibkr_proxy"))
    parser.add_argument("--quote-max-age-seconds", type=float, default=5.0)
    args = parser.parse_args()
    if not math.isfinite(args.quote_max_age_seconds) or args.quote_max_age_seconds <= 0:
        parser.error("quote max age must be finite and positive")
    try:
        import duckdb
    except ImportError:
        parser.error("Install duckdb in the existing project environment")
    root = args.data_dir / "raw_market_event" / f"trading_date={args.date}"
    files = sorted(str(p) for p in root.rglob("*.parquet"))
    if not files:
        parser.error(f"No raw Parquet files under {root}")
    connection = duckdb.connect()
    try:
        result = connection.execute("""
            SELECT session_id, instrument_id, receive_timestamp_ns, callback_name, payload_json
            FROM read_parquet(?, union_by_name=true, hive_partitioning=false)
            WHERE provider = 'IBKR' AND instrument_id IS NOT NULL
            ORDER BY session_id, instrument_id, receive_timestamp_ns, receive_monotonic_ns
        """, [files])
        def records():
            while batch := result.fetchmany(8192):
                yield from batch
        features, diagnostics = [], []
        for (session, instrument), group in groupby(records(), key=lambda row: row[:2]):
            events = (Event(int(row[2]), row[3], json.loads(row[4])) for row in group)
            snapshots, health = analyze(events, args.date, args.quote_max_age_seconds)
            identity = {
                "trading_date": args.date.isoformat(),
                "session_id": session,
                "instrument_id": instrument,
            }
            features.extend({**identity, **row} for row in snapshots)
            diagnostics.extend({**identity, **row} for row in health)
        folder = args.output_dir / f"trading_date={args.date}"
        write_parquet(connection, features, folder / "features.parquet")
        write_parquet(connection, diagnostics, folder / "diagnostics.parquet")
        print(f"{len(features)} snapshots, {len(diagnostics)} diagnostic rows -> {folder}")
        return 0
    finally:
        connection.close()


if __name__ == "__main__":
    sys.exit(main())
