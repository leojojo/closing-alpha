"""Read-only MarketSpeed II RSS snapshot collection via an open Excel instance."""
from __future__ import annotations

import argparse
import csv
import json
import logging
import math
import re
import time
import uuid
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from datetime import time as wall_time
from pathlib import Path

JST = timezone(timedelta(hours=9))
PROVIDER = "RAKUTEN_RSS"
SCHEMA_VERSION = 1
SHEET = "RSS"
START = wall_time(15, 15)
PRE_CLOSE = wall_time(15, 25)
CLOSE = wall_time(15, 30)
END = wall_time(15, 31)

# RssMarket takes the official Japanese item name, not its item number.
# Keep unnumbered best quotes separate from numbered book levels.
FIELDS = {
    "market_code": "市場コード",
    "market_date": "現在日付",
    "last_price": "現在値",
    "last_time": "現在値詳細時刻",
    "price_flag": "現在値フラグ",
    "previous_close": "前日終値",
    "volume": "出来高",
    "turnover": "売買代金",
    "vwap": "出来高加重平均",
    "open_price": "始値",
    "open_time": "始値詳細時刻",
    "high_price": "高値",
    "low_price": "安値",
    "best_ask_price": "最良売気配値",
    "best_bid_price": "最良買気配値",
    "best_ask_size": "最良売気配数量",
    "best_bid_size": "最良買気配数量",
    "best_ask_time": "最良売気配詳細時刻",
    "best_bid_time": "最良買気配詳細時刻",
    "special_ask_flag": "特別売気配フラグ",
    "special_bid_flag": "特別買気配フラグ",
    **{f"ask_price_{i}": f"最良売気配値{i}" for i in range(1, 11)},
    **{f"bid_price_{i}": f"最良買気配値{i}" for i in range(1, 11)},
    **{f"ask_size_{i}": f"最良売気配数量{i}" for i in range(1, 11)},
    **{f"bid_size_{i}": f"最良買気配数量{i}" for i in range(1, 11)},
    "market_sell_size": "売成行数量",
    "market_buy_size": "買成行数量",
    "over_size": "OVER気配数量",
    "under_size": "UNDER気配数量",
}
HEADERS = ("security_code", *FIELDS.values())
BOARD_FIELDS = tuple(
    k for k in FIELDS if k.startswith(("ask_price_", "bid_price_", "ask_size_", "bid_size_"))
)
QUANTITY_FIELDS = ("market_sell_size", "market_buy_size", "over_size", "under_size")
LOG = logging.getLogger("rakuten_rss")


def load_codes(path: Path) -> list[str]:
    codes = []
    with path.open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.reader(stream):
            if not row or not row[0].strip() or row[0].lstrip().startswith("#"):
                continue
            code = row[0].strip().upper().removesuffix(".T")
            if code == "SECURITY_CODE" or code == "銘柄コード":
                continue
            if not re.fullmatch(r"[0-9A-Z]{4,5}", code):
                raise ValueError(f"Invalid TSE code: {code!r}")
            codes.append(code)
    if not 1 <= len(codes) <= 500 or len(set(codes)) != len(codes):
        raise ValueError("Provide 1–500 unique TSE codes; use the existing approved Universe list.")
    return codes


def excel_app():
    try:
        import win32com.client
    except ImportError as exc:
        raise RuntimeError("Run on Windows with Excel and pywin32 installed.") from exc
    # Do not launch an isolated Excel process: RSS is loaded into the user's instance.
    return win32com.client.GetActiveObject("Excel.Application")


def prepare(path: Path, codes: list[str]) -> None:
    path = path.resolve()
    if path.suffix.lower() != ".xlsx" or path.exists():
        raise ValueError("Choose a new .xlsx path; existing workbooks are never overwritten.")
    path.parent.mkdir(parents=True, exist_ok=True)
    excel = excel_app()
    book = excel.Workbooks.Add()
    sheet = book.Worksheets(1)
    sheet.Name = SHEET
    sheet.Range(sheet.Cells(1, 1), sheet.Cells(1, len(HEADERS))).Value2 = (HEADERS,)
    symbols = sheet.Range(sheet.Cells(2, 1), sheet.Cells(len(codes) + 1, 1))
    symbols.NumberFormat = "@"
    symbols.Value2 = tuple((f"{code}.T",) for code in codes)
    formulas = sheet.Range(sheet.Cells(2, 2), sheet.Cells(len(codes) + 1, len(HEADERS)))
    formulas.FormulaR1C1 = "=RssMarket(RC1,R1C)"
    book.SaveAs(str(path), FileFormat=51)
    LOG.info(
        "Prepared %s: %d symbols, %d RSS fields. Leave Excel open and connect RSS.",
        path,
        len(codes),
        len(FIELDS),
    )


def open_sheet(path: Path, codes: list[str]):
    excel = excel_app()
    target = path.resolve()
    books = [book for book in excel.Workbooks if Path(str(book.FullName)).resolve() == target]
    if len(books) != 1:
        raise RuntimeError(f"Open {target} in the logged-in Excel instance first.")
    sheet = books[0].Worksheets(SHEET)
    values = sheet.Range(sheet.Cells(1, 1), sheet.Cells(1, len(HEADERS))).Value2
    if tuple(values[0]) != HEADERS:
        raise ValueError("RSS workbook field layout does not match this recorder version.")
    return sheet.Range(sheet.Cells(2, 1), sheet.Cells(len(codes) + 1, len(HEADERS)))


def json_value(value):
    # Value2 returns scalar strings/numbers/booleans/None. Excel dates may be serials.
    # Do not convert blank, '-' or COM error values to zero.
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    raise TypeError(f"Unexpected Excel value type: {type(value).__name__}")


def snapshot_rows(
    matrix, codes, session_id, sequence, started_ns, received_ns, mode, received_monotonic_ns
):
    if len(matrix) != len(codes):
        raise ValueError("Unexpected number of Excel rows")
    trading_date = datetime.fromtimestamp(received_ns / 1e9, JST).date().isoformat()
    rows = []
    for code, row in zip(codes, matrix, strict=True):
        if len(row) != len(HEADERS) or row[0] != f"{code}.T":
            raise ValueError(f"Workbook layout or symbol changed at {code}")
        payload = {
            name: json_value(value)
            for name, value in zip(FIELDS.values(), row[1:], strict=True)
        }
        rows.append({
            "trading_date": trading_date, "session_id": session_id,
            "provider": PROVIDER, "schema_version": SCHEMA_VERSION,
            "security_code": code, "exchange": "TSE", "mode": mode,
            "snapshot_sequence": sequence, "read_started_ns": started_ns,
            "receive_timestamp_ns": received_ns,
            "receive_monotonic_ns": received_monotonic_ns,
            "payload_json": json.dumps(
                payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False
            ),
        })
    return rows


def write_part(path: Path, rows: list[dict]) -> None:
    import polars as pl

    schema = {
        key: pl.String
        for key in (
            "trading_date",
            "session_id",
            "provider",
            "security_code",
            "exchange",
            "mode",
            "payload_json",
        )
    }
    schema.update({
        key: pl.Int64
        for key in (
            "schema_version",
            "snapshot_sequence",
            "read_started_ns",
            "receive_timestamp_ns",
            "receive_monotonic_ns",
        )
    })
    temporary = path.with_suffix(".tmp")
    pl.DataFrame(rows, schema=schema).write_parquet(temporary, compression="zstd")
    temporary.replace(path)


def write_manifest(directory: Path, state: dict) -> None:
    temporary = directory / "session.json.tmp"
    temporary.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    temporary.replace(directory / "session.json")


def phase_of(received_ns: int) -> str:
    received = datetime.fromtimestamp(received_ns / 1e9, JST).time()
    if START <= received < PRE_CLOSE:
        return "continuous"
    if PRE_CLOSE <= received < CLOSE:
        return "preclosing"
    if CLOSE <= received < END:
        return "postclose"
    return "outside"


def positive_or_zero(value) -> bool:
    # Negative COM error integers, placeholders, bool and null are not quantities.
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value >= 0
    )


def vendor_date(value) -> str | None:
    try:
        if isinstance(value, str):
            return date.fromisoformat(value.strip().replace("/", "-")[:10]).isoformat()
        if positive_or_zero(value):
            return (date(1899, 12, 30) + timedelta(days=int(value))).isoformat()
    except (ValueError, OverflowError):
        return None
    return None


class Coverage:
    """Track observation coverage without claiming each read is a new exchange event."""

    def __init__(self):
        self.counts = {}
        self.previous_board = {}

    def add(self, row: dict) -> None:
        phase = phase_of(row["receive_timestamp_ns"])
        key = (row["security_code"], phase)
        counts = self.counts.setdefault(key, Counter())
        counts["snapshots"] += 1
        payload = json.loads(row["payload_json"])
        same_date = vendor_date(payload.get(FIELDS["market_date"])) == row["trading_date"]
        if not same_date:
            counts["date_missing_or_mismatch"] += 1
        if payload.get(FIELDS["market_code"]) != "T":
            counts["market_code_missing_or_mismatch"] += 1
        if not same_date or payload.get(FIELDS["market_code"]) != "T":
            self.previous_board.pop(key, None)
            return
        counts["dated_tse_snapshots"] += 1
        flag = payload.get(FIELDS["price_flag"])
        if flag == "P":
            counts["flag_p"] += 1
        if flag == "C":
            counts["flag_c"] += 1
        for name in ("volume", "last_price", "open_price"):
            value = payload.get(FIELDS[name])
            if positive_or_zero(value) and (name == "volume" or value > 0):
                counts[f"{name}_numeric"] += 1
                if f"{name}_first" not in counts:
                    counts[f"{name}_first"] = value
                counts[f"{name}_last"] = value
        for name in QUANTITY_FIELDS:
            value = payload.get(FIELDS[name])
            if positive_or_zero(value):
                counts[f"{name}_numeric"] += 1
                if value > 0:
                    counts[f"{name}_nonzero"] += 1
        if all(
            positive_or_zero(payload.get(FIELDS[f"best_{side}_price"]))
            and payload[FIELDS[f"best_{side}_price"]] > 0
            and positive_or_zero(payload.get(FIELDS[f"best_{side}_size"]))
            for side in ("bid", "ask")
        ):
            counts["unnumbered_best_complete"] += 1
        both_sides = all(
            positive_or_zero(payload.get(FIELDS[f"{side}_price_1"]))
            and payload[FIELDS[f"{side}_price_1"]] > 0
            and positive_or_zero(payload.get(FIELDS[f"{side}_size_1"]))
            for side in ("bid", "ask")
        )
        if both_sides:
            counts["numbered_best_complete"] += 1
            board = tuple(payload.get(FIELDS[name]) for name in BOARD_FIELDS)
            if key in self.previous_board and board != self.previous_board[key]:
                counts["board_changes_observed"] += 1
            self.previous_board[key] = board
        else:
            self.previous_board.pop(key, None)

    def report(self) -> list[dict]:
        return [
            {"security_code": code, "phase": phase, **dict(sorted(counts.items()))}
            for (code, phase), counts in sorted(self.counts.items())
        ]


def record(args, codes: list[str]) -> None:
    if not math.isfinite(args.interval) or args.interval <= 0 or args.flush_polls < 1:
        raise ValueError("interval and flush-polls must be positive")
    if args.smoke_seconds is not None and (
        not math.isfinite(args.smoke_seconds) or args.smoke_seconds <= 0
    ):
        raise ValueError("smoke-seconds must be positive")
    import polars  # Check dependency before collecting anything.

    del polars
    source = open_sheet(args.workbook, codes)
    now = datetime.now(JST)
    mode = "smoke" if args.smoke_seconds is not None else "research"
    start = datetime.combine(now.date(), START, JST)
    end = datetime.combine(now.date(), END, JST)
    if mode == "research" and now >= end:
        raise RuntimeError(
            "Today's research window has ended; use --smoke-seconds for a connectivity test."
        )
    session_id = f"{now:%Y-%m-%d}_{PROVIDER}_{uuid.uuid4().hex[:10]}"
    dataset = "raw_rss_snapshot_smoke" if mode == "smoke" else "raw_rss_snapshot"
    directory = args.data_dir / dataset / f"trading_date={now.date()}" / f"session_id={session_id}"
    directory.mkdir(parents=True, exist_ok=False)
    state = {
        "session_id": session_id, "provider": PROVIDER, "schema_version": SCHEMA_VERSION,
        "mode": mode, "status": "RUNNING", "started_at": now.isoformat(),
        "planned_start": start.isoformat() if mode == "research" else None,
        "planned_end": end.isoformat() if mode == "research" else None,
        "late_start": mode == "research" and now > start + timedelta(seconds=args.interval),
        "codes": codes, "fields": FIELDS, "interval_seconds": args.interval,
        "polls": 0, "rows_persisted": 0, "missed_intervals": 0, "max_read_ms": 0.0,
    }
    write_manifest(directory, state)
    batch = []
    previous_receive_ns = None
    coverage = Coverage()
    error = None
    try:
        while mode == "research" and datetime.now(JST) < start:
            time.sleep(min(1.0, max(0.0, (start - datetime.now(JST)).total_seconds())))
        next_poll = time.monotonic()
        smoke_end = next_poll + (args.smoke_seconds or 0)
        while (datetime.now(JST) < end if mode == "research" else time.monotonic() < smoke_end):
            delay = next_poll - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            if (mode == "research" and datetime.now(JST) >= end) or (
                mode == "smoke" and time.monotonic() >= smoke_end
            ):
                break
            before = time.time_ns()
            matrix = source.Value2  # Single COM read for all symbols and fields.
            after = time.time_ns()
            monotonic_ns = time.monotonic_ns()
            if after < before or (previous_receive_ns is not None and before < previous_receive_ns):
                raise RuntimeError("Wall clock moved backward during collection")
            previous_receive_ns = after
            state["polls"] += 1
            rows = snapshot_rows(
                matrix, codes, session_id, state["polls"], before, after, mode, monotonic_ns
            )
            if any(row["trading_date"] != now.date().isoformat() for row in rows):
                raise RuntimeError("Session crossed a JST date boundary")
            batch.extend(rows)
            for row in rows:
                coverage.add(row)
            state["max_read_ms"] = max(state["max_read_ms"], (after - before) / 1e6)
            if state["polls"] % args.flush_polls == 0:
                write_part(directory / f"part-{batch[0]['snapshot_sequence']:06d}.parquet", batch)
                state["rows_persisted"] += len(batch)
                batch.clear()
                write_manifest(directory, state)
                LOG.info(
                    "polls=%d rows=%d missed=%d max_read_ms=%.1f",
                    state["polls"],
                    state["rows_persisted"],
                    state["missed_intervals"],
                    state["max_read_ms"],
                )
            next_poll += args.interval
            lag = time.monotonic() - next_poll
            if lag > 0:
                skipped = math.floor(lag / args.interval) + 1
                state["missed_intervals"] += skipped
                next_poll += skipped * args.interval
        state["status"] = "RECORDED" if state["polls"] and not state["late_start"] else "PARTIAL"
    except KeyboardInterrupt:
        state["status"] = "STOPPED"
    except Exception as exc:
        error = exc
        state["status"] = "FAILED"
        state["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        try:
            if batch:
                write_part(directory / f"part-{batch[0]['snapshot_sequence']:06d}.parquet", batch)
                state["rows_persisted"] += len(batch)
        except Exception as exc:
            state["status"] = "FAILED"
            state["flush_error"] = str(exc)
            error = error or exc
        state["ended_at"] = datetime.now(JST).isoformat()
        state["coverage"] = coverage.report()
        observed_codes = {
            c["security_code"] for c in state["coverage"] if c.get("dated_tse_snapshots", 0)
        }
        state["unobserved_codes"] = sorted(set(codes) - observed_codes)
        if state["status"] == "RECORDED" and state["unobserved_codes"]:
            state["status"] = "DEGRADED" if observed_codes else "NO_DATA"
        write_manifest(directory, state)
        LOG.info("%s: %s", state["status"], directory)
    if error:
        raise error
    if state["status"] != "RECORDED":
        raise RuntimeError(f"Session status {state['status']}; review session.json")


def inspect(directory: Path) -> None:
    import polars as pl

    parts = sorted(directory.glob("part-*.parquet"))
    if not parts:
        raise FileNotFoundError(f"No Parquet parts under {directory}")
    coverage = Coverage()
    for path in parts:
        for row in pl.read_parquet(path).iter_rows(named=True):
            coverage.add(row)
    print(json.dumps(coverage.report(), ensure_ascii=False, indent=2))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("prepare", "record"):
        command = commands.add_parser(name)
        command.add_argument("--codes", type=Path, required=True)
        command.add_argument("--workbook", type=Path, required=True)
    recorder = commands.choices["record"]
    recorder.add_argument("--data-dir", type=Path, default=Path("data"))
    recorder.add_argument("--interval", type=float, default=1.0)
    recorder.add_argument("--flush-polls", type=int, default=10)
    recorder.add_argument("--smoke-seconds", type=float)
    commands.add_parser("inspect").add_argument("--session-dir", type=Path, required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        if args.command == "inspect":
            inspect(args.session_dir)
        else:
            codes = load_codes(args.codes)
            if args.command == "prepare":
                prepare(args.workbook, codes)
            else:
                record(args, codes)
    except Exception as exc:
        LOG.error("%s: %s", type(exc).__name__, exc)
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
