#!/usr/bin/env python3
"""Remove duplicate market events for a given trading_date partition.

Canonical events are deduplicated across all columns.
Raw events are deduplicated across all columns except ``request_id``.

Defaults to dry-run (reports target files and duplicate counts without
modifying anything). Pass ``--apply`` to atomically rewrite files that
contain duplicates via a ``.tmp`` file (no backup files are created).
"""

from __future__ import annotations

import argparse
import contextlib
import sys
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import polars as pl

TABLE_EXCLUDED_COLUMNS: dict[str, tuple[str, ...]] = {
    "raw_market_event": ("request_id",),
    "canonical_market_event": (),
}


@dataclass(frozen=True, slots=True)
class FileDedupResult:
    table: str
    path: Path
    before_rows: int
    after_rows: int
    rewritten: bool

    @property
    def duplicate_rows(self) -> int:
        return self.before_rows - self.after_rows


@dataclass(frozen=True, slots=True)
class TableDedupSummary:
    table: str
    partition_dir: Path
    files: tuple[FileDedupResult, ...]

    @property
    def file_count(self) -> int:
        return len(self.files)

    @property
    def files_with_duplicates(self) -> int:
        return sum(1 for f in self.files if f.duplicate_rows > 0)

    @property
    def before_rows(self) -> int:
        return sum(f.before_rows for f in self.files)

    @property
    def after_rows(self) -> int:
        return sum(f.after_rows for f in self.files)

    @property
    def duplicate_rows(self) -> int:
        return self.before_rows - self.after_rows


def _atomic_write_parquet(df: pl.DataFrame, path: Path) -> None:
    temporary = path.with_suffix(".tmp")
    try:
        df.write_parquet(temporary, compression="zstd", statistics=True)
        temporary.replace(path)
    except BaseException:
        with contextlib.suppress(OSError):
            temporary.unlink(missing_ok=True)
        raise


def _dedup_session_files(
    table: str,
    paths: list[Path],
    excluded_columns: tuple[str, ...],
    *,
    apply: bool,
) -> list[FileDedupResult]:
    frames: list[pl.DataFrame] = []
    before_counts: list[int] = []
    original_columns: list[str] | None = None

    for file_idx, path in enumerate(paths):
        df = pl.read_parquet(path)
        if original_columns is None:
            original_columns = df.columns
            missing = [col for col in excluded_columns if col not in original_columns]
            if missing:
                raise ValueError(f"{path} is missing expected column(s): {missing}")
        elif df.columns != original_columns:
            raise ValueError(
                f"schema mismatch in {path}: expected columns {original_columns}, got {df.columns}"
            )
        before_counts.append(df.height)
        frames.append(df.with_columns(pl.lit(file_idx, dtype=pl.Int64).alias("__file_idx")))

    assert original_columns is not None
    key_columns = [col for col in original_columns if col not in excluded_columns]
    combined = pl.concat(frames, how="vertical") if len(frames) > 1 else frames[0]
    deduped = combined.unique(subset=key_columns, keep="first", maintain_order=True)

    after_counts = [0] * len(paths)
    count_rows = (
        deduped.group_by("__file_idx").len().to_dicts() if deduped.height > 0 else []
    )
    for row in count_rows:
        after_counts[int(row["__file_idx"])] = int(row["len"])

    results: list[FileDedupResult] = []
    for file_idx, path in enumerate(paths):
        before = before_counts[file_idx]
        after = after_counts[file_idx]
        rewritten = False
        if apply and after < before:
            file_df = deduped.filter(pl.col("__file_idx") == file_idx).select(original_columns)
            _atomic_write_parquet(file_df, path)
            rewritten = True
        results.append(
            FileDedupResult(
                table=table,
                path=path,
                before_rows=before,
                after_rows=after,
                rewritten=rewritten,
            )
        )
    return results


def dedup_table_partition(
    data_dir: Path,
    trading_date: str,
    table: str,
    *,
    apply: bool = False,
) -> TableDedupSummary:
    if table not in TABLE_EXCLUDED_COLUMNS:
        raise ValueError(f"unsupported table: {table}")

    partition_dir = data_dir / table / f"trading_date={trading_date}"
    if not partition_dir.exists():
        return TableDedupSummary(table=table, partition_dir=partition_dir, files=())

    parquet_files = sorted(partition_dir.rglob("*.parquet"))
    if not parquet_files:
        return TableDedupSummary(table=table, partition_dir=partition_dir, files=())

    grouped: dict[Path, list[Path]] = {}
    for path in parquet_files:
        grouped.setdefault(path.parent, []).append(path)

    excluded = TABLE_EXCLUDED_COLUMNS[table]
    results: list[FileDedupResult] = []
    for session_dir in sorted(grouped):
        results.extend(
            _dedup_session_files(table, grouped[session_dir], excluded, apply=apply)
        )

    return TableDedupSummary(table=table, partition_dir=partition_dir, files=tuple(results))


def dedup_events(
    data_dir: Path,
    trading_date: str,
    *,
    apply: bool = False,
) -> list[TableDedupSummary]:
    if not data_dir.is_dir():
        raise FileNotFoundError(f"data directory does not exist: {data_dir}")
    date.fromisoformat(trading_date)

    return [
        dedup_table_partition(data_dir, trading_date, table, apply=apply)
        for table in TABLE_EXCLUDED_COLUMNS
    ]


def _format_report(summaries: list[TableDedupSummary], *, apply: bool) -> str:
    mode = "APPLY" if apply else "DRY-RUN"
    lines: list[str] = [f"Mode: {mode}"]
    total_files = 0
    total_dup_files = 0
    total_dups = 0

    for summary in summaries:
        excluded = TABLE_EXCLUDED_COLUMNS[summary.table]
        key_desc = "all columns" if not excluded else f"all columns except {', '.join(excluded)}"
        lines.append(
            f"[{summary.table}] dir={summary.partition_dir} (key: {key_desc})"
        )
        if summary.file_count == 0:
            lines.append("  files=0 (no parquet files found)")
            continue
        lines.append(
            f"  files={summary.file_count}, files_with_duplicates={summary.files_with_duplicates}, "
            f"rows_before={summary.before_rows}, rows_after={summary.after_rows}, "
            f"duplicates={summary.duplicate_rows}"
        )
        for file_result in summary.files:
            if file_result.duplicate_rows > 0:
                action = "rewritten" if file_result.rewritten else "would rewrite"
                lines.append(
                    f"    - {file_result.path}: "
                    f"before={file_result.before_rows}, after={file_result.after_rows}, "
                    f"duplicates={file_result.duplicate_rows} ({action})"
                )
        total_files += summary.file_count
        total_dup_files += summary.files_with_duplicates
        total_dups += summary.duplicate_rows

    lines.append(
        f"Total: files={total_files}, files_with_duplicates={total_dup_files}, "
        f"duplicates={total_dups}"
    )
    if not apply and total_dups > 0:
        lines.append("Dry-run only: no files were modified. Re-run with --apply to rewrite files.")
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Deduplicate raw_market_event (excluding request_id) and "
            "canonical_market_event (all columns) for a trading_date partition."
        )
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        required=True,
        help="Path to the recorder data directory (containing raw_market_event/ etc.)",
    )
    parser.add_argument(
        "--date",
        required=True,
        help="trading_date partition to process (YYYY-MM-DD)",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Atomically rewrite affected parquet files via .tmp (no backup created)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        summaries = dedup_events(args.data_dir, args.date, apply=args.apply)
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(_format_report(summaries, apply=args.apply))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
