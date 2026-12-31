import json
import sys
import unittest
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import rakuten_rss as rss


def timestamp(hour=15, minute=25, second=10):
    return int(datetime(2026, 12, 30, hour, minute, second, tzinfo=rss.JST).timestamp()) * 10**9


def fixture_matrix(code="7203", **values):
    fields = {"market_date": "2026/12/30", "market_code": "T", "price_flag": "P", **values}
    return ((f"{code}.T", *(fields.get(k) for k in rss.FIELDS)),)


def fixture_row(sequence=1, when=None, **values):
    when = timestamp() if when is None else when
    return rss.snapshot_rows(
        fixture_matrix(**values),
        ["7203"],
        "fixture",
        sequence,
        when - 1000,
        when,
        "research",
        sequence,
    )[0]


class SnapshotTests(unittest.TestCase):
    def test_exact_formula_fields_and_ten_levels(self):
        self.assertEqual(rss.FIELDS["ask_price_1"], "最良売気配値1")
        self.assertEqual(rss.FIELDS["bid_size_10"], "最良買気配数量10")
        self.assertEqual(len(rss.BOARD_FIELDS), 40)
        self.assertEqual(len(rss.HEADERS), len(set(rss.HEADERS)))

    def test_preserves_raw_null_zero_and_error_values(self):
        row = fixture_row(
            market_buy_size=0,
            market_sell_size=None,
            over_size=-2146826246,
            under_size="-",
        )
        payload = json.loads(row["payload_json"])
        self.assertEqual(payload["買成行数量"], 0)
        self.assertIsNone(payload["売成行数量"])
        self.assertEqual(payload["OVER気配数量"], -2146826246)
        self.assertEqual(payload["UNDER気配数量"], "-")
        self.assertEqual(row["receive_timestamp_ns"], timestamp())
        self.assertEqual(row["receive_monotonic_ns"], 1)
        self.assertLess(row["read_started_ns"], row["receive_timestamp_ns"])

    def test_rejects_reordered_symbols(self):
        with self.assertRaises(ValueError):
            rss.snapshot_rows(
                fixture_matrix(code="8306"), ["7203"], "fixture", 1, 0, timestamp(), "research", 1
            )

    def test_coverage_missing_vs_zero(self):
        coverage = rss.Coverage()
        coverage.add(fixture_row(market_buy_size=0, market_sell_size=None, over_size=-2146826246))
        result = coverage.report()[0]
        self.assertEqual(result["flag_p"], 1)
        self.assertEqual(result["market_buy_size_numeric"], 1)
        self.assertEqual(result.get("market_buy_size_nonzero", 0), 0)
        self.assertEqual(result.get("market_sell_size_numeric", 0), 0)
        self.assertEqual(result.get("over_size_numeric", 0), 0)

    def test_unchanged_board_is_not_an_update(self):
        coverage = rss.Coverage()
        fields = dict(bid_price_1=1000, ask_price_1=1001, bid_size_1=100, ask_size_1=200)
        coverage.add(fixture_row(**fields))
        coverage.add(fixture_row(sequence=2, **fields))
        coverage.add(fixture_row(sequence=3, **{**fields, "ask_size_1": 500}))
        report = coverage.report()[0]
        self.assertEqual(report["snapshots"], 3)
        self.assertEqual(report["board_changes_observed"], 1)

    def test_stale_date_and_wrong_market_not_counted_as_valid(self):
        coverage = rss.Coverage()
        coverage.add(fixture_row(market_date="2026/12/29", market_buy_size=123))
        coverage.add(fixture_row(sequence=2, market_code="JNX", market_buy_size=123))
        result = coverage.report()[0]
        self.assertEqual(result["date_missing_or_mismatch"], 1)
        self.assertEqual(result["market_code_missing_or_mismatch"], 1)
        self.assertEqual(result.get("dated_tse_snapshots", 0), 0)
        self.assertEqual(result.get("market_buy_size_numeric", 0), 0)

    def test_phase_boundaries(self):
        self.assertEqual(rss.phase_of(timestamp(15, 24, 59)), "continuous")
        self.assertEqual(rss.phase_of(timestamp(15, 25, 0)), "preclosing")
        self.assertEqual(rss.phase_of(timestamp(15, 30, 0)), "postclose")
        self.assertEqual(rss.phase_of(timestamp(15, 31, 0)), "outside")

    def test_excel_date_serial(self):
        serial = (date(2026, 12, 30)-date(1899, 12, 30)).days
        self.assertEqual(rss.vendor_date(float(serial)), "2026-12-30")
        self.assertIsNone(rss.vendor_date(-2146826246))
        self.assertIsNone(rss.vendor_date("#VALUE!"))

    def test_codes_are_strings_and_duplicate_rejected(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp)/"codes.csv"
            path.write_text("security_code\n130A\n7203.T\n", encoding="utf-8")
            self.assertEqual(rss.load_codes(path), ["130A", "7203"])
            path.write_text("7203\n7203.T\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                rss.load_codes(path)

    def test_parquet_roundtrip(self):
        try:
            import polars as pl
        except ImportError:
            self.skipTest("Polars unavailable")
        with TemporaryDirectory() as tmp:
            path = Path(tmp)/"part-000001.parquet"
            row = fixture_row(market_buy_size=0)
            rss.write_part(path, [row])
            self.assertEqual(pl.read_parquet(path).to_dicts(), [row])
            self.assertFalse(path.with_suffix(".tmp").exists())


if __name__ == "__main__":
    unittest.main()
