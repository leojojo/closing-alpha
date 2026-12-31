import json
import subprocess
import sys
import unittest
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from closing_alpha.storage import RAW_EVENT_SCHEMA
from scripts.ibkr_proxy import JST, NS, Event, analyze

DAY = date(2026, 12, 25)
EXPECTED_LABELS = [
    "152500",
    "152600",
    "152700",
    "152800",
    "152900",
    "152930",
    "preclose",
]


def ts(hms):
    return int(datetime.fromisoformat(f"{DAY}T{hms}").replace(tzinfo=JST).timestamp()) * NS


def tick(hms, kind, tick_type, value):
    key = {"tickPrice": "price", "tickSize": "size", "tickString": "value"}[kind]
    return Event(ts(hms), kind, {"tick_type": tick_type, key: value})


def initial_quote(hms="15:24:50"):
    return [tick(hms, "tickPrice", 1, 99), tick(hms, "tickSize", 0, 100),
            tick(hms, "tickPrice", 2, 101), tick(hms, "tickSize", 3, 100),
            tick(hms, "tickPrice", 4, 100)]


class ProxyTests(unittest.TestCase):
    def test_cutoff_and_imbalance_shift(self):
        features, health = analyze(initial_quote() + [
            tick("15:25:00", "tickSize", 0, 300),
            tick("15:30:00", "tickSize", 0, 900),
            tick("15:30:00", "tickPrice", 4, 110),
        ], DAY)
        self.assertEqual(len(features), 7)
        self.assertEqual([row["snapshot_time"] for row in features], EXPECTED_LABELS)
        self.assertEqual(features[0]["quote_imbalance"], 0)
        self.assertAlmostEqual(features[1]["quote_imbalance_shift"], 0.5)
        self.assertAlmostEqual(features[-1]["quote_imbalance"], 0.5)
        self.assertEqual(features[-1]["preclose_price"], 100)
        self.assertEqual(health[1]["quote_changes"], 1)

    def test_changed_price_does_not_inherit_old_size(self):
        features, _ = analyze(initial_quote() + [tick("15:25:10", "tickPrice", 1, 102)], DAY)
        self.assertIsNone(features[1]["quote_imbalance"])
        self.assertIsNone(features[1]["spread_bps"])

    def test_crossed_quote_kept_but_not_executable_spread(self):
        features, _ = analyze(
            initial_quote()
            + [tick("15:25:10", "tickPrice", 1, 102), tick("15:25:10", "tickSize", 0, 300)],
            DAY,
        )
        self.assertLess(features[1]["raw_quote_gap_bps"], 0)
        self.assertIsNone(features[1]["spread_bps"])
        self.assertIsNone(features[1]["midprice_dislocation_bps"])
        self.assertEqual(features[1]["quote_imbalance"], 0.5)

    def test_flow_and_close_volume(self):
        source = ts("15:24:52") // 1_000_000
        baseline = f"100;5;{source - 1000};1000;100;true"
        trade = f"101;10;{source};1010;100;true"
        features, health = analyze(initial_quote() + [
            tick("15:24:51", "tickString", 48, baseline),
            tick("15:24:52", "tickString", 48, trade),
            tick("15:24:53", "tickString", 48, trade),
            tick("15:24:54", "tickSize", 0, 150),
            tick("15:24:59", "tickSize", 8, 10000),
            tick("15:30:00", "tickSize", 8, 12500),
        ], DAY)
        self.assertEqual(features[0]["signed_trade_flow"], 1)
        self.assertEqual(features[0]["rt_reported_volume"], 10)
        self.assertEqual(features[0]["ofi_raw"], 50)
        self.assertEqual(health[0]["rtvolume_nonadvancing"], 1)
        self.assertEqual(health[2]["observed_close_volume_delta"], 2500)

    def test_no_observations_stay_null(self):
        features, _ = analyze([], DAY)
        self.assertIsNone(features[-1]["quote_imbalance"])
        self.assertIsNone(features[-1]["signed_trade_flow"])
        self.assertIsNone(features[-1]["ofi_raw"])

    def test_future_quote_not_used_for_trade_classification(self):
        source = ts("15:24:49") // 1_000_000
        features, _ = analyze(initial_quote() + [
            tick("15:24:51", "tickString", 48, f"100;5;{source};1000;100;true"),
            tick("15:24:52", "tickString", 48, f"101;10;{source};1010;100;true"),
        ], DAY)
        self.assertIsNone(features[0]["signed_trade_flow"])

    def test_cli_end_to_end_with_repo_raw_schema(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            session_id = "2026-12-25_IBKR_synth"
            part_dir = (
                data_dir
                / "raw_market_event"
                / f"trading_date={DAY.isoformat()}"
                / f"session_id={session_id}"
            )
            part_dir.mkdir(parents=True)

            source_ms = ts("15:24:52") // 1_000_000
            raw_events = [
                (
                    "TSEJ:7203", "tickPrice", "TICK_PRICE_1",
                    {"tick_type": 1, "price": 99.0}, "15:24:50",
                ),
                (
                    "TSEJ:7203", "tickSize", "TICK_SIZE_0",
                    {"tick_type": 0, "size": 100.0}, "15:24:50",
                ),
                (
                    "TSEJ:7203", "tickPrice", "TICK_PRICE_2",
                    {"tick_type": 2, "price": 101.0}, "15:24:50",
                ),
                (
                    "TSEJ:7203", "tickSize", "TICK_SIZE_3",
                    {"tick_type": 3, "size": 100.0}, "15:24:50",
                ),
                (
                    "TSEJ:7203", "tickPrice", "TICK_PRICE_4",
                    {"tick_type": 4, "price": 100.0}, "15:24:50",
                ),
                (
                    "TSEJ:7203", "tickString", "TICK_STRING_48",
                    {"tick_type": 48, "value": f"100;5;{source_ms - 1000};1000;100;true"},
                    "15:24:51",
                ),
                (
                    "TSEJ:7203", "tickString", "TICK_STRING_48",
                    {"tick_type": 48, "value": f"101;10;{source_ms};1010;100;true"},
                    "15:24:52",
                ),
                (
                    "TSEJ:7203", "tickSize", "TICK_SIZE_0",
                    {"tick_type": 0, "size": 300.0}, "15:25:00",
                ),
                (
                    "TSEJ:7203", "tickSize", "TICK_SIZE_8",
                    {"tick_type": 8, "size": 12500.0}, "15:30:00",
                ),
                (
                    "TSEJ:8306", "tickPrice", "TICK_PRICE_1",
                    {"tick_type": 1, "price": 200.0}, "15:24:55",
                ),
                (
                    "TSEJ:8306", "tickSize", "TICK_SIZE_0",
                    {"tick_type": 0, "size": 400.0}, "15:24:55",
                ),
                (
                    "TSEJ:8306", "tickPrice", "TICK_PRICE_2",
                    {"tick_type": 2, "price": 201.0}, "15:24:55",
                ),
                (
                    "TSEJ:8306", "tickSize", "TICK_SIZE_3",
                    {"tick_type": 3, "size": 200.0}, "15:24:55",
                ),
            ]
            rows = [
                {
                    "session_id": session_id,
                    "provider": "IBKR",
                    "instrument_id": inst,
                    "request_id": 10000 if inst == "TSEJ:7203" else 10001,
                    "callback_name": cb,
                    "event_type": ev_type,
                    "schema_version": 1,
                    "source_timestamp_ns": None,
                    "receive_timestamp_ns": ts(hms),
                    "receive_monotonic_ns": idx + 1,
                    "payload_json": json.dumps(payload),
                }
                for idx, (inst, cb, ev_type, payload, hms) in enumerate(raw_events)
            ]
            pl.DataFrame(rows, schema=RAW_EVENT_SCHEMA).write_parquet(
                part_dir / "part-000001.parquet"
            )

            script = Path(__file__).resolve().parents[1] / "scripts" / "ibkr_proxy.py"
            proc = subprocess.run(
                [sys.executable, str(script), "--data-dir", "data", "--date", DAY.isoformat()],
                cwd=root,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)

            out_dir = data_dir / "ibkr_proxy" / f"trading_date={DAY.isoformat()}"
            features_path = out_dir / "features.parquet"
            diagnostics_path = out_dir / "diagnostics.parquet"
            self.assertTrue(features_path.exists())
            self.assertTrue(diagnostics_path.exists())

            features = pl.read_parquet(features_path)
            diagnostics = pl.read_parquet(diagnostics_path)
            self.assertEqual(features.height, 14)
            self.assertEqual(diagnostics.height, 6)
            for inst in ("TSEJ:7203", "TSEJ:8306"):
                inst_rows = features.filter(pl.col("instrument_id") == inst)
                self.assertEqual(inst_rows["snapshot_time"].to_list(), EXPECTED_LABELS)
            toyota_preclose = features.filter(
                (pl.col("instrument_id") == "TSEJ:7203")
                & (pl.col("snapshot_time") == "preclose")
            ).to_dicts()[0]
            self.assertAlmostEqual(toyota_preclose["quote_imbalance"], 0.5)
            self.assertAlmostEqual(toyota_preclose["quote_imbalance_shift"], 0.5)
            self.assertAlmostEqual(toyota_preclose["signed_trade_flow"], 1.0)


if __name__ == "__main__":
    unittest.main()
