from __future__ import annotations

import importlib.util
import json
import math
import sys
from datetime import UTC, date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

pl = pytest.importorskip("polars")
duckdb = pytest.importorskip("duckdb")

from closing_alpha.storage import CANONICAL_EVENT_SCHEMA  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPT_PATH = REPO_ROOT / "scripts" / "compute_features.py"
VIEWS_SQL_PATH = REPO_ROOT / "scripts" / "views.sql"
JST = ZoneInfo("Asia/Tokyo")
_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=UTC)


def _load_script_module():
    spec = importlib.util.spec_from_file_location("compute_features", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


compute_mod = _load_script_module()


def _jst_ns(d: str, hour: int, minute: int, second: int, nsec: int = 0) -> int:
    td = date.fromisoformat(d)
    dt_utc = datetime(td.year, td.month, td.day, hour, minute, second, tzinfo=JST).astimezone(UTC)
    delta = dt_utc - _EPOCH_UTC
    return (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1_000 + nsec


def _event(
    *,
    instrument_id: str,
    event_type: str,
    recv_ns: int,
    mono_ns: int = 0,
    session_id: str = "sess-1",
    source_ns: int | None = None,
    last_price: float | None = None,
    last_size: float | None = None,
    cumulative_volume: float | None = None,
    bid_price: float | None = None,
    bid_size: float | None = None,
    ask_price: float | None = None,
    ask_size: float | None = None,
    auction_price: float | None = None,
    auction_volume: float | None = None,
    auction_imbalance: float | None = None,
    regulatory_imbalance: float | None = None,
    rt_vwap: float | None = None,
) -> dict:
    return {
        "session_id": session_id,
        "instrument_id": instrument_id,
        "event_type": event_type,
        "source_timestamp_ns": source_ns,
        "receive_timestamp_ns": recv_ns,
        "receive_monotonic_ns": mono_ns or recv_ns,
        "last_price": last_price,
        "last_size": last_size,
        "cumulative_volume": cumulative_volume,
        "bid_price": bid_price,
        "bid_size": bid_size,
        "ask_price": ask_price,
        "ask_size": ask_size,
        "auction_price": auction_price,
        "auction_volume": auction_volume,
        "auction_imbalance": auction_imbalance,
        "regulatory_imbalance": regulatory_imbalance,
        "rt_vwap": rt_vwap,
        "event_timestamp_ns": source_ns if source_ns is not None else recv_ns,
        "timestamp_basis": "source" if source_ns is not None else "receive",
    }


def _write_canonical(
    data_dir: Path,
    trading_date: str,
    rows: list[dict],
    session_id: str = "sess-1",
    part: str = "part-000001.parquet",
) -> Path:
    path = (
        data_dir
        / "canonical_market_event"
        / f"trading_date={trading_date}"
        / f"session_id={session_id}"
        / part
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows, schema=CANONICAL_EVENT_SCHEMA).write_parquet(path, compression="zstd")
    return path


def _write_session_json(
    data_dir: Path,
    trading_date: str,
    session_id: str = "sess-1",
    *,
    disconnect_count: int = 0,
    reconnect_count: int = 0,
    raw_events_written: int | None = None,
) -> Path:
    path = data_dir / "sessions" / session_id / "session.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    metadata: dict = {}
    if raw_events_written is not None:
        metadata["persistence"] = {"raw_events_written": raw_events_written}
    payload = {
        "session_id": session_id,
        "provider": "IBKR",
        "started_at": f"{trading_date}T15:15:00+09:00",
        "ended_at": f"{trading_date}T15:31:00+09:00",
        "status": "COMPLETED",
        "disconnect_count": disconnect_count,
        "reconnect_count": reconnect_count,
        "last_error": None,
        "metadata": metadata,
    }
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return path


def test_asof_locf_boundaries_and_feature_definitions(tmp_path: Path) -> None:
    d = "2026-12-25"
    _write_session_json(tmp_path, d, disconnect_count=1, reconnect_count=1, raw_events_written=20)
    rows = [
        # Pre-15:25 baseline state (received <= 15:25:00.000000000)
        _event(
            instrument_id="TSEJ:7203",
            event_type="LAST_PRICE",
            recv_ns=_jst_ns(d, 15, 24, 59),
            last_price=1000.0,
        ),
        _event(
            instrument_id="TSEJ:7203",
            event_type="BID_PRICE",
            recv_ns=_jst_ns(d, 15, 24, 59, 100),
            bid_price=999.0,
        ),
        _event(
            instrument_id="TSEJ:7203",
            event_type="ASK_PRICE",
            recv_ns=_jst_ns(d, 15, 24, 59, 200),
            ask_price=1001.0,
        ),
        _event(
            instrument_id="TSEJ:7203",
            event_type="VOLUME",
            recv_ns=_jst_ns(d, 15, 24, 59, 300),
            cumulative_volume=5000.0,
        ),
        # Exact 15:25:00.000000000 MUST be included in snapshot 152500
        _event(
            instrument_id="TSEJ:7203",
            event_type="AUCTION_PRICE",
            recv_ns=_jst_ns(d, 15, 25, 0, 0),
            auction_price=1002.0,
        ),
        _event(
            instrument_id="TSEJ:7203",
            event_type="AUCTION_VOLUME",
            recv_ns=_jst_ns(d, 15, 25, 0, 0),
            mono_ns=_jst_ns(d, 15, 25, 0, 1),
            auction_volume=100.0,
        ),
        _event(
            instrument_id="TSEJ:7203",
            event_type="AUCTION_IMBALANCE",
            recv_ns=_jst_ns(d, 15, 25, 0, 0),
            mono_ns=_jst_ns(d, 15, 25, 0, 2),
            auction_imbalance=20.0,
        ),
        # 15:25:00.000000001 MUST NOT leak into 152500; appears in 152600
        _event(
            instrument_id="TSEJ:7203",
            event_type="AUCTION_PRICE",
            recv_ns=_jst_ns(d, 15, 25, 0, 1),
            auction_price=1005.0,
        ),
        # Update at 15:27:00
        _event(
            instrument_id="TSEJ:7203",
            event_type="AUCTION_IMBALANCE",
            recv_ns=_jst_ns(d, 15, 26, 30),
            auction_imbalance=-10.0,
        ),
        _event(
            instrument_id="TSEJ:7203",
            event_type="AUCTION_VOLUME",
            recv_ns=_jst_ns(d, 15, 26, 45),
            auction_volume=200.0,
        ),
        # 15:29:59.999999999 MUST be included in preclose
        _event(
            instrument_id="TSEJ:7203",
            event_type="AUCTION_IMBALANCE",
            recv_ns=_jst_ns(d, 15, 29, 59, 999_999_999),
            auction_imbalance=50.0,
        ),
        # Exact 15:30:00.000000000 MUST be EXCLUDED from preclose (strict <)
        _event(
            instrument_id="TSEJ:7203",
            event_type="AUCTION_PRICE",
            recv_ns=_jst_ns(d, 15, 30, 0, 0),
            auction_price=9999.0,
        ),
        _event(
            instrument_id="TSEJ:7203",
            event_type="AUCTION_IMBALANCE",
            recv_ns=_jst_ns(d, 15, 30, 0, 0),
            mono_ns=_jst_ns(d, 15, 30, 0, 1),
            auction_imbalance=99999.0,
        ),
        # Actual closing auction print after 15:30:00
        _event(
            instrument_id="TSEJ:7203",
            event_type="RT_VOLUME",
            recv_ns=_jst_ns(d, 15, 30, 0, 50_000_000),
            source_ns=_jst_ns(d, 15, 30, 0, 10_000_000),
            last_price=1010.0,
            last_size=300.0,
            cumulative_volume=5300.0,
            rt_vwap=1002.5,
        ),
    ]
    _write_canonical(tmp_path, d, rows)

    exit_code = compute_mod.main(["--data-dir", str(tmp_path), "--date", d])
    assert exit_code == 0

    feat_path = tmp_path / "features" / "feature_version=v0" / f"trading_date={d}"
    lab_path = tmp_path / "labels" / f"trading_date={d}"
    report_path = tmp_path / "reports" / f"{d}.md"
    assert report_path.is_file()

    features = pl.read_parquet(feat_path / "part-000001.parquet")
    labels = pl.read_parquet(lab_path / "part-000001.parquet")

    assert features.height == 7
    assert labels.height == 7
    assert features["feature_version"].to_list() == ["v0"] * 7
    assert features["snapshot"].to_list() == [
        "152500",
        "152600",
        "152700",
        "152800",
        "152900",
        "152930",
        "preclose",
    ]

    by_snap = {r["snapshot"]: r for r in features.to_dicts()}
    lab_by_snap = {r["snapshot"]: r for r in labels.to_dicts()}

    # 152500 boundary check (exact 15:25:00 included, +1ns excluded)
    s25 = by_snap["152500"]
    assert s25["auction_price"] == 1002.0
    assert s25["auction_volume"] == 100.0
    assert s25["auction_imbalance"] == 20.0
    assert s25["auction_imbalance_abs"] == 20.0
    assert s25["auction_imbalance_ratio"] == pytest.approx(0.2)
    assert s25["auction_imbalance_delta_prev"] is None
    assert s25["auction_imbalance_delta_from_1525"] == 0.0
    assert s25["auction_price_change_from_1525_bp"] == 0.0
    assert s25["auction_price_vs_last_bp"] == pytest.approx((1002.0 / 1000.0 - 1.0) * 10_000.0)
    assert s25["auction_volume_log"] == pytest.approx(math.log(100.0))
    assert s25["auction_volume_ratio_from_1525"] == pytest.approx(1.0)
    assert s25["bid_ask_spread_bp"] == pytest.approx((1001.0 - 999.0) / 1000.0 * 10_000.0)
    assert s25["seconds_to_close"] == 300.0

    # 152600 sees +1ns event
    s26 = by_snap["152600"]
    assert s26["auction_price"] == 1005.0
    assert s26["auction_price_change_from_1525_bp"] == pytest.approx(
        (1005.0 / 1002.0 - 1.0) * 10_000.0
    )
    assert s26["auction_imbalance"] == 20.0  # LOCF
    assert s26["auction_imbalance_delta_prev"] == 0.0
    assert s26["seconds_to_close"] == 240.0

    # 152700 reflects imbalance and volume updates
    s27 = by_snap["152700"]
    assert s27["auction_imbalance"] == -10.0
    assert s27["auction_imbalance_abs"] == 10.0
    assert s27["auction_imbalance_ratio"] == pytest.approx(-10.0 / 200.0)
    assert s27["auction_imbalance_delta_prev"] == -30.0
    assert s27["auction_imbalance_delta_from_1525"] == -30.0
    assert s27["auction_volume_ratio_from_1525"] == pytest.approx(2.0)

    # preclose includes 15:29:59.999999999 and STRICTLY excludes 15:30:00.000000000
    pre = by_snap["preclose"]
    assert pre["auction_imbalance"] == 50.0
    assert pre["auction_price"] == 1005.0
    assert pre["last_price"] == 1000.0
    assert pre["auction_imbalance_delta_from_1525"] == 30.0
    assert pre["seconds_to_close"] == 0.0

    # Labels check (spec C + D)
    l25 = lab_by_snap["152500"]
    assert l25["close_price"] == 1010.0
    assert l25["last_price_1525"] == 1000.0
    assert l25["auction_executed"] is True
    assert l25["auction_execution_price"] == 1010.0
    assert l25["auction_execution_basis"] == "rt_trade_ts_and_volume"
    assert l25["closing_return_bp"] == pytest.approx((1010.0 / 1000.0 - 1.0) * 10_000.0)
    assert l25["auction_return_bp"] == pytest.approx((1010.0 / 1002.0 - 1.0) * 10_000.0)

    lpre = lab_by_snap["preclose"]
    assert lpre["auction_return_bp"] == pytest.approx((1010.0 / 1005.0 - 1.0) * 10_000.0)

    # Report content checks
    report = report_path.read_text(encoding="utf-8")
    assert "# Daily Report: 2026-12-25" in report
    assert "disconnect_count_total: 1" in report
    assert "raw_events: 20" in report
    assert "Imbalance Sign vs `auction_return_bp` Sign Agreement" in report
    assert "`152500` | 100.0%" in report
    assert "`152700` | 0.0%" in report


def test_null_propagation_without_substitution(tmp_path: Path) -> None:
    d = "2026-12-25"
    _write_session_json(tmp_path, d)
    # Missing auction_price at 152500; arrives at 152600; missing last_price at 152500.
    rows = [
        _event(
            instrument_id="TSEJ:8306",
            event_type="BID_PRICE",
            recv_ns=_jst_ns(d, 15, 24, 50),
            bid_price=1500.0,
        ),
        _event(
            instrument_id="TSEJ:8306",
            event_type="AUCTION_PRICE",
            recv_ns=_jst_ns(d, 15, 25, 30),
            auction_price=1510.0,
        ),
        _event(
            instrument_id="TSEJ:8306",
            event_type="AUCTION_VOLUME",
            recv_ns=_jst_ns(d, 15, 25, 30),
            mono_ns=_jst_ns(d, 15, 25, 30, 1),
            auction_volume=0.0,
        ),
        _event(
            instrument_id="TSEJ:8306",
            event_type="AUCTION_IMBALANCE",
            recv_ns=_jst_ns(d, 15, 25, 30),
            mono_ns=_jst_ns(d, 15, 25, 30, 2),
            auction_imbalance=100.0,
        ),
        _event(
            instrument_id="TSEJ:8306",
            event_type="LAST_PRICE",
            recv_ns=_jst_ns(d, 15, 30, 1),
            last_price=1520.0,
        ),
    ]
    _write_canonical(tmp_path, d, rows)

    assert compute_mod.main(["--data-dir", str(tmp_path), "--date", d]) == 0
    features = pl.read_parquet(
        tmp_path / "features" / "feature_version=v0" / f"trading_date={d}" / "part-000001.parquet"
    )
    labels = pl.read_parquet(tmp_path / "labels" / f"trading_date={d}" / "part-000001.parquet")
    f_by_snap = {r["snapshot"]: r for r in features.to_dicts()}
    l_by_snap = {r["snapshot"]: r for r in labels.to_dicts()}

    # At 152500: auction_price, last_price, ask_price all null -> derived features null
    assert f_by_snap["152500"]["auction_price"] is None
    assert f_by_snap["152500"]["auction_price_change_from_1525_bp"] is None
    assert f_by_snap["152500"]["auction_price_vs_last_bp"] is None
    assert f_by_snap["152500"]["bid_ask_spread_bp"] is None
    assert l_by_snap["152500"]["auction_return_bp"] is None
    assert l_by_snap["152500"]["closing_return_bp"] is None

    # At 152600: auction_price arrived, but base 1525 auction_price and last_price are null
    # -> change_from_1525 and vs_last remain null, while auction_return_bp IS computed.
    assert f_by_snap["152600"]["auction_price"] == 1510.0
    assert f_by_snap["152600"]["auction_price_change_from_1525_bp"] is None
    assert f_by_snap["152600"]["auction_price_vs_last_bp"] is None
    assert f_by_snap["152600"]["auction_volume_log"] is None  # log(0) -> null
    assert f_by_snap["152600"]["auction_imbalance_ratio"] is None  # /0 -> null
    assert l_by_snap["152600"]["auction_return_bp"] == pytest.approx(
        (1520.0 / 1510.0 - 1.0) * 10_000.0
    )
    assert l_by_snap["152600"]["closing_return_bp"] is None


def test_auction_execution_determination_cases(tmp_path: Path) -> None:
    d = "2026-12-25"
    _write_session_json(tmp_path, d)
    rows = [
        # 1) Executed at UNCHANGED price via volume increase + RT trade timestamp
        _event(
            instrument_id="INST:SAME_PRICE_EXEC",
            event_type="LAST_PRICE",
            recv_ns=_jst_ns(d, 15, 24, 0),
            last_price=500.0,
        ),
        _event(
            instrument_id="INST:SAME_PRICE_EXEC",
            event_type="VOLUME",
            recv_ns=_jst_ns(d, 15, 24, 0),
            mono_ns=_jst_ns(d, 15, 24, 0, 1),
            cumulative_volume=1000.0,
        ),
        _event(
            instrument_id="INST:SAME_PRICE_EXEC",
            event_type="RT_VOLUME",
            recv_ns=_jst_ns(d, 15, 30, 0, 500),
            source_ns=_jst_ns(d, 15, 30, 0, 100),
            last_price=500.0,
            last_size=200.0,
            cumulative_volume=1200.0,
        ),
        # 2) Executed via VOLUME tick increase only (no RT_VOLUME, no post-close LAST_PRICE)
        _event(
            instrument_id="INST:VOL_ONLY_EXEC",
            event_type="LAST_PRICE",
            recv_ns=_jst_ns(d, 15, 24, 0),
            last_price=800.0,
        ),
        _event(
            instrument_id="INST:VOL_ONLY_EXEC",
            event_type="VOLUME",
            recv_ns=_jst_ns(d, 15, 24, 0),
            mono_ns=_jst_ns(d, 15, 24, 0, 1),
            cumulative_volume=1000.0,
        ),
        _event(
            instrument_id="INST:VOL_ONLY_EXEC",
            event_type="VOLUME",
            recv_ns=_jst_ns(d, 15, 30, 1),
            cumulative_volume=1500.0,
        ),
        # 3) Not executed: pre-close volume baseline exists, post-close volume flat, no RT trade
        _event(
            instrument_id="INST:FLAT_VOL",
            event_type="LAST_PRICE",
            recv_ns=_jst_ns(d, 15, 24, 0),
            last_price=600.0,
        ),
        _event(
            instrument_id="INST:FLAT_VOL",
            event_type="VOLUME",
            recv_ns=_jst_ns(d, 15, 24, 0),
            mono_ns=_jst_ns(d, 15, 24, 0, 1),
            cumulative_volume=2000.0,
        ),
        _event(
            instrument_id="INST:FLAT_VOL",
            event_type="VOLUME",
            recv_ns=_jst_ns(d, 15, 30, 2),
            cumulative_volume=2000.0,
        ),
        # 4) Undetermined: no pre-close cumulative_volume baseline and no post-close RT trade
        _event(
            instrument_id="INST:NO_BASELINE",
            event_type="LAST_PRICE",
            recv_ns=_jst_ns(d, 15, 24, 0),
            last_price=700.0,
        ),
        _event(
            instrument_id="INST:NO_BASELINE",
            event_type="VOLUME",
            recv_ns=_jst_ns(d, 15, 30, 2),
            cumulative_volume=3000.0,
        ),
        # 5) Undetermined: late-arriving pre-close RT_VOLUME only (source_ts < 15:30:00)
        _event(
            instrument_id="INST:LATE_PRECLOSE_RT",
            event_type="VOLUME",
            recv_ns=_jst_ns(d, 15, 24, 0),
            cumulative_volume=100.0,
        ),
        _event(
            instrument_id="INST:LATE_PRECLOSE_RT",
            event_type="RT_VOLUME",
            recv_ns=_jst_ns(d, 15, 30, 0, 200),
            source_ns=_jst_ns(d, 15, 29, 59, 900_000_000),
            last_price=400.0,
            last_size=10.0,
            cumulative_volume=110.0,
        ),
    ]
    _write_canonical(tmp_path, d, rows)

    assert compute_mod.main(["--data-dir", str(tmp_path), "--date", d]) == 0
    labels = pl.read_parquet(tmp_path / "labels" / f"trading_date={d}" / "part-000001.parquet")
    day_rows = {
        r["instrument_id"]: r
        for r in labels.unique(subset=["instrument_id"], keep="first").to_dicts()
    }

    r1 = day_rows["INST:SAME_PRICE_EXEC"]
    assert r1["auction_executed"] is True
    assert r1["auction_execution_price"] == 500.0
    assert r1["auction_execution_basis"] == "rt_trade_ts_and_volume"

    r2 = day_rows["INST:VOL_ONLY_EXEC"]
    assert r2["auction_executed"] is True
    assert r2["auction_execution_price"] is None
    assert r2["auction_execution_basis"] == "volume_increase"

    r3 = day_rows["INST:FLAT_VOL"]
    assert r3["auction_executed"] is False
    assert r3["auction_execution_price"] is None
    assert r3["auction_execution_basis"] == "no_volume_increase"

    r4 = day_rows["INST:NO_BASELINE"]
    assert r4["auction_executed"] is None
    assert r4["auction_execution_price"] is None
    assert r4["auction_execution_basis"] == "missing_preclose_volume_baseline"

    r5 = day_rows["INST:LATE_PRECLOSE_RT"]
    assert r5["auction_executed"] is None
    assert r5["auction_execution_price"] is None
    assert r5["auction_execution_basis"] == "no_post_close_instrument_events"


def test_auction_execution_undetermined_when_day_stops_before_close(tmp_path: Path) -> None:
    d = "2026-12-25"
    _write_session_json(tmp_path, d)
    rows = [
        _event(
            instrument_id="TSEJ:9984",
            event_type="LAST_PRICE",
            recv_ns=_jst_ns(d, 15, 25, 0),
            last_price=9000.0,
        ),
        _event(
            instrument_id="TSEJ:9984",
            event_type="VOLUME",
            recv_ns=_jst_ns(d, 15, 28, 0),
            cumulative_volume=5000.0,
        ),
    ]
    _write_canonical(tmp_path, d, rows)

    assert compute_mod.main(["--data-dir", str(tmp_path), "--date", d]) == 0
    labels = pl.read_parquet(tmp_path / "labels" / f"trading_date={d}" / "part-000001.parquet")
    row = labels.row(0, named=True)
    assert row["auction_executed"] is None
    assert row["auction_execution_price"] is None
    assert row["auction_execution_basis"] == "no_post_close_observation"


def test_idempotency_and_incremental_input_change_detection(tmp_path: Path, capsys) -> None:
    d1 = "2026-12-25"
    d2 = "2026-12-28"
    _write_session_json(tmp_path, d1, session_id="s1")
    _write_session_json(tmp_path, d2, session_id="s2")
    _write_canonical(
        tmp_path,
        d1,
        [
            _event(
                instrument_id="TSEJ:7203",
                event_type="LAST_PRICE",
                recv_ns=_jst_ns(d1, 15, 24, 0),
                last_price=1000.0,
                session_id="s1",
            ),
            _event(
                instrument_id="TSEJ:7203",
                event_type="AUCTION_PRICE",
                recv_ns=_jst_ns(d1, 15, 25, 0),
                auction_price=1002.0,
                session_id="s1",
            ),
        ],
        session_id="s1",
    )
    _write_canonical(
        tmp_path,
        d2,
        [
            _event(
                instrument_id="TSEJ:7203",
                event_type="LAST_PRICE",
                recv_ns=_jst_ns(d2, 15, 24, 0),
                last_price=1100.0,
                session_id="s2",
            ),
        ],
        session_id="s2",
    )

    # First run without --date processes both days.
    assert compute_mod.main(["--data-dir", str(tmp_path)]) == 0
    out1 = capsys.readouterr().out
    assert f"[{d1}] reason=new" in out1
    assert f"[{d2}] reason=new" in out1

    runs_dir = tmp_path / "features" / "_runs"
    manifests1 = sorted(runs_dir.glob("*.json"))
    assert len(manifests1) == 1
    manifest_data = json.loads(manifests1[0].read_text(encoding="utf-8"))
    assert manifest_data["feature_version"] == "v0"
    assert manifest_data["dates"][d1]["feature_rows"] == 7
    assert manifest_data["dates"][d1]["label_rows"] == 7
    assert "git_commit" in manifest_data

    feat_d1_path = (
        tmp_path / "features" / "feature_version=v0" / f"trading_date={d1}" / "part-000001.parquet"
    )
    lab_d1_path = tmp_path / "labels" / f"trading_date={d1}" / "part-000001.parquet"
    rep_d1_path = tmp_path / "reports" / f"{d1}.md"
    feat_bytes_before = feat_d1_path.read_bytes()
    lab_bytes_before = lab_d1_path.read_bytes()
    rep_bytes_before = rep_d1_path.read_bytes()

    # Re-run without --date is a clean no-op.
    assert compute_mod.main(["--data-dir", str(tmp_path)]) == 0
    out2 = capsys.readouterr().out
    assert "Up to date: 0 trading dates to process." in out2
    assert len(list(runs_dir.glob("*.json"))) == 1

    # Explicit --date re-run is byte-identical (idempotent).
    assert compute_mod.main(["--data-dir", str(tmp_path), "--date", d1]) == 0
    capsys.readouterr()
    assert feat_d1_path.read_bytes() == feat_bytes_before
    assert lab_d1_path.read_bytes() == lab_bytes_before
    assert rep_d1_path.read_bytes() == rep_bytes_before

    # Modify input for d1 only (e.g. simulate post-dedup rewrite / new part file).
    _write_canonical(
        tmp_path,
        d1,
        [
            _event(
                instrument_id="TSEJ:7203",
                event_type="LAST_PRICE",
                recv_ns=_jst_ns(d1, 15, 24, 0),
                last_price=1000.0,
                session_id="s1",
            ),
            _event(
                instrument_id="TSEJ:7203",
                event_type="AUCTION_PRICE",
                recv_ns=_jst_ns(d1, 15, 25, 0),
                auction_price=1008.0,
                session_id="s1",
            ),
        ],
        session_id="s1",
    )

    assert compute_mod.main(["--data-dir", str(tmp_path)]) == 0
    out3 = capsys.readouterr().out
    assert f"[{d1}] reason=input_changed" in out3
    assert d2 not in out3

    updated_features = pl.read_parquet(feat_d1_path)
    assert updated_features.filter(pl.col("snapshot") == "152500")["auction_price"].item() == 1008.0
    # No leftover temporary or backup directories.
    assert list(tmp_path.rglob(".tmp-*")) == []
    assert list(tmp_path.rglob(".old-*")) == []


def test_duckdb_views_sql_queries_fixture_without_db_file(tmp_path: Path) -> None:
    d = "2026-12-25"
    _write_session_json(tmp_path, d)
    _write_canonical(
        tmp_path,
        d,
        [
            _event(
                instrument_id="TSEJ:7203",
                event_type="LAST_PRICE",
                recv_ns=_jst_ns(d, 15, 24, 0),
                last_price=1000.0,
            ),
            _event(
                instrument_id="TSEJ:7203",
                event_type="AUCTION_PRICE",
                recv_ns=_jst_ns(d, 15, 25, 0),
                auction_price=1002.0,
            ),
        ],
    )
    assert compute_mod.main(["--data-dir", str(tmp_path), "--date", d]) == 0

    sql = VIEWS_SQL_PATH.read_text(encoding="utf-8").replace("'data/", f"'{tmp_path.as_posix()}/")
    conn = duckdb.connect(":memory:")
    try:
        conn.execute(sql)
        assert conn.execute("SELECT COUNT(*) FROM canonical_market_event").fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(*) FROM features").fetchone()[0] == 7
        assert conn.execute("SELECT COUNT(*) FROM labels").fetchone()[0] == 7
        assert conn.execute("SELECT COUNT(*) FROM instrument_day_labels").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM feature_labels").fetchone()[0] == 7
    finally:
        conn.close()
    assert list(tmp_path.rglob("*.duckdb")) == []


def test_empty_canonical_and_session_change_recompute(tmp_path: Path, capsys) -> None:
    d = "2026-12-26"
    _write_session_json(tmp_path, d, disconnect_count=0)
    _write_canonical(tmp_path, d, [])

    assert compute_mod.main(["--data-dir", str(tmp_path)]) == 0
    out1 = capsys.readouterr().out
    assert f"[{d}] reason=new" in out1
    assert "features=0 labels=0" in out1

    features = pl.read_parquet(
        tmp_path / "features" / "feature_version=v0" / f"trading_date={d}" / "part-000001.parquet"
    )
    labels = pl.read_parquet(tmp_path / "labels" / f"trading_date={d}" / "part-000001.parquet")
    assert features.height == 0
    assert labels.height == 0
    assert features.schema == compute_mod.FEATURE_SCHEMA
    assert labels.schema == compute_mod.LABEL_SCHEMA

    # Changing session.json alone must trigger recomputation.
    _write_session_json(tmp_path, d, disconnect_count=2, reconnect_count=1)
    assert compute_mod.main(["--data-dir", str(tmp_path)]) == 0
    out2 = capsys.readouterr().out
    assert f"[{d}] reason=input_changed" in out2
    report = (tmp_path / "reports" / f"{d}.md").read_text(encoding="utf-8")
    assert "disconnect_count_total: 2" in report

