from __future__ import annotations

from pathlib import Path

from closing_alpha.config import load_config


def test_example_config_loads() -> None:
    path = Path(__file__).parents[1] / "config" / "recorder.toml.example"
    raw = path.read_text(encoding="utf-8")
    assert "[health]" not in raw
    assert "stale_after_seconds" not in raw
    config = load_config(path)
    assert config.ibkr.exchange == "TSEJ"
    assert config.ibkr.generic_ticks == "225,233,375"
    assert config.ibkr.subscription_rate_per_second == 40
    assert config.recorder.universe_id == "TOPIX100"
    assert config.recorder.timezone.key == "Asia/Tokyo"
    assert not hasattr(config, "health")


def test_legacy_health_stale_after_seconds_is_ignored(tmp_path: Path) -> None:
    example_path = Path(__file__).parents[1] / "config" / "recorder.toml.example"
    legacy_path = tmp_path / "recorder.toml"
    legacy_path.write_text(
        example_path.read_text(encoding="utf-8") + "\n[health]\nstale_after_seconds = 15.0\n",
        encoding="utf-8",
    )
    config = load_config(legacy_path)
    assert config.ibkr.exchange == "TSEJ"
    assert config.ibkr.market_data_type == 1
    assert config.recorder.universe_id == "TOPIX100"
    assert not hasattr(config, "health")
