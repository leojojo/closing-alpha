from __future__ import annotations

from pathlib import Path

from closing_alpha.config import load_config


def test_example_config_loads() -> None:
    path = Path(__file__).parents[1] / "config" / "recorder.toml.example"
    config = load_config(path)
    assert config.ibkr.exchange == "TSEJ"
    assert config.ibkr.generic_ticks == "225,233"
    assert config.ibkr.subscription_rate_per_second == 40
    assert config.recorder.universe_id == "TOPIX100"
    assert config.recorder.timezone.key == "Asia/Tokyo"

