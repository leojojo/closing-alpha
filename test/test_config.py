from __future__ import annotations

from pathlib import Path

import pytest

from closing_alpha.config import load_config


def test_example_config_loads() -> None:
    path = Path(__file__).parents[1] / "config" / "recorder.toml.example"
    config = load_config(path)
    assert config.ibkr.exchange == "TSEJ"
    assert config.ibkr.generic_ticks == "225,233"
    assert config.ibkr.subscription_rate_per_second == 40
    assert config.recorder.universe_id == "TOPIX100"
    assert config.recorder.timezone.key == "Asia/Tokyo"
    assert config.health.stale_after_seconds == 15.0
    assert config.health.stale_grace_before_end_seconds == 60.0


def test_stale_grace_before_end_defaults_and_overrides(tmp_path: Path) -> None:
    default_cfg_path = tmp_path / "default.toml"
    default_cfg_path.write_text(
        '[ibkr]\nhost = "127.0.0.1"\nport = 4001\nclient_id = 1\n\n[recorder]\n',
        encoding="utf-8",
    )
    default_cfg = load_config(default_cfg_path)
    assert default_cfg.health.stale_after_seconds == 15.0
    assert default_cfg.health.stale_grace_before_end_seconds == 60.0

    zero_cfg_path = tmp_path / "zero.toml"
    zero_cfg_path.write_text(
        '[ibkr]\nhost = "127.0.0.1"\nport = 4001\nclient_id = 1\n\n'
        '[recorder]\n\n[health]\nstale_grace_before_end_seconds = 0.0\n',
        encoding="utf-8",
    )
    zero_cfg = load_config(zero_cfg_path)
    assert zero_cfg.health.stale_grace_before_end_seconds == 0.0


def test_stale_grace_before_end_rejects_negative(tmp_path: Path) -> None:
    bad_cfg_path = tmp_path / "bad.toml"
    bad_cfg_path.write_text(
        '[ibkr]\nhost = "127.0.0.1"\nport = 4001\nclient_id = 1\n\n'
        '[recorder]\n\n[health]\nstale_grace_before_end_seconds = -1.0\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="stale_grace_before_end_seconds"):
        load_config(bad_cfg_path)
