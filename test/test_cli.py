from __future__ import annotations

import argparse
from datetime import date
from pathlib import Path

import pytest

from closing_alpha.cli import _resolve
from closing_alpha.domain import Instrument
from closing_alpha.reference import ReferenceStore


class FakeResolver:
    def __init__(self, exchange: str, currency: str) -> None:
        self.exchange = exchange
        self.currency = currency
        self.resolved_calls: list[str] = []

    def connect_and_start(self, settings, timeout: float = 15.0) -> None:
        pass

    def stop(self) -> None:
        pass

    def resolve(self, security_code: str, timeout: float = 10.0) -> Instrument:
        self.resolved_calls.append(security_code)
        if security_code == "BAD":
            raise LookupError("bad code")
        return Instrument(
            instrument_id=ReferenceStore.instrument_id(self.exchange, security_code),
            security_code=security_code,
            exchange=self.exchange,
            currency=self.currency,
            ibkr_conid=int(security_code),
            name=f"Stock {security_code}",
            valid_from=date(2025, 1, 1),
            valid_to=None,
        )


@pytest.fixture
def dummy_config(tmp_path: Path) -> Path:
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        f"""
[ibkr]
host = "127.0.0.1"
port = 7497
client_id = 1
exchange = "TSEJ"
currency = "JPY"

[recorder]
data_dir = "{tmp_path / "data"}"
universe_id = "TOPIX100"
timezone = "Asia/Tokyo"
""",
        encoding="utf-8",
    )
    return config_path


def test_resolve_partial_success(tmp_path: Path, dummy_config: Path, monkeypatch) -> None:
    codes_file = tmp_path / "codes.txt"
    codes_file.write_text("1001\nBAD\n1002\n", encoding="utf-8")

    fake_resolver = FakeResolver("TSEJ", "JPY")
    monkeypatch.setattr(
        "closing_alpha.ibkr_adapter.IBKRContractResolver",
        lambda *a, **kw: fake_resolver,
    )

    args = argparse.Namespace(
        config=dummy_config,
        codes=codes_file,
        universe="TOPIX100",
        announcement_date=None,
        effective_from="2025-01-01",
        strict=False,
    )

    with pytest.raises(RuntimeError, match="Resolution completed with 1 failure"):
        _resolve(args)

    ref = ReferenceStore(tmp_path / "data" / "reference")
    universe = ref.load_universe("TOPIX100", date(2025, 1, 1))
    codes_saved = {inst.security_code for inst in universe}
    assert codes_saved == {"1001", "1002"}


def test_resolve_strict_aborts_on_first_error(
    tmp_path: Path, dummy_config: Path, monkeypatch
) -> None:
    codes_file = tmp_path / "codes.txt"
    codes_file.write_text("BAD\n1001\n1002\n", encoding="utf-8")

    fake_resolver = FakeResolver("TSEJ", "JPY")
    monkeypatch.setattr(
        "closing_alpha.ibkr_adapter.IBKRContractResolver",
        lambda *a, **kw: fake_resolver,
    )

    args = argparse.Namespace(
        config=dummy_config,
        codes=codes_file,
        universe="TOPIX100",
        announcement_date=None,
        effective_from="2025-01-01",
        strict=True,
    )

    with pytest.raises(LookupError, match="bad code"):
        _resolve(args)

    ref_path = tmp_path / "data" / "reference"
    if ref_path.exists():
        with pytest.raises(FileNotFoundError):
            ReferenceStore(ref_path).load_universe("TOPIX100", date(2025, 1, 1))
    else:
        assert not ref_path.exists()


def test_resolve_all_succeed(tmp_path: Path, dummy_config: Path, monkeypatch) -> None:
    codes_file = tmp_path / "codes.txt"
    codes_file.write_text("1001\n1002\n", encoding="utf-8")

    fake_resolver = FakeResolver("TSEJ", "JPY")
    monkeypatch.setattr(
        "closing_alpha.ibkr_adapter.IBKRContractResolver",
        lambda *a, **kw: fake_resolver,
    )

    args = argparse.Namespace(
        config=dummy_config,
        codes=codes_file,
        universe="TOPIX100",
        announcement_date="2025-01-01",
        effective_from="2025-01-01",
        strict=False,
    )

    _resolve(args)

    ref = ReferenceStore(tmp_path / "data" / "reference")
    universe = ref.load_universe("TOPIX100", date(2025, 1, 1))
    codes_saved = {inst.security_code for inst in universe}
    assert codes_saved == {"1001", "1002"}
