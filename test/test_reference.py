from __future__ import annotations

from datetime import date

import pytest

pl = pytest.importorskip("polars")

from closing_alpha.domain import Instrument, UniverseMembership  # noqa: E402
from closing_alpha.reference import ReferenceStore  # noqa: E402


def _make_instrument(
    code: str,
    *,
    conid: int | None = None,
    valid_from: date | None = None,
) -> Instrument:
    return Instrument(
        instrument_id=ReferenceStore.instrument_id("TSEJ", code),
        security_code=code,
        exchange="TSEJ",
        currency="JPY",
        ibkr_conid=conid if conid is not None else int(code),
        name=f"Stock {code}",
        valid_from=valid_from or date(2026, 12, 22),
    )


def _make_membership(
    instrument_id: str,
    effective_from: date,
    *,
    universe_id: str = "TOPIX100",
    effective_to: date | None = None,
) -> UniverseMembership:
    return UniverseMembership(
        universe_id=universe_id,
        instrument_id=instrument_id,
        announcement_date=None,
        effective_from=effective_from,
        effective_to=effective_to,
    )


def test_load_universe_deduplicates_multiple_effective_from_memberships(tmp_path) -> None:
    """Reproduces the 2026-12-25 incident: 5 symbols resolved on 2026-12-22 plus 10 symbols
    including those same 5 resolved on 2026-12-25 must load 10 unique instruments, not 15."""
    store = ReferenceStore(tmp_path / "reference")

    overlap_codes = ["7203", "6758", "8306", "9983", "8035"]
    full_codes = [*overlap_codes, "6501", "8316", "8411", "9432", "9984"]

    overlap_instruments = [
        _make_instrument(code, valid_from=date(2026, 12, 22)) for code in overlap_codes
    ]
    full_instruments = [
        _make_instrument(code, valid_from=date(2026, 12, 25)) for code in full_codes
    ]

    store.upsert_instruments(overlap_instruments)
    store.upsert_memberships(
        [
            _make_membership(inst.instrument_id, date(2026, 12, 22))
            for inst in overlap_instruments
        ]
    )

    store.upsert_instruments(full_instruments)
    store.upsert_memberships(
        [_make_membership(inst.instrument_id, date(2026, 12, 25)) for inst in full_instruments]
    )

    # Underlying parquet retains time-versioned membership history (5 + 10 = 15 rows).
    raw_memberships = pl.read_parquet(store.membership_path)
    assert raw_memberships.height == 15

    # On 2026-12-23, only the earlier 5 memberships are active.
    earlier = store.load_universe("TOPIX100", date(2026, 12, 23))
    assert len(earlier) == 5
    assert {inst.security_code for inst in earlier} == set(overlap_codes)

    # On 2026-12-25, both effective_from rows match, but load_universe must return unique IDs.
    loaded = store.load_universe("TOPIX100", date(2026, 12, 25))
    assert len(loaded) == len(full_codes)
    assert len({inst.instrument_id for inst in loaded}) == len(full_codes)
    assert {inst.security_code for inst in loaded} == set(full_codes)


def test_load_universe_prefers_latest_effective_from_regardless_of_insert_order(tmp_path) -> None:
    """When duplicate active memberships exist for the same instrument_id, the row with the
    latest effective_from wins even if an older effective_from row is appended later."""
    store = ReferenceStore(tmp_path / "reference")
    inst = _make_instrument("7203", conid=1001, valid_from=date(2026, 12, 25))
    store.upsert_instruments([inst])

    # Insert newer effective_from first, older second.
    store.upsert_memberships([_make_membership(inst.instrument_id, date(2026, 12, 25))])
    store.upsert_memberships([_make_membership(inst.instrument_id, date(2026, 12, 22))])

    loaded = store.load_universe("TOPIX100", date(2026, 12, 25))
    assert loaded == [inst]


def test_load_universe_respects_effective_to_and_universe_filter(tmp_path) -> None:
    store = ReferenceStore(tmp_path / "reference")
    inst_a = _make_instrument("7203")
    inst_b = _make_instrument("6758")
    store.upsert_instruments([inst_a, inst_b])

    store.upsert_memberships(
        [
            # Closed before as_of
            _make_membership(
                inst_a.instrument_id,
                date(2026, 12, 1),
                effective_to=date(2026, 12, 20),
            ),
            # Re-added and active on 2026-12-25
            _make_membership(inst_a.instrument_id, date(2026, 12, 25)),
            # Different universe
            _make_membership(
                inst_b.instrument_id,
                date(2026, 12, 25),
                universe_id="OTHER",
            ),
        ]
    )

    loaded_dec10 = store.load_universe("TOPIX100", date(2026, 12, 10))
    assert [inst.security_code for inst in loaded_dec10] == ["7203"]

    loaded_dec22 = store.load_universe("TOPIX100", date(2026, 12, 22))
    assert loaded_dec22 == []

    loaded_dec25 = store.load_universe("TOPIX100", date(2026, 12, 25))
    assert [inst.security_code for inst in loaded_dec25] == ["7203"]
