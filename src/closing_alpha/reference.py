from __future__ import annotations

import uuid
from dataclasses import asdict
from datetime import date
from pathlib import Path

import polars as pl

from closing_alpha.domain import Instrument, UniverseMembership


class ReferenceStore:
    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.instrument_path = self.root / "instrument.parquet"
        self.membership_path = self.root / "universe_membership.parquet"

    @staticmethod
    def instrument_id(exchange: str, security_code: str) -> str:
        return str(uuid.uuid5(uuid.NAMESPACE_URL, f"urn:instrument:{exchange}:{security_code}"))

    def upsert_instruments(self, instruments: list[Instrument]) -> None:
        incoming = pl.DataFrame([asdict(instrument) for instrument in instruments])
        existing = pl.read_parquet(self.instrument_path) if self.instrument_path.exists() else None
        combined = (
            incoming
            if existing is None
            else pl.concat([existing, incoming], how="diagonal_relaxed")
        )
        combined.unique(subset=["instrument_id"], keep="last", maintain_order=True).write_parquet(
            self.instrument_path,
            compression="zstd",
        )

    def upsert_memberships(self, memberships: list[UniverseMembership]) -> None:
        incoming = pl.DataFrame([asdict(membership) for membership in memberships])
        existing = pl.read_parquet(self.membership_path) if self.membership_path.exists() else None
        combined = (
            incoming
            if existing is None
            else pl.concat([existing, incoming], how="diagonal_relaxed")
        )
        combined.unique(
            subset=["universe_id", "instrument_id", "effective_from"],
            keep="last",
            maintain_order=True,
        ).write_parquet(self.membership_path, compression="zstd")

    def load_universe(self, universe_id: str, as_of: date) -> list[Instrument]:
        if not self.instrument_path.exists() or not self.membership_path.exists():
            raise FileNotFoundError("instrument/universe reference parquet has not been created")

        memberships = (
            pl.read_parquet(self.membership_path)
            .filter(pl.col("universe_id") == universe_id)
            .filter(pl.col("effective_from") <= as_of)
            .filter(pl.col("effective_to").is_null() | (pl.col("effective_to") >= as_of))
            .sort("effective_from", maintain_order=True)
            .unique(subset=["instrument_id"], keep="last", maintain_order=True)
        )
        instruments = pl.read_parquet(self.instrument_path)
        rows = memberships.join(instruments, on="instrument_id", how="inner").select(
            "instrument_id",
            "security_code",
            "exchange",
            "currency",
            "ibkr_conid",
            "name",
            "valid_from",
            "valid_to",
        )
        return [Instrument(**row) for row in rows.to_dicts()]
