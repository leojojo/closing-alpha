from __future__ import annotations

import argparse
import logging
import sys
from datetime import date
from pathlib import Path

from closing_alpha.config import load_config


def _parse_codes(path: Path) -> list[str]:
    codes: list[str] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        codes.append(stripped.split(",", 1)[0].strip())
    if not codes:
        raise ValueError(f"no security codes found in {path}")
    return codes


def _resolve(args: argparse.Namespace) -> None:
    from closing_alpha.domain import UniverseMembership
    from closing_alpha.ibkr_adapter import ConnectionSettings, IBKRContractResolver
    from closing_alpha.reference import ReferenceStore

    config = load_config(args.config)
    resolver = IBKRContractResolver(config.ibkr.exchange, config.ibkr.currency)
    resolver.connect_and_start(
        ConnectionSettings(config.ibkr.host, config.ibkr.port, config.ibkr.client_id)
    )
    try:
        codes = _parse_codes(Path(args.codes))
        instruments = []
        for index, code in enumerate(codes, start=1):
            instrument = resolver.resolve(code)
            instruments.append(instrument)
            logging.info(
                "resolved %d/%d %s -> conId=%s", index, len(codes), code, instrument.ibkr_conid
            )
    finally:
        resolver.stop()

    reference = ReferenceStore(config.recorder.data_dir / "reference")
    reference.upsert_instruments(instruments)
    announcement = date.fromisoformat(args.announcement_date) if args.announcement_date else None
    effective = date.fromisoformat(args.effective_from)
    reference.upsert_memberships(
        [
            UniverseMembership(
                universe_id=args.universe,
                instrument_id=instrument.instrument_id,
                announcement_date=announcement,
                effective_from=effective,
            )
            for instrument in instruments
        ]
    )


def _record(args: argparse.Namespace) -> None:
    from closing_alpha.recorder import record_close_window

    record_close_window(load_config(args.config))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="closing-alpha")
    parser.add_argument("--log-level", default="INFO")
    subcommands = parser.add_subparsers(dest="command", required=True)

    resolve = subcommands.add_parser(
        "resolve", help="resolve TSE codes to IBKR conIds and save reference data"
    )
    resolve.add_argument("--config", required=True)
    resolve.add_argument(
        "--codes", required=True, help="text/CSV file with security code in the first column"
    )
    resolve.add_argument("--universe", default="TOPIX100")
    resolve.add_argument("--announcement-date")
    resolve.add_argument("--effective-from", required=True)
    resolve.set_defaults(handler=_resolve)

    record = subcommands.add_parser("record", help="record the configured closing-auction window")
    record.add_argument("--config", required=True)
    record.set_defaults(handler=_record)
    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    logging.basicConfig(
        level=getattr(logging, str(args.log_level).upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    try:
        args.handler(args)
    except Exception as exc:
        logging.exception("command failed: %s", exc)
        sys.exit(1)
