# closing-alpha

Phase 0/1 foundation for collecting Tokyo Stock Exchange closing-auction data from IBKR on Linux.

The project intentionally separates:

- **source callbacks**: IBKR-specific market-data events;
- **raw events**: full callback arguments retained as JSON plus local receive timing;
- **canonical events**: provider-independent price/size/auction fields;
- **reference data**: stable instrument IDs and time-versioned universe membership.

This lets later research rebuild features and strategies without changing the recorder or losing source information.

## Current scope

The recorder requests normal Level 1 market data plus IBKR generic ticks `225,233,375`. Subscription and cancellation requests are paced below the TWS API client message-rate ceiling rather than burst across all 100 symbols:

- `225`: Auction Volume, Auction Price, Auction Imbalance, Regulatory Imbalance;
- `233`: RT Volume, which includes a trade timestamp, price, size, cumulative volume and VWAP;
- `375`: RT Trade Volume (arrives as `tickString` tick type `77`). Currently stored in **raw only** as `TICK_STRING_77`; canonicalization is not implemented yet.

IBKR `tickPrice` / `tickSize` callbacks do **not** carry an exchange timestamp. For those events the recorder stores the local wall-clock receive time and a monotonic receive counter. `RTVolume` has its own source timestamp, which is preserved separately.

## Runtime

- Linux
- Python 3.12+
- Polars
- DuckDB — ad-hoc SQL inspection of the recorded Parquet data, e.g.
  `duckdb.sql("SELECT * FROM read_parquet('data/raw/*/*.parquet') LIMIT 5")`
- Parquet
- Official IBKR TWS Python API

Interactive Brokers currently distributes the official TWS API separately from PyPI. Install the Python API from the TWS API ZIP that matches the TWS/IB Gateway version, then install this project normally.

## Reference-data bootstrap

Prepare a text or CSV file whose first column contains TSE security codes, for example:

```text
7203
8306
6758
```

Copy `config/recorder.toml.example` to a local config and start IB Gateway with API access enabled.

Resolve IBKR contracts and create `instrument.parquet` plus `universe_membership.parquet`:

```bash
closing-alpha resolve \
  --config config/recorder.toml \
  --codes config/topix100.txt \
  --universe TOPIX100 \
  --announcement-date 2026-10-07 \
  --effective-from 2026-10-30
```

The actual 2026 announcement/effective dates should be supplied from the JPX schedule when known; the dates above are only command-shape examples.

## Record the close window

```bash
closing-alpha record --config config/recorder.toml
```

The recorder waits until the configured start time, subscribes the universe, records through the configured end time, then closes the session.

Parquet layout:

```text
data/
  reference/
    instrument.parquet
    universe_membership.parquet
  raw_market_event/
    trading_date=YYYY-MM-DD/
      session_id=.../
        part-000001.parquet
  canonical_market_event/
    trading_date=YYYY-MM-DD/
      session_id=.../
        part-000001.parquet
  sessions/
    <session_id>/session.json
```

`session.json` is updated atomically and records completion/degradation status. Writer I/O happens on a background thread so the IBKR callback thread does not perform Parquet writes.

## Phase 0 acceptance checks

Before a 90-day collection run, verify on a small TSE sample that:

1. tick 34/35/36 arrive during 15:25-15:30;
2. auction values update over time and are semantically plausible;
3. TWS or another market display agrees with indicative auction price/volume behavior;
4. Level 1 data remains stable for the intended number of subscriptions;
5. session timestamps and disconnect handling behave as expected.

The first live test needs a TSE real-time market-data subscription
(`market_data_type = 1`): without it IBKR refuses with error 354 and the
recorder fails fast. Type 3 (delayed) is plumbing verification only --
delayed values arrive 15-20 minutes stale and can never be used for
close-window research or trading. There is no automatic fallback to
delayed data.

No trading logic is included yet. Phase 0/1 is deliberately a durable data recorder first.

## Compute layer (features, labels, daily report)

`scripts/compute_features.py` builds v0 feature snapshots, labels, daily markdown
reports, and run manifests from `canonical_market_event` Parquet partitions and
`sessions/*/session.json`:

```bash
# Process all unprocessed dates and any date whose input fingerprint changed
python scripts/compute_features.py --data-dir data

# Recompute a single trading date
python scripts/compute_features.py --data-dir data --date 2026-12-25
```

Output layout under `--data-dir`:

```text
data/
  features/
    feature_version=v0/trading_date=YYYY-MM-DD/part-000001.parquet
    _runs/<run_id>.json
  labels/
    trading_date=YYYY-MM-DD/part-000001.parquet
  reports/
    YYYY-MM-DD.md
```

Key behavior:

- **Snapshots**: `152500`, `152600`, `152700`, `152800`, `152900`, `152930`, and
  `preclose`, computed as-of receive timestamp (per-field LOCF). `preclose`
  strictly excludes events with receive timestamp `>= 15:30:00` JST.
- **Labels**: one row per `(trading_date, instrument_id, snapshot)` matching
  `features` 1:1. Day-level columns (`close_price`, `last_price_1525`,
  `auction_executed`, `auction_execution_price`, `auction_execution_basis`,
  `closing_return_bp`) sit alongside snapshot-level `auction_return_bp` (all
  returns in bp; missing prices remain `null` with no substitution).
- **Recomputation & atomicity**: without `--date`, the script hashes each day's
  input files (canonical/raw Parquet and matched `session.json`) and compares
  against the latest manifest in `features/_runs/` for `feature_version=v0`.
  Days that are unprocessed, missing outputs, or whose inputs changed (e.g.
  after deduplication) are recomputed and replaced atomically via sibling
  temporary directories.
- **DuckDB views**: `scripts/views.sql` defines read-only views
  (`canonical_market_event`, `features`, `labels`, `instrument_day_labels`,
  `feature_labels`) directly over Parquet with no database file:
  `duckdb -c ".read scripts/views.sql" -c "SELECT * FROM feature_labels LIMIT 10;"`

## Additional market-data tools

These standalone research and diagnostic scripts sit alongside the recorder and compute layer (no order submission, no changes to `scripts/compute_features.py`):

- **`scripts/ibkr_ready.py`** — Checks TWS/IB Gateway API readiness (handshake + `reqCurrentTime`). Exit code 0 confirms API connectivity only, not market-data entitlement or an active feed. Not yet verified against a live TWS/IB Gateway session.
  ```bash
  python scripts/ibkr_ready.py --host 127.0.0.1 --port 7496 --client-id 91
  ```
- **`scripts/ibkr_proxy.py`** — Offline research tool that reads `data/raw_market_event/trading_date=YYYY-MM-DD/**/*.parquet` (read-only) and writes proxy features and phase diagnostics to `data/ibkr_proxy/trading_date=YYYY-MM-DD/{features,diagnostics}.parquet`. Snapshot labels (`152500`, `152600`, `152700`, `152800`, `152900`, `152930`, `preclose`) match the v0 compute layer for downstream joining; `preclose` strictly excludes events at or after `15:30:00` JST.
  ```bash
  python scripts/ibkr_proxy.py --data-dir data --date 2026-12-25
  ```
- **`scripts/rakuten_rss.py`** — Read-only Rakuten MarketSpeed II RSS snapshot collector (`requirements-rss.txt`, `config/rss_codes.example.txt`). Requires **Windows + logged-in MarketSpeed II + desktop Excel** with the RSS add-ins; the Windows COM path is **not yet verified on a real machine**.
  ```powershell
  python -m pip install -r requirements-rss.txt
  python scripts/rakuten_rss.py prepare --codes config/rss_codes.example.txt --workbook rss_poc.xlsx
  ```
- **Generic tick `375`** — Requested by default via `generic_ticks = "225,233,375"`. Incoming `tickString` tick type `77` is recorded to `raw_market_event` as `TICK_STRING_77` only; canonical event conversion is not yet implemented, and live feed delivery is pending real-connection verification.

## Agent workflow

Agent-assisted work follows a fixed one-set flow
(edit → test on real code → review the impact range → deploy over SSH with a hash check → push one fix per commit).
The rules live in `docs/agent-workflow.md`, and the conditions for calling work
"done" live in `docs/definition-of-done.md`. Read both before starting agent work.

