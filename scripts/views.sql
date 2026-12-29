-- Read-only DuckDB views over closing-alpha Parquet datasets.
-- No DuckDB database file is required or created; Parquet remains the source of truth.
--
-- Usage (from the parent directory containing `data/`):
--   duckdb -c ".read scripts/views.sql" -c "SELECT * FROM feature_labels LIMIT 10;"
--
-- If your data directory is elsewhere, run from that parent directory or
-- replace the 'data/' prefix below before executing.

CREATE OR REPLACE VIEW canonical_market_event AS
SELECT *
FROM read_parquet(
    'data/canonical_market_event/trading_date=*/session_id=*/*.parquet',
    hive_partitioning = true,
    union_by_name = true
);

CREATE OR REPLACE VIEW features AS
SELECT *
FROM read_parquet(
    'data/features/feature_version=*/trading_date=*/*.parquet',
    hive_partitioning = true,
    union_by_name = true
);

CREATE OR REPLACE VIEW labels AS
SELECT *
FROM read_parquet(
    'data/labels/trading_date=*/*.parquet',
    hive_partitioning = true,
    union_by_name = true
);

CREATE OR REPLACE VIEW instrument_day_labels AS
SELECT DISTINCT
    trading_date,
    instrument_id,
    close_price,
    last_price_1525,
    auction_executed,
    auction_execution_price,
    auction_execution_basis,
    closing_return_bp
FROM labels;

CREATE OR REPLACE VIEW feature_labels AS
SELECT
    f.*,
    l.close_price,
    l.last_price_1525,
    l.auction_executed,
    l.auction_execution_price,
    l.auction_execution_basis,
    l.closing_return_bp,
    l.auction_return_bp
FROM features AS f
LEFT JOIN labels AS l
    ON f.trading_date = l.trading_date
   AND f.instrument_id = l.instrument_id
   AND f.snapshot = l.snapshot;
