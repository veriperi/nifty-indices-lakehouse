# Design decisions

## Why medallion
Bronze keeps the source exactly as received, so a bug found in silver/gold logic is fixed by re-running
from bronze instead of re-downloading. Each layer has one job: bronze = faithful copy, silver = trustworthy,
gold = answers.

## Scope: 8 of 136 indices, 1-minute files only
The source holds 680 CSVs (136 indices × 5 timeframes). Reading the whole folder as one stream would mix
timeframes and instruments and corrupt de-duplication. Ingestion therefore reads an explicit
instrument list and only `*_minute.csv`, tagging each row with its instrument. The list is config, so
widening scope is a one-line change.

## Partitioning
- **Bronze: `ingestion_date` / `instrument`.** Reflects when data landed, so each drop gets its own
  partition and reprocessing is safe.
- **Silver: `instrument` / `year`.** Partitioning by day would create ~20,000 tiny directories
  (8 instruments × ~10 years × ~250 days): the small-files problem. Year keeps file counts sane while
  still pruning for the common "this instrument, this period" query.
- **Gold:** one coalesced file per table. They are tiny (one row per instrument per day or month).

## Validate first, then de-duplicate
Silver flags invalid rows (unparseable timestamp, null price, high < low, non-positive price) and
routes them to `silver/_quarantine`, *then* de-duplicates the valid rows per `(instrument, event_ts)`
with latest-ingestion-wins. The order matters: de-duplicating first lets a corrupt row that shares a
timestamp with a good one displace it, losing good data. Found by an end-to-end run on synthetic data
with injected defects.

## Quarantine instead of silent drop
Every excluded row is kept with a reason, so data quality is auditable and a spike in quarantined rows
is a visible signal that the source changed.

## Idempotency
- Bronze: dynamic partition overwrite, so re-running replaces only that day's partitions.
- Silver and gold: full rebuild from the layer below. At ~10M rows this is minutes on a laptop, and it
  avoids incremental-merge logic whose results could drift from a full rebuild.
- Snowflake load (optional): TRUNCATE + COPY INTO.

## Daily numbers use in-session bars only
NSE trades 09:15–15:30 IST. Silver flags `in_session`; gold aggregates only those bars so daily
OHLC matches exchange reporting.

## Volatility metrics are null until there is a full window
Realized volatility is annualized from 20 daily log returns and is left null for the first 20 days of
an instrument's history; a number from 2-3 returns would be noise presented as signal.

## Why export CSVs for the dashboard
Tableau Public reads files and a few web sources, not warehouses like Snowflake or S3. Gold is small,
so exporting CSVs is cheap and makes the dashboard fully reproducible. Snowflake is kept as an optional
stage to demonstrate the warehouse load.

## Testing
Transformation logic is written as pure DataFrame-in/DataFrame-out functions and tested on tiny
in-memory frames: dedup per instrument, quarantine reasons, first-open/last-close, per-instrument returns,
Nifty/VIX join and correlation sign, sector excess return. The full pipeline was also run end to end on
generated data with injected duplicates and corrupt rows.

## Not covered (deliberately)
- **Corporate actions:** indices are not split-adjusted the way single stocks are.
- **Streaming:** this is batch, matching the source's periodic updates.
- **Backfill CLI:** the `--instruments` and `--from-date` flags cover dev slices only.
- **Holiday/half-day calendar:** a day with fewer bars simply shows a lower `bar_count`.
