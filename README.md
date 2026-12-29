# NSE Index Data Lakehouse

A medallion-architecture pipeline (bronze → silver → gold) over 1-minute NSE index data,
built with PySpark and orchestrated as discrete, independently re-runnable stages.
Gold tables feed a Tableau Public dashboard on **Nifty vs India VIX** and **sector rotation**.

## Status

- **Run end to end:** local-mode pipeline (bronze → silver → gold → CSV export) on 8 NSE indices, 8.4M one-minute bars, with data quality checks and a published Tableau Public dashboard.
- **Implemented, not yet run in production:** AWS S3 storage mode (`STORAGE_MODE=s3`), Airflow DAG, optional Snowflake load.

**Live dashboard:** https://public.tableau.com/app/profile/veriperi/viz/IndianMarketFearandSectorRotation/IndianMarketFearSectorRotation20152026
![Dashboard](docs/dashboard.png)

```
Kaggle CSVs (1-min bars, 8 indices)
   │  land_to_bronze    explicit schema, instrument tag, partitioned by ingestion_date/instrument
   ▼
 BRONZE  raw, append-only audit trail
   │  bronze_to_silver  validate → quarantine bad rows → de-dup (latest ingest wins) → session flag
   ▼
 SILVER  clean minute bars, partitioned by instrument/year        + _quarantine table
   │  silver_to_gold    in-session bars → daily OHLC → metrics
   ▼
 GOLD    daily_index_metrics · nifty_vs_vix · sector_monthly_returns
   │  export_gold_csv   (Tableau Public reads files, not warehouses)
   ▼
 Tableau Public dashboard
```
Storage is a config switch: `STORAGE_MODE=local` (a `./lake` folder) or `s3` (same layout in S3).

## Data
Kaggle "Nifty 50 minute data" collection: 136 NSE indices × 5 timeframes (680 CSVs, ~3 GB of 1-minute
data). This project processes the 1-minute files of 8 indices: Nifty 50, India VIX, Nifty Bank, IT, FMCG,
Pharma, Auto and Metal (~10M rows). Volume is 0 in these index series, so no volume-based metrics are built.
Add an index by adding its name to `INSTRUMENTS` in `config/settings.py`.

## Gold tables
| Table | Grain | What it answers |
|---|---|---|
| `daily_index_metrics` | instrument × day | OHLC, daily return, overnight gap, intraday range, 20-day realized volatility |
| `nifty_vs_vix` | day | Is the options market pricing more volatility than Nifty actually delivers (VIX − realized vol)? Does VIX move against Nifty (rolling 60-day correlation)? |
| `sector_monthly_returns` | instrument × month | Which sectors beat or lag Nifty 50, month by month |

## Run it
```bash
python -m venv venv && venv\Scripts\activate          # Windows (use source venv/bin/activate elsewhere)
pip install -r requirements.txt
pytest                                                 # unit tests, no data needed
copy .env.example .env                                 # defaults to local mode

# put the Kaggle CSVs in data/raw_source/, then:
python -m src.ingestion.land_to_bronze --instruments "NIFTY 50,INDIA VIX" --from-date 2025-01-01   # quick dev slice
python -m src.ingestion.land_to_bronze                 # full run (all configured instruments)
python -m src.transformations.bronze_to_silver
python -m src.transformations.silver_to_gold
python -m src.export.export_gold_csv                   # -> exports/*.csv for Tableau
```
No dataset handy? `python scripts/make_sample_data.py` generates synthetic files with deliberate defects.

## Layout
```
config/settings.py            instruments, storage mode, paths
src/ingestion/                bronze
src/transformations/          silver, gold (pure functions + thin I/O wrappers)
src/export/                   gold -> CSV
src/utils/                    Spark session, data-quality checks, optional Snowflake loader
dags/                         Airflow DAG (optional)
sql/snowflake_setup.sql       optional warehouse stage
tests/                        pytest on tiny in-memory DataFrames
docs/design-decisions.md      the tradeoffs, in writing
```
See [docs/design-decisions.md](docs/design-decisions.md) for partitioning, idempotency and quarantine decisions.
