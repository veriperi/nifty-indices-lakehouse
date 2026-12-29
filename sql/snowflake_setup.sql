-- OPTIONAL stage: load the gold tables into Snowflake (STORAGE_MODE=s3 only).
-- Tableau Public cannot read Snowflake, so the dashboard uses the CSV exports instead;
-- this stage exists to show the warehouse step. Replace <YOUR_BUCKET> and <YOUR_AWS_ROLE_ARN>.

CREATE DATABASE IF NOT EXISTS NIFTY;
CREATE SCHEMA IF NOT EXISTS NIFTY.GOLD;
USE DATABASE NIFTY;
USE SCHEMA GOLD;

CREATE STORAGE INTEGRATION IF NOT EXISTS nifty_s3_integration
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = '<YOUR_AWS_ROLE_ARN>'
  STORAGE_ALLOWED_LOCATIONS = ('s3://<YOUR_BUCKET>/nifty-indices/gold/');

CREATE FILE FORMAT IF NOT EXISTS parquet_format TYPE = PARQUET;

CREATE STAGE IF NOT EXISTS gold_stage
  STORAGE_INTEGRATION = nifty_s3_integration
  URL = 's3://<YOUR_BUCKET>/nifty-indices/gold/'
  FILE_FORMAT = parquet_format;

CREATE TABLE IF NOT EXISTS daily_index_metrics (
  instrument         STRING,
  trade_date         DATE,
  open               FLOAT,
  high               FLOAT,
  low                FLOAT,
  close              FLOAT,
  bar_count          NUMBER,
  daily_return_pct   FLOAT,
  gap_pct            FLOAT,
  intraday_range_pct FLOAT,
  realized_vol_20d   FLOAT
);

CREATE TABLE IF NOT EXISTS nifty_vs_vix (
  trade_date             DATE,
  nifty_close            FLOAT,
  nifty_return_pct       FLOAT,
  nifty_realized_vol_20d FLOAT,
  vix_close              FLOAT,
  vix_change_pct         FLOAT,
  vix_minus_realized_vol FLOAT,
  rolling_corr_60d       FLOAT
);

CREATE TABLE IF NOT EXISTS sector_monthly_returns (
  month                      DATE,
  instrument                 STRING,
  month_close                FLOAT,
  month_return_pct           FLOAT,
  excess_return_vs_nifty_pct FLOAT
);
