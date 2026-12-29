"""
Central config. Everything downstream imports from here instead of reading
os.environ directly, so there is exactly one place that knows about env vars.

STORAGE_MODE=local  -> bronze/silver/gold live in ./lake on your disk (develop here first)
STORAGE_MODE=s3     -> same layout under s3a://<bucket>/<prefix>/ (final version)
Switching is a config change only; no job code changes.
"""
import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

PROJECT_ROOT = Path(__file__).resolve().parents[1]

STORAGE_MODE = os.environ.get("STORAGE_MODE", "local").lower()  # "local" | "s3"

# ---- Source data ---------------------------------------------------------
RAW_SOURCE_DIR = os.environ.get("RAW_SOURCE_DIR", str(PROJECT_ROOT / "data" / "raw_source"))

# Instruments to run through the pipeline. Each name is the filename stem of
# "<name>_minute.csv" in RAW_SOURCE_DIR. The dataset has 136 indices; these 8
# keep the dashboard readable. Add a name here to add an instrument -- nothing else changes.
BENCHMARK = "NIFTY 50"
VOLATILITY_INDEX = "INDIA VIX"
SECTOR_INDICES = [
    "NIFTY BANK",
    "NIFTY IT",
    "NIFTY FMCG",
    "NIFTY PHARMA",
    "NIFTY AUTO",
    "NIFTY METAL",
]
INSTRUMENTS = [BENCHMARK, VOLATILITY_INDEX] + SECTOR_INDICES


def source_file(instrument: str) -> str:
    """Path to the 1-minute CSV for an instrument (forward slashes work for Spark on Windows too)."""
    return (Path(RAW_SOURCE_DIR) / f"{instrument}_minute.csv").resolve().as_posix()


# ---- Lake storage --------------------------------------------------------
AWS_ACCESS_KEY_ID = os.environ.get("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY")
AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
S3_BUCKET = os.environ.get("S3_BUCKET")
S3_ROOT_PREFIX = os.environ.get("S3_ROOT_PREFIX", "nifty-indices")

LOCAL_LAKE_DIR = os.environ.get("LOCAL_LAKE_DIR", str(PROJECT_ROOT / "lake"))

BRONZE = "bronze"
SILVER = "silver"
GOLD = "gold"


def lake_path(layer: str, *parts: str) -> str:
    """Path for a table inside a layer, e.g. lake_path(SILVER, 'minute_bars')."""
    suffix = "/".join(str(p) for p in parts)
    if STORAGE_MODE == "s3":
        base = f"s3a://{S3_BUCKET}/{S3_ROOT_PREFIX}/{layer}"
    else:
        base = (Path(LOCAL_LAKE_DIR) / layer).resolve().as_posix()
    return f"{base}/{suffix}" if suffix else base


EXPORT_DIR = os.environ.get("EXPORT_DIR", str(PROJECT_ROOT / "exports"))

# ---- Snowflake (optional stage) -----------------------------------------
SNOWFLAKE_CONFIG = {
    "account": os.environ.get("SNOWFLAKE_ACCOUNT"),
    "user": os.environ.get("SNOWFLAKE_USER"),
    "password": os.environ.get("SNOWFLAKE_PASSWORD"),
    "warehouse": os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
    "database": os.environ.get("SNOWFLAKE_DATABASE", "NIFTY"),
    "schema": os.environ.get("SNOWFLAKE_SCHEMA", "GOLD"),
    "role": os.environ.get("SNOWFLAKE_ROLE", "SYSADMIN"),
}

# NSE cash-market session (IST). Used to flag in-session vs other minute bars in silver.
MARKET_OPEN = "09:15:00"
MARKET_CLOSE = "15:30:00"
