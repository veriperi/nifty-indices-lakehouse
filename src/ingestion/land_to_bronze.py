"""
Bronze layer: land the raw 1-minute CSVs into the lake with minimal changes.
This is the audit trail / replay source, so we do NOT clean or dedupe here.

Responsibilities:
  1. Enforce an explicit schema on read (fail fast if source columns drift)
  2. Tag every row with the instrument (from the filename), plus ingestion metadata
  3. Write partitioned by (ingestion_date, instrument), so re-running on a new
     data drop never overwrites an earlier landing

Run from the project root:
    python -m src.ingestion.land_to_bronze
    python -m src.ingestion.land_to_bronze --instruments "NIFTY 50,INDIA VIX" --from-date 2025-01-01   # quick dev slice
"""
import argparse
import os
from datetime import date

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from config.settings import BRONZE, INSTRUMENTS, lake_path, source_file
from src.utils.data_quality import check_no_nulls_in, check_row_count_above, run_checks
from src.utils.spark_session import get_spark_session

# Explicit schema instead of inferSchema: if a future drop renames a column or
# changes a type, this fails/produces visible nulls at read time instead of
# silently corrupting stages downstream. `date` stays a raw string; silver parses it.
RAW_SCHEMA = StructType(
    [
        StructField("date", StringType(), True),
        StructField("open", DoubleType(), True),
        StructField("high", DoubleType(), True),
        StructField("low", DoubleType(), True),
        StructField("close", DoubleType(), True),
        StructField("volume", LongType(), True),
    ]
)


def read_instrument(spark, instrument: str, from_date: str | None = None):
    path = source_file(instrument)
    if not os.path.exists(path):
        raise FileNotFoundError(f"Missing source file for '{instrument}': {path}")
    df = spark.read.option("header", True).schema(RAW_SCHEMA).csv(path)
    if from_date:  # dev-only slice; ISO date strings compare correctly as text
        df = df.filter(F.col("date") >= from_date)
    return df.withColumn("instrument", F.lit(instrument))


def land_to_bronze(spark, instruments: list[str], ingestion_date: str, from_date: str | None = None):
    frames = [read_instrument(spark, name, from_date) for name in instruments]
    df = frames[0]
    for other in frames[1:]:
        df = df.unionByName(other)

    tagged = (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("ingestion_date", F.lit(ingestion_date))
        .cache()
    )

    run_checks(
        tagged,
        [
            (check_row_count_above, (tagged, 1)),
            (check_no_nulls_in, (tagged, ["date", "close", "instrument"])),
        ],
        stage_name="bronze_ingest",
    )

    # Dynamic partition overwrite (set in spark_session): re-running today only replaces
    # today's ingestion_date partitions; earlier landings are untouched.
    (
        tagged.write.mode("overwrite")
        .partitionBy("ingestion_date", "instrument")
        .parquet(lake_path(BRONZE, "minute_bars_raw"))
    )
    print(f"Bronze written: {tagged.count()} rows, {len(instruments)} instruments -> {lake_path(BRONZE, 'minute_bars_raw')}")
    tagged.unpersist()


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--instruments", help="Comma-separated override of the configured instruments")
    p.add_argument("--from-date", help="Dev slice: only rows with date >= YYYY-MM-DD")
    return p.parse_args()


if __name__ == "__main__":
    args = parse_args()
    chosen = [s.strip() for s in args.instruments.split(",")] if args.instruments else INSTRUMENTS
    spark = get_spark_session("lake-land-to-bronze")
    land_to_bronze(spark, chosen, ingestion_date=date.today().isoformat(), from_date=args.from_date)
    spark.stop()
