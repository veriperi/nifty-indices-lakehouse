"""
Silver layer: where the real cleaning happens.

Responsibilities:
  1. Parse the raw date string into a proper timestamp
  2. Route rows failing sanity checks to a quarantine table instead of silently
     dropping them, so every exclusion is visible and auditable
  3. De-duplicate the valid rows per (instrument, event_ts). If the same bar shows up
     in several bronze landings (overlapping drops, source corrections), the most
     recently ingested version wins, so the pipeline self-heals from source corrections.
  4. Flag each bar as in-session (NSE 09:15-15:30 IST) or not
  5. Read the FULL bronze history every run, because dedup needs to see across
     ingestion dates

Partitioned by (instrument, year). Partitioning by day would create ~20k tiny
directories for 8 instruments x 10 years -- the classic small-files problem.

Run from the project root:  python -m src.transformations.bronze_to_silver
"""
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from config.settings import BRONZE, MARKET_CLOSE, MARKET_OPEN, SILVER, lake_path
from src.utils.data_quality import check_no_duplicate_keys, check_row_count_above, run_checks
from src.utils.spark_session import get_spark_session


def clean_minute_bars(bronze):
    """Pure transformation (no I/O) so it can be unit-tested. Returns (clean, quarantined).

    Order matters: validate first, THEN de-duplicate the valid rows. Otherwise a corrupt row
    sharing a timestamp with a good one could win the de-dup and the good row would be lost.
    """
    time_of_day = F.date_format("event_ts", "HH:mm:ss")
    flagged = (
        bronze.withColumn("event_ts", F.to_timestamp("date", "yyyy-MM-dd HH:mm:ss"))
        .withColumn("trade_date", F.to_date("event_ts"))
        .withColumn("year", F.year("event_ts"))
        .withColumn("in_session", (time_of_day >= F.lit(MARKET_OPEN)) & (time_of_day <= F.lit(MARKET_CLOSE)))
        .withColumn(
            "_quarantine_reason",
            F.when(F.col("event_ts").isNull(), "unparsed_timestamp")
            .when(
                F.col("open").isNull() | F.col("high").isNull() | F.col("low").isNull() | F.col("close").isNull(),
                "null_price",
            )
            .when(F.col("high") < F.col("low"), "high_below_low")
            .when((F.col("close") <= 0) | (F.col("open") <= 0), "non_positive_price")
            .otherwise(F.lit(None).cast("string")),
        )
    )
    quarantined = flagged.filter(F.col("_quarantine_reason").isNotNull())
    valid = flagged.filter(F.col("_quarantine_reason").isNull()).drop("_quarantine_reason", "date")

    # Latest ingestion wins for the same instrument + timestamp. This also removes exact duplicates.
    latest_first = Window.partitionBy("instrument", "event_ts").orderBy(
        F.col("ingestion_date").desc(), F.col("_ingested_at").desc()
    )
    clean = valid.withColumn("_rn", F.row_number().over(latest_first)).filter(F.col("_rn") == 1).drop("_rn")
    return clean, quarantined


def bronze_to_silver(spark):
    bronze = spark.read.parquet(lake_path(BRONZE, "minute_bars_raw"))
    clean, quarantined = clean_minute_bars(bronze)
    clean = clean.cache()

    run_checks(
        clean,
        [
            (check_row_count_above, (clean, 1)),
            (check_no_duplicate_keys, (clean, ["instrument", "event_ts"])),
        ],
        stage_name="silver_clean",
    )

    quarantine_count = quarantined.count()
    quarantine_path = lake_path(SILVER, "_quarantine")
    if quarantine_count > 0:
        print(f"WARNING: {quarantine_count} rows quarantined -> {quarantine_path}")
        quarantined.write.mode("overwrite").parquet(quarantine_path)
    else:
        print("No rows quarantined.")

    out = lake_path(SILVER, "minute_bars")
    clean.write.mode("overwrite").partitionBy("instrument", "year").parquet(out)
    print(f"Silver written: {clean.count()} clean rows -> {out}")
    clean.unpersist()


if __name__ == "__main__":
    spark = get_spark_session("lake-bronze-to-silver")
    bronze_to_silver(spark)
    spark.stop()
