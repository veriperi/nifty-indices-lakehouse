"""
Export the gold tables to CSV files for Tableau Public.

Tableau Public cannot connect live to Snowflake/S3 -- it reads files (CSV, Excel) or
Google Sheets. Gold tables are small (one row per instrument per day), so exporting them
is cheap. Uses the stdlib csv module on purpose: Spark 3.5's toPandas() is unreliable with pandas 3.x.

Run from the project root:  python -m src.export.export_gold_csv
Output: ./exports/<table>.csv
"""
import csv
import os

from config.settings import EXPORT_DIR, GOLD, lake_path
from src.utils.spark_session import get_spark_session

GOLD_TABLES = ["daily_index_metrics", "nifty_vs_vix", "sector_monthly_returns"]


def export_table(spark, table: str) -> int:
    df = spark.read.parquet(lake_path(GOLD, table))
    columns = df.columns
    os.makedirs(EXPORT_DIR, exist_ok=True)
    out_path = os.path.join(EXPORT_DIR, f"{table}.csv")
    rows = df.collect()  # tiny: tens of thousands of rows at most
    with open(out_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        for row in rows:
            writer.writerow(["" if v is None else v for v in row])
    return len(rows)


if __name__ == "__main__":
    spark = get_spark_session("lake-export-gold-csv")
    for t in GOLD_TABLES:
        n = export_table(spark, t)
        print(f"Exported {t}: {n} rows -> {EXPORT_DIR}")
    spark.stop()
