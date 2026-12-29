"""
OPTIONAL stage: load the gold tables from S3 into Snowflake via COPY INTO.
Requires STORAGE_MODE=s3 data, the setup in sql/snowflake_setup.sql, and
`pip install snowflake-connector-python`.

Idempotency: TRUNCATE + COPY INTO per table. Gold tables are small (one row per
instrument per day), so a full reload is simpler and safer than incremental MERGE logic.

Run from the project root:  python -m src.utils.load_to_snowflake
"""
import snowflake.connector

from config.settings import SNOWFLAKE_CONFIG

GOLD_TABLES = ["daily_index_metrics", "nifty_vs_vix", "sector_monthly_returns"]


def load_table(cursor, table: str):
    cursor.execute(f"TRUNCATE TABLE IF EXISTS {table}")
    cursor.execute(
        f"""
        COPY INTO {table}
        FROM @gold_stage/{table}/
        FILE_FORMAT = parquet_format
        PATTERN = '.*[.]parquet'
        MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
        """
    )
    print(f"Loaded {table}: {cursor.fetchall()}")


if __name__ == "__main__":
    conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
    try:
        cur = conn.cursor()
        for t in GOLD_TABLES:
            load_table(cur, t)
    finally:
        conn.close()
