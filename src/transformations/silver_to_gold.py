"""
Gold layer: business-ready tables built from silver's clean minute bars.
Point a dashboard straight at these.

Tables:
  daily_index_metrics   one row per instrument per trading day: OHLC, return, gap,
                        intraday range, 20-day realized volatility (annualized %)
  nifty_vs_vix          one row per trading day: Nifty vs India VIX. Includes the
                        spread between implied vol (VIX) and Nifty's realized vol, and a
                        rolling 60-day correlation of Nifty returns with VIX changes
  sector_monthly_returns  one row per instrument per month: return, and excess return
                        vs the Nifty 50 benchmark

Only in-session bars feed the daily numbers, which matches how exchanges report daily OHLC.
Volume is not used: the source has volume = 0 for these index series.

Run from the project root:  python -m src.transformations.silver_to_gold
"""
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from config.settings import BENCHMARK, GOLD, SILVER, VOLATILITY_INDEX, lake_path
from src.utils.data_quality import check_row_count_above, check_values_in_range, run_checks
from src.utils.spark_session import get_spark_session

TRADING_DAYS_PER_YEAR = 252


def build_daily_ohlc(session_bars):
    """One row per (instrument, trade_date). min_by/max_by pick the first/last bar of the day."""
    return session_bars.groupBy("instrument", "trade_date").agg(
        F.min_by("open", "event_ts").alias("open"),
        F.max("high").alias("high"),
        F.min("low").alias("low"),
        F.max_by("close", "event_ts").alias("close"),
        F.count("*").alias("bar_count"),
    )


def build_daily_index_metrics(daily_ohlc, vol_window_days: int = 20):
    by_instrument = Window.partitionBy("instrument").orderBy("trade_date")
    prev_close = F.lag("close").over(by_instrument)
    rolling = by_instrument.rowsBetween(-(vol_window_days - 1), 0)

    return (
        daily_ohlc.withColumn("prev_close", prev_close)
        .withColumn("daily_return_pct", (F.col("close") / F.col("prev_close") - 1) * 100)
        .withColumn("log_return", F.log(F.col("close") / F.col("prev_close")))
        .withColumn("gap_pct", (F.col("open") / F.col("prev_close") - 1) * 100)
        .withColumn("intraday_range_pct", (F.col("high") - F.col("low")) / F.col("open") * 100)
        .withColumn(
            f"realized_vol_{vol_window_days}d",
            # Only report once a full window of returns exists; 2-3 returns give a noisy, misleading number.
            F.when(
                F.row_number().over(by_instrument) > vol_window_days,
                F.stddev("log_return").over(rolling) * F.sqrt(F.lit(TRADING_DAYS_PER_YEAR)) * 100,
            ),
        )
        .drop("log_return", "prev_close")
        .orderBy("instrument", "trade_date")
    )


def build_nifty_vs_vix(metrics, benchmark: str = BENCHMARK, vix: str = VOLATILITY_INDEX, corr_window_days: int = 60):
    nifty = metrics.filter(F.col("instrument") == benchmark).select(
        "trade_date",
        F.col("close").alias("nifty_close"),
        F.col("daily_return_pct").alias("nifty_return_pct"),
        F.col("realized_vol_20d").alias("nifty_realized_vol_20d"),
    )
    vix_df = metrics.filter(F.col("instrument") == vix).select(
        "trade_date",
        F.col("close").alias("vix_close"),
        F.col("daily_return_pct").alias("vix_change_pct"),
    )
    rolling = Window.orderBy("trade_date").rowsBetween(-(corr_window_days - 1), 0)
    return (
        nifty.join(vix_df, "trade_date", "inner")
        # Positive spread = options market pricing in more volatility than Nifty has actually realized
        .withColumn("vix_minus_realized_vol", F.col("vix_close") - F.col("nifty_realized_vol_20d"))
        .withColumn(
            f"rolling_corr_{corr_window_days}d",
            F.corr("nifty_return_pct", "vix_change_pct").over(rolling),
        )
        .orderBy("trade_date")
    )


def build_sector_monthly_returns(metrics, benchmark: str = BENCHMARK, volatility_index: str = VOLATILITY_INDEX):
    monthly = (
        metrics.filter(F.col("instrument") != volatility_index)  # VIX is not an investable return series
        .withColumn("month", F.trunc("trade_date", "month"))
        .groupBy("instrument", "month")
        .agg(F.max_by("close", "trade_date").alias("month_close"))
    )
    by_instrument = Window.partitionBy("instrument").orderBy("month")
    with_returns = monthly.withColumn(
        "month_return_pct", (F.col("month_close") / F.lag("month_close").over(by_instrument) - 1) * 100
    )
    bench = with_returns.filter(F.col("instrument") == benchmark).select(
        "month", F.col("month_return_pct").alias("benchmark_return_pct")
    )
    return (
        with_returns.join(bench, "month", "left")
        .withColumn("excess_return_vs_nifty_pct", F.col("month_return_pct") - F.col("benchmark_return_pct"))
        .drop("benchmark_return_pct")
        .orderBy("instrument", "month")
    )


def silver_to_gold(spark):
    silver = spark.read.parquet(lake_path(SILVER, "minute_bars"))
    session_bars = silver.filter(F.col("in_session"))

    daily_ohlc = build_daily_ohlc(session_bars)
    metrics = build_daily_index_metrics(daily_ohlc).cache()

    run_checks(
        metrics,
        [
            (check_row_count_above, (metrics, 1)),
            (check_values_in_range, (metrics, "close", 0.0001, 10_000_000)),
        ],
        stage_name="gold_daily_index_metrics",
    )

    tables = {
        "daily_index_metrics": metrics,
        "nifty_vs_vix": build_nifty_vs_vix(metrics),
        "sector_monthly_returns": build_sector_monthly_returns(metrics),
    }
    for name, df in tables.items():
        out = lake_path(GOLD, name)
        df.coalesce(1).write.mode("overwrite").parquet(out)  # small tables: one file each
        print(f"Gold written: {name} -> {out}")
    metrics.unpersist()


if __name__ == "__main__":
    spark = get_spark_session("lake-silver-to-gold")
    silver_to_gold(spark)
    spark.stop()
