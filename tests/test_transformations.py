"""
Unit tests for pure transformation logic on tiny in-memory DataFrames.
No S3 / Snowflake / source files needed. Run from the project root:  pytest
"""
from datetime import date, datetime

import pytest
from pyspark.sql import SparkSession

from src.transformations.bronze_to_silver import clean_minute_bars
from src.transformations.silver_to_gold import (
    build_daily_index_metrics,
    build_daily_ohlc,
    build_nifty_vs_vix,
    build_sector_monthly_returns,
)


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[2]")
        .appName("test-lake")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "Asia/Kolkata")
        .getOrCreate()
    )
    yield s
    s.stop()


BRONZE_COLS = ["date", "open", "high", "low", "close", "volume", "instrument", "ingestion_date", "_ingested_at"]


def bronze_df(spark, rows):
    return spark.createDataFrame(rows, BRONZE_COLS)


# ---------------- silver ----------------
def test_silver_latest_ingestion_wins_per_instrument(spark):
    ts = datetime(2026, 1, 1, 12, 0)
    rows = [
        ("2025-01-06 09:15:00", 100.0, 101.0, 99.0, 100.5, 0, "NIFTY 50", "2026-01-01", ts),
        ("2025-01-06 09:15:00", 100.0, 101.0, 99.0, 100.9, 0, "NIFTY 50", "2026-01-08", ts),  # correction, newer drop
        ("2025-01-06 09:15:00", 50.0, 51.0, 49.0, 50.5, 0, "INDIA VIX", "2026-01-01", ts),  # same ts, other instrument
    ]
    clean, quarantined = clean_minute_bars(bronze_df(spark, rows))
    result = {r["instrument"]: r["close"] for r in clean.collect()}
    assert result == {"NIFTY 50": 100.9, "INDIA VIX": 50.5}  # different instruments are NOT duplicates of each other
    assert quarantined.count() == 0


def test_silver_quarantines_bad_rows_and_flags_session(spark):
    ts = datetime(2026, 1, 1, 12, 0)
    rows = [
        ("2025-01-06 09:15:00", 100.0, 101.0, 99.0, 100.0, 0, "NIFTY 50", "2026-01-01", ts),  # good, in session
        ("2025-01-06 08:30:00", 100.0, 101.0, 99.0, 100.0, 0, "NIFTY 50", "2026-01-01", ts),  # good, pre-market
        ("2025-01-06 10:00:00", 100.0, 90.0, 95.0, 96.0, 0, "NIFTY 50", "2026-01-01", ts),  # high < low
        ("garbage", 100.0, 101.0, 99.0, 100.0, 0, "NIFTY 50", "2026-01-01", ts),  # bad timestamp
        ("2025-01-06 11:00:00", 100.0, 101.0, 99.0, -5.0, 0, "NIFTY 50", "2026-01-01", ts),  # negative close
    ]
    clean, quarantined = clean_minute_bars(bronze_df(spark, rows))
    flags = {r["event_ts"].strftime("%H:%M"): r["in_session"] for r in clean.collect()}
    assert flags == {"09:15": True, "08:30": False}
    reasons = sorted(r["_quarantine_reason"] for r in quarantined.collect())
    assert reasons == ["high_below_low", "non_positive_price", "unparsed_timestamp"]


# ---------------- gold ----------------
def minute_bars(spark, rows):
    return spark.createDataFrame(rows, ["instrument", "trade_date", "event_ts", "open", "high", "low", "close"])


def test_daily_ohlc_takes_first_open_last_close(spark):
    d = date(2025, 1, 6)
    rows = [
        ("NIFTY 50", d, datetime(2025, 1, 6, 9, 16), 102.0, 108.0, 101.0, 107.0),  # deliberately out of order
        ("NIFTY 50", d, datetime(2025, 1, 6, 9, 15), 100.0, 105.0, 99.0, 102.0),
        ("NIFTY 50", d, datetime(2025, 1, 6, 15, 29), 107.0, 110.0, 106.0, 109.0),
    ]
    r = build_daily_ohlc(minute_bars(spark, rows)).collect()
    assert len(r) == 1
    assert (r[0]["open"], r[0]["high"], r[0]["low"], r[0]["close"], r[0]["bar_count"]) == (100.0, 110.0, 99.0, 109.0, 3)


def daily(spark, rows):
    return spark.createDataFrame(rows, ["instrument", "trade_date", "open", "high", "low", "close", "bar_count"])


def test_daily_metrics_return_and_gap_are_per_instrument(spark):
    rows = [
        ("NIFTY 50", date(2025, 1, 6), 100.0, 102.0, 99.0, 100.0, 375),
        ("NIFTY 50", date(2025, 1, 7), 101.0, 111.0, 100.0, 110.0, 375),
        ("INDIA VIX", date(2025, 1, 6), 10.0, 11.0, 9.0, 10.0, 375),
        ("INDIA VIX", date(2025, 1, 7), 10.0, 21.0, 10.0, 20.0, 375),
    ]
    m = {(r["instrument"], r["trade_date"]): r for r in build_daily_index_metrics(daily(spark, rows)).collect()}
    day2 = m[("NIFTY 50", date(2025, 1, 7))]
    assert day2["daily_return_pct"] == pytest.approx(10.0)  # 100 -> 110
    assert day2["gap_pct"] == pytest.approx(1.0)  # open 101 vs prev close 100
    assert m[("NIFTY 50", date(2025, 1, 6))]["daily_return_pct"] is None  # first day has no prior close
    assert m[("INDIA VIX", date(2025, 1, 7))]["daily_return_pct"] == pytest.approx(100.0)  # not contaminated by Nifty


def test_nifty_vs_vix_joins_on_date_and_computes_spread(spark):
    days = [date(2025, 1, d) for d in (6, 7, 8, 9, 10)]
    nifty_close = [100.0, 102.0, 99.0, 103.0, 100.0]  # up, down, up, down
    vix_close = [15.0, 13.0, 16.0, 12.0, 15.0]  # moves opposite to Nifty each day
    rows = [("NIFTY 50", d, c, c, c, c, 375) for d, c in zip(days, nifty_close)]
    rows += [("INDIA VIX", d, c, c, c, c, 375) for d, c in zip(days, vix_close)]
    metrics = build_daily_index_metrics(daily(spark, rows))
    out = build_nifty_vs_vix(metrics, corr_window_days=4).orderBy("trade_date").collect()
    assert len(out) == 5
    last = out[-1]
    assert last["nifty_close"] == 100.0 and last["vix_close"] == 15.0
    assert last["rolling_corr_4d"] < -0.9  # Nifty and VIX move opposite -> strongly negative correlation
    # Only 5 days of history, so the 20-day realized vol (and the spread built on it) is deliberately null
    assert last["nifty_realized_vol_20d"] is None and last["vix_minus_realized_vol"] is None


def test_sector_excess_return_vs_benchmark(spark):
    rows = [
        ("NIFTY 50", date(2025, 1, 31), 100.0, 100.0, 100.0, 100.0, 375),
        ("NIFTY 50", date(2025, 2, 28), 110.0, 110.0, 110.0, 110.0, 375),  # +10%
        ("NIFTY IT", date(2025, 1, 31), 200.0, 200.0, 200.0, 200.0, 375),
        ("NIFTY IT", date(2025, 2, 28), 240.0, 240.0, 240.0, 240.0, 375),  # +20%
        ("INDIA VIX", date(2025, 1, 31), 15.0, 15.0, 15.0, 15.0, 375),
        ("INDIA VIX", date(2025, 2, 28), 20.0, 20.0, 20.0, 20.0, 375),
    ]
    metrics = build_daily_index_metrics(daily(spark, rows))
    out = build_sector_monthly_returns(metrics).collect()
    assert {r["instrument"] for r in out} == {"NIFTY 50", "NIFTY IT"}  # VIX excluded
    it_feb = [r for r in out if r["instrument"] == "NIFTY IT" and r["month"] == date(2025, 2, 1)][0]
    assert it_feb["month_return_pct"] == pytest.approx(20.0)
    assert it_feb["excess_return_vs_nifty_pct"] == pytest.approx(10.0)
