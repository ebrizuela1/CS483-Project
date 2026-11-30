from datetime import date, datetime, timezone

import numpy as np
import pytest
from pyspark.sql import functions as F

from tradingcs483.config import DEFAULTS
from tradingcs483.features import BASE_FEATURES, make_features, temporal_partitions
from tradingcs483.spark import calendar_frame
from tradingcs483.lake import daily_from_minutes
from tradingcs483.backtest import daily_portfolio, select_policy

pytestmark = pytest.mark.spark


def daily_fixture(spark):
    cal = calendar_frame(spark, "2024-01-01", "2024-07-01")
    rng = np.random.default_rng(483)
    dates = [r.date for r in cal.select("date").orderBy("date").collect()]
    rows = []
    for symbol in ["AAA", "SPY"]:
        price = 100.0
        for d in dates:
            opening = price * (1 + rng.uniform(-.003, .003))
            close = opening * (1 + rng.uniform(-.02, .02))
            rows.append((symbol, d, opening, max(opening, close)*1.001, min(opening, close)*.999,
                         close, 1000000.0, True))
            price = close
    frame = spark.createDataFrame(rows, "symbol string, date date, open double, high double, low double, close double, volume double, session_valid boolean")
    return frame.join(cal, "date")


def test_features_cannot_see_future_and_labels_do(spark):
    data = daily_fixture(spark)
    cfg = {**DEFAULTS, "symbols": ["AAA", "SPY"]}
    cutoff = date(2024, 5, 1)
    changed = data
    for col in ["open", "high", "low", "close", "volume"]:
        changed = changed.withColumn(col, F.when(F.col("date") > F.lit(cutoff), F.col(col)*3).otherwise(F.col(col)))
    base, altered = make_features(data, cfg), make_features(changed, cfg)
    columns = ["symbol", "date"] + BASE_FEATURES
    a = base.filter((F.col("date") <= F.lit(cutoff)) & F.col("features_ready")).select(columns).orderBy("date").collect()
    b = altered.filter((F.col("date") <= F.lit(cutoff)) & F.col("features_ready")).select(columns).orderBy("date").collect()
    assert a and a == b
    example = base.filter("features_ready").orderBy("date").first()
    future = data.filter((F.col("symbol") == "AAA") & (F.col("date") == example.next_date)).first()
    assert example.target_return == pytest.approx(future.close/future.open - 1)


def test_missing_session_is_not_skipped_in_target(spark):
    data = daily_fixture(spark)
    missing = date(2024, 5, 2)
    data = data.filter(~((F.col("symbol") == "AAA") & (F.col("date") == F.lit(missing))))
    rows = make_features(data, {**DEFAULTS, "symbols": ["AAA", "SPY"]})
    before = rows.filter(F.col("date") == F.lit(date(2024, 5, 1))).first()
    assert before.next_date == missing
    assert before.target_return is None


def test_benchmark_gap_blocks_unreliable_lookbacks(spark):
    data = daily_fixture(spark)
    data = data.filter(~((F.col("symbol") == "SPY") & (F.col("date") == F.lit(date(2024, 5, 2)))))
    frame = make_features(data, {**DEFAULTS, "symbols": ["AAA", "SPY"]})
    assert frame.filter(F.col("date") == F.lit(date(2024, 5, 3))).first().features_ready is False


def test_partition_purges_boundary_crossing_outcomes(spark):
    rows = [(date(2022, 12, 29), date(2022, 12, 30), True),
            (date(2022, 12, 30), date(2023, 1, 3), True),
            (date(2023, 1, 3), date(2023, 1, 4), True)]
    frame = spark.createDataFrame(rows, "date date, next_date date, features_ready boolean")
    parts = temporal_partitions(frame, DEFAULTS)
    assert parts["train"].count() == 1
    assert parts["validation"].count() == 1


def test_exchange_calendar_honors_holidays_and_early_close(spark):
    cal = calendar_frame(spark, "2024-11-25", "2024-12-03")
    assert cal.filter("date = '2024-11-28'").count() == 0
    assert cal.filter("date = '2024-11-29'").first().expected_minutes == 210


def test_intraday_aggregation_excludes_afterhours(spark):
    day = date(2024, 1, 2)
    def dt(minute):
        return datetime(2024, 1, 2, 14, minute, tzinfo=timezone.utc)
    cal = spark.createDataFrame([(day, 0, dt(30), dt(33), 3, date(2024, 1, 3))],
        "date date, session_idx long, session_open timestamp, session_close timestamp, expected_minutes long, next_date date")
    rows = [("AAA", day, dt(m), 100.0, 102.0, 99.0, 101.0, 10.0) for m in (29, 30, 31, 32, 33)]
    bars = spark.createDataFrame(rows, "symbol string, date date, timestamp timestamp, open double, high double, low double, close double, volume double")
    result = daily_from_minutes(bars, cal, DEFAULTS).first()
    assert result.volume == 30 and result.minute_count == 3 and result.session_valid


def test_cash_can_win_validation_and_costs_reach_portfolio(spark):
    predictions = spark.createDataFrame([
        (date(2024, 1, 2), .9, .02, -.01, .03), (date(2024, 1, 3), .9, .02, -.02, .03)
    ], "next_date date, p_up double, prediction double, target_return double, ret_5 double")
    cfg = {**DEFAULTS, "symbols": ["AAA", "SPY"], "min_validation_trades": 1}
    policy, _ = select_policy(predictions, cfg)
    assert policy["enabled"] is False
    sessions = spark.createDataFrame([(date(2024, 1, 2),), (date(2024, 1, 3),), (date(2024, 1, 4),)], "date date")
    portfolio = daily_portfolio(predictions, sessions, cfg, policy).collect()
    assert len(portfolio) == 3
    assert all(row.strategy == 0 for row in portfolio)
    assert portfolio[0].eligible_equal_weight_intraday < -.01
