import datetime as dt

import pytest
from pyspark.sql import functions as F

import eda_lib as el

D = dt.date
PCOLS = "date string, volume string, open string, high string, low string, close string, adj_close string, ticker string"


def _prices(spark, rows):
    return spark.createDataFrame(rows, PCOLS)


def test_clean_prices_dedupes_casts_and_flags(spark):
    rows = [
        ("2020-01-02", "100", "10", "11", "9", "10.5", "10.5", "AAPL"),
        ("2020-01-02", None, "10", "11", "9", "10.5", "10.5", "AAPL"),  # less complete duplicate
        ("2020-01-03", "100", "n/a", "11", "9", "10.5", "10.5", "AAPL"),  # unparseable open
        ("2020-01-06", "100", "10", "9", "11", "10", "10", "AAPL"),  # high < low
        ("2020-01-06", "100", "10", "11", "9", "10", "10", "ZZZT"),  # outside universe
        ("garbage", "100", "10", "11", "9", "10", "10", "AAPL"),
    ]
    out = {r.date: r for r in el.clean_prices(_prices(spark, rows), tickers=["AAPL"]).collect()}
    assert sorted(out) == [D(2020, 1, 2), D(2020, 1, 3), D(2020, 1, 6)]
    assert out[D(2020, 1, 2)].volume == 100.0
    assert out[D(2020, 1, 3)].open is None
    assert out[D(2020, 1, 6)].bad_bar and out[D(2020, 1, 6)].close is None


def test_price_features_are_backward_looking(spark):
    rows = [(f"2020-01-{d:02d}", str(100 * d), "10", "11", "9", str(10 + d / 10), str(10 + d / 10), "AAPL")
            for d in range(1, 31)]
    feats = {r.date: r for r in el.build_price_features(el.clean_prices(_prices(spark, rows))).collect()}
    day22 = feats[D(2020, 1, 22)]
    assert day22.rel_volume_20 == pytest.approx(2200 / (100 * sum(range(2, 22)) / 20))  # days 2..21, not 22
    assert day22.next_oc_ret == pytest.approx(feats[D(2020, 1, 23)].oc_ret)
    assert feats[D(2020, 1, 1)].ret_1d is None


def test_suspect_return_is_nulled(spark):
    rows = [("2020-01-01", "1", "10", "11", "9", "10", "10", "X"), ("2020-01-02", "1", "30", "31", "29", "30", "30", "X")]
    r = [x for x in el.build_price_features(el.clean_prices(_prices(spark, rows))).collect() if x.date == D(2020, 1, 2)][0]
    assert r.suspect_return and r.ret_1d is None


def test_outlier_bounds_use_train_only_and_flag(spark):
    rows = [(D(2018, 1, 1) + dt.timedelta(days=i), float(i % 10)) for i in range(200)]
    rows += [(D(2022, 1, 1), 1000.0)]
    df = spark.createDataFrame(rows, "date date, x double").withColumn("split", el.split_col(F.col("date"), 2018, 2020, 2023))
    b = el.fit_outlier_bounds(df, ["x"], F.col("split") == "train")
    assert b["x"]["q3"] <= 9 and b["x"]["iqr_hi"] < 1000  # the 2022 spike did not move the fences
    counts = el.outlier_counts(el.flag_outliers(df, b), ["x"])
    test_row = [c for c in counts if c["split"] == "test"][0]
    assert test_row["iqr_outliers"] == 1 and test_row["z_outliers"] == 1
    assert [c for c in counts if c["split"] == "train"][0]["iqr_outliers"] == 0


def test_impute_scale_fit_on_train(spark):
    df = spark.createDataFrame(
        [("train", 1.0), ("train", 3.0), ("train", None), ("test", 100.0), ("test", None)], "split string, x double"
    )
    p = el.fit_impute_scale(df, ["x"], F.col("split") == "train")
    assert p["x"]["median"] in (1.0, 3.0)  # percentile_approx returns an observed value
    out = el.apply_impute_scale(df, p).filter("split = 'test' and x is null").first()
    assert out.x__was_null and out.x_z == pytest.approx((p["x"]["median"] - p["x"]["mean"]) / p["x"]["std"])


def test_summary_stats_and_correlation(spark):
    df = spark.createDataFrame([(float(i), 2.0 * i, float(-i)) for i in range(1, 101)], "a double, b double, c double")
    s = {r["feature"]: r for r in el.summary_stats(df, ["a"])}
    assert s["a"]["mean"] == pytest.approx(50.5) and s["a"]["min"] == 1 and s["a"]["max"] == 100
    assert 24 <= s["a"]["q1"] <= 26 and 74 <= s["a"]["q3"] <= 76
    m = el.correlation_matrix(df, ["a", "b", "c"])
    assert m[0][1] == pytest.approx(1.0) and m[0][2] == pytest.approx(-1.0) and m[2][0] == m[0][2]


def test_synthetic_tables_trip_every_diagnostic(spark):
    prices_raw, news_raw = el.synthetic_raw(spark)
    assert el.schema_report(prices_raw, "prices_raw")["missing_columns"] == []
    dups = el.price_duplicates(prices_raw)
    assert dups["duplicate_ticker_date_keys"] == 3 and dups["exact_duplicate_extra_rows"] == 3
    prof = el.integrity_profile(prices_raw, "prices_raw")[0]
    assert prof["bad_parse_rate"]["open"] > 0 and prof["null_rate"]["volume"] > 0
    nd = el.news_duplicates(news_raw.filter(F.col("stock_symbol").isNotNull()))
    assert nd["hashes_in_both_sources"] == 600 and nd["duplicate_url_extra_rows"] == 600
    news_prof = {p["group"]: p for p in el.integrity_profile(news_raw, "news_raw", "source")}
    assert sum(p["bad_parse_rate"]["date"] for p in news_prof.values()) > 0
