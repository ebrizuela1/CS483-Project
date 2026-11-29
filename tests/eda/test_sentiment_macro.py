import datetime as dt

import pytest
from pyspark.sql import functions as F

import sentiment_macro as sm

D = dt.date


# ---------------------------------------------------------------- lexicon, pure python


def test_tokenize_matches_documented_rules():
    assert sm.tokenize("Apple's Q3 beat-estimates!") == ["apple", "s", "q", "beat", "estimates"]
    assert sm.tokenize(None) == []


@pytest.mark.parametrize(
    "text, expected",
    [
        ("Apple beats estimates", 1.0),
        ("Shares fell after earnings", -1.0),
        ("Results did not beat estimates", -1.0),
        ("Revenue surged but margins declined", 0.0),
        ("Company holds annual meeting", 0.0),
        ("", 0.0),
        (None, None),
    ],
)
def test_lexicon_score(text, expected):
    assert sm.lexicon_score(text) == expected


def test_negation_window_is_three_tokens():
    assert sm.lexicon_score("not a b beat") == -1.0  # negator 3 back
    assert sm.lexicon_score("not a b c beat") == 1.0  # negator 4 back


def test_lexicons_do_not_overlap():
    assert not sm.POSITIVE_WORDS & sm.NEGATIVE_WORDS
    assert not sm.NEGATORS & (sm.POSITIVE_WORDS | sm.NEGATIVE_WORDS)


def test_ablation_tiers_are_cumulative_and_skip_empty_groups():
    tiers = sm.ablation_tiers(["r1", "r5"], news_cols=["n"], sentiment_macro_cols=["s", "v"])
    assert list(tiers) == ["market", "market+news", "market+news+sentiment_macro"]
    assert tiers["market+news+sentiment_macro"] == ["r1", "r5", "n", "s", "v"]
    with_reports = sm.ablation_tiers(["r1"], ["n"], ["s"], report_cols=["k"])
    assert list(with_reports)[-1] == "market+reports+news+sentiment_macro"


# ---------------------------------------------------------------- lexicon, spark


TEXTS = [
    "Apple beats estimates",
    "Shares fell after earnings",
    "Results did not beat estimates",
    "not a b c beat",
    "Revenue surged, but margins declined!!",
    "   ",
    "",
    "MSFT upgraded; JPM downgraded; XOM soars",
    None,
]


def test_spark_score_matches_python_reference(spark):
    df = spark.createDataFrame([(i, t) for i, t in enumerate(TEXTS)], "id int, t string")
    score, hits = sm.lexicon_sentiment_col(F.col("t"))
    for r in df.select("t", score.alias("s"), hits.alias("h")).orderBy("id").collect():
        assert r.s == sm.lexicon_score(r.t), r


def test_add_lexicon_sentiment_concatenates_and_handles_nulls(spark):
    df = spark.createDataFrame(
        [("Apple beats", "shares fell"), (None, "profit surged"), (None, None)],
        "article_title string, lsa_summary string",
    )
    got = [r.sentiment for r in sm.add_lexicon_sentiment(df).collect()]
    assert got == [0.0, 1.0, None]


# ---------------------------------------------------------------- timing


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("2023-12-15 20:59:00 UTC", D(2023, 12, 15)),  # 15:59 EST
        ("2023-12-15 21:00:00 UTC", D(2023, 12, 16)),  # 16:00 EST, after the close
        ("2023-07-14 19:59:00 UTC", D(2023, 7, 14)),  # 15:59 EDT
        ("2023-07-14 20:00:00 UTC", D(2023, 7, 15)),  # 16:00 EDT
        ("2023-07-14 03:00:00 UTC", D(2023, 7, 14)),  # 23:00 EDT on 7/13, after that close
    ],
)
def test_effective_date_respects_close_and_dst(spark, raw, expected):
    df = spark.createDataFrame([(raw,)], "date string")
    got = df.select(sm.news_effective_date(sm.parse_utc_ntz(F.col("date"))).alias("d")).first().d
    assert got == expected


def test_news_rolls_to_next_session(spark):
    sessions = spark.createDataFrame([(D(2023, 12, 15),), (D(2023, 12, 18),)], "date date")
    news = spark.createDataFrame(
        [("a", "2023-12-15 14:00:00 UTC"), ("b", "2023-12-15 22:00:00 UTC"), ("c", "2023-12-17 12:00:00 UTC"),
         ("d", "2023-12-19 12:00:00 UTC")],
        "id string, date string",
    ).withColumn("ts_utc", sm.parse_utc_ntz(F.col("date")))
    got = {r.id: r.session for r in sm.align_news_to_sessions(news, sessions).collect()}
    assert got == {"a": D(2023, 12, 15), "b": D(2023, 12, 18), "c": D(2023, 12, 18), "d": None}


def test_daily_news_features_window_never_sees_future(spark):
    days = [D(2024, 1, d) for d in (2, 3, 4, 5, 8, 9)]
    panel = spark.createDataFrame([("AAPL", d) for d in days], "ticker string, date date")
    news = spark.createDataFrame(
        [("AAPL", days[1], 1.0), ("AAPL", days[1], 0.0), ("AAPL", days[4], -1.0)],
        "ticker string, session date, sentiment double",
    )
    out = {r.date: r for r in sm.daily_news_features(news, panel, window=2).collect()}
    assert [out[d].news_count_2s for d in days] == [0, 2, 2, 0, 1, 1]
    assert out[days[1]].sent_mean_2s == 0.5
    assert out[days[3]].sent_mean_2s == 0.0 and out[days[3]].has_news_2s == 0
    assert out[days[4]].sent_mean_2s == -1.0


# ---------------------------------------------------------------- macro


def _market(spark, rets, start=D(2018, 1, 1)):
    rows = [(start + dt.timedelta(days=i), r) for i, r in enumerate(rets)]
    return spark.createDataFrame(rows, "date date, mkt_ret double")


def test_market_state_is_backward_looking(spark):
    rets = [0.01 * ((-1) ** i) for i in range(60)]
    base = {r.date: r for r in sm.add_market_state(_market(spark, rets), vol_window=5, trend_window=10).collect()}
    shocked = rets[:]
    shocked[40] = 0.5
    after = {r.date: r for r in sm.add_market_state(_market(spark, shocked), vol_window=5, trend_window=10).collect()}
    cutoff = D(2018, 1, 1) + dt.timedelta(days=40)
    for d, r in base.items():
        if d < cutoff:
            assert after[d].mkt_vol_5 == pytest.approx(r.mkt_vol_5, nan_ok=True)
            assert after[d].mkt_trend_10 == pytest.approx(r.mkt_trend_10, nan_ok=True)
    first = sorted(base)
    assert base[first[8]].mkt_trend_10 is None and base[first[9]].mkt_trend_10 is not None


def test_regime_thresholds_fit_on_train_only(spark):
    rets = [0.01 * ((-1) ** i) * (1 + i % 7) for i in range(400)]
    m = sm.add_market_state(_market(spark, rets, D(2018, 6, 1)), vol_window=5, trend_window=10)
    t1 = sm.fit_vol_regime_thresholds(m, "2018-12-31", "mkt_vol_5")
    noisy = [r if i < 214 else r * 20 for i, r in enumerate(rets)]  # 2019 onward blown up
    m2 = sm.add_market_state(_market(spark, noisy, D(2018, 6, 1)), vol_window=5, trend_window=10)
    assert sm.fit_vol_regime_thresholds(m2, "2018-12-31", "mkt_vol_5") == pytest.approx(t1)
    regimes = sm.apply_vol_regime(m2, t1, "mkt_vol_5").filter("date >= '2019-02-01'")
    assert {r.vol_regime for r in regimes.select("vol_regime").distinct().collect()} == {2}


def test_market_series_falls_back_to_equal_weight(spark):
    panel = spark.createDataFrame(
        [("AAPL", D(2020, 1, 2), 0.02), ("MSFT", D(2020, 1, 2), 0.0)], "ticker string, date date, ret_1d double"
    )
    mkt, source = sm.market_series(panel, "SPY")
    assert source == "equal_weight_universe"
    assert mkt.first().mkt_ret == pytest.approx(0.01)


def test_build_macro_features_reports_columns(spark):
    import random

    random.seed(1)
    rows = [("SPY", D(2017, 1, 1) + dt.timedelta(days=i), random.gauss(0, 0.01)) for i in range(800)]
    panel = spark.createDataFrame(rows, "ticker string, date date, ret_1d double")
    macro, info = sm.build_macro_features(panel, "2018-12-31")
    assert info["market_source"] == "SPY" and info["rate_proxy"] is False
    assert set(info["columns"]) == {"mkt_vol_20", "mkt_trend_200", "vol_regime"}
    lo, hi = info["vol_regime_thresholds_train"].values()
    assert lo < hi
