"""News sentiment and market regime features with no lookahead.

Lives next to config.py so Databricks notebooks can `import sentiment_macro`
the same way they import config (src/ was removed for that reason).

Everything on the default path is native Spark SQL (no Python UDFs), so it runs
unchanged on local Spark, Databricks Connect, and serverless notebooks.

Timing rules
- A news item published at or after 16:00 New York time belongs to the next
  session, before 16:00 it belongs to that day's session (or the next one if
  the day is not a session). Features for session t then only use news that was
  public before the open of t+1, which is when the open-to-close target starts.
- Rolling windows end at the current row, never after it.
- Anything fitted (regime thresholds) is fitted on train rows only and then
  applied to every split.
"""

from __future__ import annotations

import re
from collections import OrderedDict

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# Lexicon
# A compact finance lexicon in the spirit of Loughran-McDonald, tuned for
# headlines. Words that are ambiguous in finance text ("risk", "fine",
# "default", "top", "won") are left out on purpose.
# ---------------------------------------------------------------------------

POSITIVE_WORDS = frozenset(
    """
    beat beats exceeded exceeds exceed outperform outperformed outperforms upgrade upgraded upgrades
    strong stronger strength growth grew gain gains gained profit profits profitable profitability
    record surge surged surges rally rallied rallies rise rises rose soar soared soars jump jumped
    jumps boost boosted boosts improve improved improves improvement positive optimistic bullish
    upside raised robust success successful expand expanded expansion buyback breakthrough
    momentum rebound rebounded recover recovered recovery accelerate accelerating favorable
    opportunity opportunities achieve achieved approval approved
    """.split()
)

NEGATIVE_WORDS = frozenset(
    """
    miss missed misses downgrade downgraded downgrades weak weaker weakness loss losses lost lose
    decline declined declines drop dropped drops fall falls fell plunge plunged plunges slump
    slumped tumble tumbled sink sank crash crashed bearish downside cut cuts lawsuit litigation
    probe investigation fraud recall recalls layoff layoffs bankruptcy concern concerns warning
    warns warned penalty slowdown recession underperform underperformed disappoint disappointing
    disappointed lowered headwind headwinds shortfall deficit negative pessimistic selloff
    struggle struggles struggling delay delayed delays halt halted worst worse worsen adverse
    impairment writedown downturn scandal breach sued
    """.split()
)

# "don't" tokenizes to "don" "t", so the stems are listed
NEGATORS = frozenset("not no never neither nor without hardly barely cannot don doesn didn isn wasn aren weren".split())
NEGATION_WINDOW = 3

assert not POSITIVE_WORDS & NEGATIVE_WORDS, "a word cannot be both positive and negative"

_NON_ALPHA = "[^A-Za-z ]"


def tokenize(text: str | None) -> list[str]:
    """Same tokenizer as the Spark expression: keep letters and spaces, lowercase, split on whitespace."""
    if text is None:
        return []
    return re.sub(_NON_ALPHA, " ", text).lower().split()


def lexicon_score(text: str | None) -> float | None:
    """Pure Python reference for `lexicon_sentiment_col`, used by tests and small local checks.

    score = (sum of +1/-1 hits, flipped when a negator is in the previous 3 tokens) / number of hits
    so it lies in [-1, 1]; 0.0 when no lexicon word appears; None when text is None.
    """
    if text is None:
        return None
    tokens = tokenize(text)
    net, hits = 0, 0
    for i, t in enumerate(tokens):
        polarity = 1 if t in POSITIVE_WORDS else -1 if t in NEGATIVE_WORDS else 0
        if polarity == 0:
            continue
        hits += 1
        if NEGATORS.intersection(tokens[max(0, i - NEGATION_WINDOW) : i]):
            polarity = -polarity
        net += polarity
    return net / hits if hits else 0.0


def _array_lit(words) -> Column:
    return F.array(*[F.lit(w) for w in sorted(words)])


def tokens_col(text: Column) -> Column:
    split = F.split(F.lower(F.regexp_replace(text, _NON_ALPHA, " ")), r"\s+")
    return F.filter(split, lambda t: t != F.lit(""))


def lexicon_sentiment_col(text: Column) -> tuple[Column, Column]:
    """Native Spark version of `lexicon_score`. Returns (score, hits) columns."""
    pos, neg, negators = _array_lit(POSITIVE_WORDS), _array_lit(NEGATIVE_WORDS), _array_lit(NEGATORS)
    tok = tokens_col(text)

    def signed(t, i):
        polarity = F.when(F.array_contains(pos, t), 1).when(F.array_contains(neg, t), -1).otherwise(0)
        start = F.greatest(F.lit(0), i - NEGATION_WINDOW)
        before = F.slice(tok, start + 1, i - start)  # tokens [i-3, i), length 0 at i = 0
        return F.when(F.arrays_overlap(before, negators), -polarity).otherwise(polarity)

    net = F.aggregate(F.transform(tok, signed), F.lit(0), lambda acc, x: acc + x)
    hits = F.size(F.filter(tok, lambda t: F.array_contains(pos, t) | F.array_contains(neg, t)))
    score = F.when(text.isNull(), F.lit(None)).otherwise(
        F.when(hits > 0, net.cast("double") / hits).otherwise(F.lit(0.0))
    )
    return score, F.when(text.isNull(), F.lit(None)).otherwise(hits)


def add_lexicon_sentiment(
    df: DataFrame, text_cols=("article_title", "lsa_summary"), out_col: str = "sentiment"
) -> DataFrame:
    """Score the concatenation of `text_cols` (nulls skipped). Adds `out_col` and `out_col`_hits."""
    present = [c for c in text_cols if c in df.columns]
    if not present:
        raise ValueError(f"none of {text_cols} are in the dataframe")
    text = F.concat_ws(" ", *[F.col(c) for c in present])
    text = F.when(F.length(text) > 0, text)  # all parts null -> null, not ""
    score, hits = lexicon_sentiment_col(text)
    return df.withColumn(out_col, score).withColumn(f"{out_col}_hits", hits)


def add_finbert_sentiment(
    df: DataFrame,
    text_col: str = "article_title",
    out_col: str = "sentiment_finbert",
    model_name: str = "ProsusAI/finbert",
    batch_size: int = 32,
) -> DataFrame:
    """Optional FinBERT score, P(positive) - P(negative), as a pandas UDF.

    Needs `transformers` and `torch` on the executors (a Databricks ML runtime, or
    `%pip install transformers torch` on serverless). Slow on CPU, so filter to the
    universe and to headlines before calling it. The lexicon score is the default.
    """
    import pandas as pd
    from pyspark.sql.functions import pandas_udf

    @pandas_udf("double")
    def finbert(texts: pd.Series) -> pd.Series:
        from transformers import pipeline  # imported on the executor

        clf = pipeline("text-classification", model=model_name, top_k=None, truncation=True)
        out = []
        for i in range(0, len(texts), batch_size):
            batch = texts.iloc[i : i + batch_size].fillna("").tolist()
            for text, scores in zip(batch, clf(batch)):
                if not text:
                    out.append(None)
                    continue
                p = {s["label"].lower(): s["score"] for s in scores}
                out.append(p.get("positive", 0.0) - p.get("negative", 0.0))
        return pd.Series(out, dtype="float64")

    return df.withColumn(out_col, finbert(F.col(text_col)))


# ---------------------------------------------------------------------------
# Aligning news to trading sessions
# ---------------------------------------------------------------------------

MARKET_TZ = "America/New_York"
CLOSE_HOUR = 16


def parse_utc_ntz(raw: Column) -> Column:
    """'2023-12-16 23:00:00 UTC' -> TIMESTAMP_NTZ holding the UTC wall clock.

    NTZ keeps the result independent of the Spark session time zone, which is
    UTC on serverless but the laptop's zone locally.
    """
    return F.regexp_replace(F.trim(raw), r"\s*UTC$", "").try_cast("timestamp_ntz")  # malformed -> null


def news_effective_date(ts_utc_ntz: Column, cutoff_hour: int = CLOSE_HOUR) -> Column:
    """Calendar date in New York on which the item can first be traded on."""
    ny = F.convert_timezone(F.lit("UTC"), F.lit(MARKET_TZ), ts_utc_ntz)
    day = F.to_date(ny)
    return F.when(F.hour(ny) >= cutoff_hour, F.date_add(day, 1)).otherwise(day)


def day_to_session_map(sessions: DataFrame, session_col: str = "date") -> DataFrame:
    """(day, session) for every calendar day, session = first trading session on or after day."""
    s = sessions.select(F.col(session_col).alias("session")).distinct()
    days = s.agg(F.sequence(F.min("session"), F.max("session")).alias("d")).select(F.explode("d").alias("day"))
    w = Window.orderBy("day").rowsBetween(Window.currentRow, Window.unboundedFollowing)
    return (
        days.join(s, days.day == s.session, "left")
        .withColumn("session", F.first("session", ignorenulls=True).over(w))
        .select("day", "session")
    )


def align_news_to_sessions(
    news: DataFrame, sessions: DataFrame, ts_col: str = "ts_utc", session_col: str = "date"
) -> DataFrame:
    """Adds `effective_day` and `session`. Items after the last session get a null session."""
    mapping = day_to_session_map(sessions, session_col)
    with_day = news.withColumn("effective_day", news_effective_date(F.col(ts_col)))
    return with_day.join(F.broadcast(mapping), with_day.effective_day == mapping.day, "left").drop("day")


def daily_news_features(
    scored_news: DataFrame,
    panel: DataFrame,
    window: int = 5,
    ticker_col: str = "ticker",
    date_col: str = "date",
    score_col: str = "sentiment",
) -> DataFrame:
    """Join rolling news count and mean sentiment onto a (ticker, date) panel.

    `scored_news` needs `ticker`, `session`, `score_col`. The window is `window`
    sessions ending at the current one (5 sessions is about 7 calendar days).
    No news in the window gives count 0 and sentiment 0.0 (neutral, not fitted).
    """
    daily = scored_news.groupBy(F.col(ticker_col).alias(ticker_col), F.col("session").alias(date_col)).agg(
        F.count("*").alias("_n"), F.sum(F.coalesce(F.col(score_col), F.lit(0.0))).alias("_s")
    )
    w = Window.partitionBy(ticker_col).orderBy(date_col).rowsBetween(-(window - 1), 0)
    n, s = F.sum(F.coalesce("_n", F.lit(0))).over(w), F.sum(F.coalesce("_s", F.lit(0.0))).over(w)
    return (
        panel.join(daily, [ticker_col, date_col], "left")
        .withColumn(f"news_count_{window}s", n)
        .withColumn(f"sent_mean_{window}s", F.when(n > 0, s / n).otherwise(F.lit(0.0)))
        .withColumn(f"has_news_{window}s", (n > 0).cast("int"))
        .drop("_n", "_s")
    )


# ---------------------------------------------------------------------------
# Market regime
# ---------------------------------------------------------------------------


def market_series(panel: DataFrame, market_ticker: str = "SPY", ret_col: str = "ret_1d") -> tuple[DataFrame, str]:
    """(date, mkt_ret) from `market_ticker`, or the equal weight mean of the panel when it is absent."""
    spy = panel.filter(F.col("ticker") == market_ticker).select("date", F.col(ret_col).alias("mkt_ret"))
    if spy.limit(1).count() > 0:
        return spy, market_ticker
    ew = panel.groupBy("date").agg(F.avg(ret_col).alias("mkt_ret"))
    return ew, "equal_weight_universe"


def add_market_state(market: DataFrame, vol_window: int = 20, trend_window: int = 200) -> DataFrame:
    """Trailing realized vol (annualized) and price vs its trailing moving average, all backward looking."""
    w = Window.orderBy("date")  # one market series, a few thousand rows
    level = F.exp(F.sum(F.log1p(F.coalesce("mkt_ret", F.lit(0.0)))).over(w.rowsBetween(Window.unboundedPreceding, 0)))
    vol_w = w.rowsBetween(-(vol_window - 1), 0)
    trend_w = w.rowsBetween(-(trend_window - 1), 0)
    return (
        market.withColumn("_level", level)
        .withColumn(f"mkt_vol_{vol_window}", F.stddev("mkt_ret").over(vol_w) * F.sqrt(F.lit(252.0)))
        .withColumn("_n_trend", F.count("_level").over(trend_w))
        .withColumn(
            f"mkt_trend_{trend_window}",
            F.when(F.col("_n_trend") == trend_window, F.col("_level") / F.avg("_level").over(trend_w) - 1),
        )
        .drop("_level", "_n_trend")
    )


def fit_vol_regime_thresholds(market: DataFrame, train_end: str, vol_col: str = "mkt_vol_20") -> tuple[float, float]:
    """Terciles of realized vol on train dates only."""
    row = (
        market.filter((F.col("date") <= F.lit(train_end).cast("date")) & F.col(vol_col).isNotNull())
        .agg(F.percentile_approx(vol_col, [1 / 3, 2 / 3], 10000).alias("q"))
        .first()
    )
    if row is None or row.q is None:
        raise ValueError("no train rows with realized vol, check train_end and the vol window")
    return float(row.q[0]), float(row.q[1])


def apply_vol_regime(market: DataFrame, thresholds: tuple[float, float], vol_col: str = "mkt_vol_20") -> DataFrame:
    """vol_regime: 0 calm, 1 normal, 2 stressed. Null while the vol window is still filling."""
    lo, hi = thresholds
    v = F.col(vol_col)
    return market.withColumn(
        "vol_regime", F.when(v.isNull(), None).when(v <= lo, 0).when(v <= hi, 1).otherwise(2)
    )


def rate_proxy(panel: DataFrame, long_ticker: str = "TLT", short_ticker: str = "SHY", window: int = 20):
    """Rate and curve proxy from bond ETFs when they exist in the price table, else None.

    FNSPID has no yield data. If TLT and SHY are present, the trailing return of
    TLT minus SHY moves opposite to long rates and with curve flattening.
    """
    bonds = panel.filter(F.col("ticker").isin(long_ticker, short_ticker))
    if bonds.select("ticker").distinct().count() < 2:
        return None
    w = Window.partitionBy("ticker").orderBy("date").rowsBetween(-(window - 1), 0)
    trailing = bonds.withColumn("_r", F.exp(F.sum(F.log1p("ret_1d")).over(w)) - 1)
    wide = trailing.groupBy("date").pivot("ticker", [long_ticker, short_ticker]).agg(F.first("_r"))
    return wide.select("date", (F.col(long_ticker) - F.col(short_ticker)).alias(f"rate_proxy_{window}"))


def build_macro_features(
    panel: DataFrame, train_end: str, market_ticker: str = "SPY", vol_window: int = 20, trend_window: int = 200
) -> tuple[DataFrame, dict]:
    """Per date macro columns plus a dict describing how they were made (for the EDA summary)."""
    market, source = market_series(panel, market_ticker)
    market = add_market_state(market, vol_window, trend_window)
    vol_col = f"mkt_vol_{vol_window}"
    thresholds = fit_vol_regime_thresholds(market, train_end, vol_col)
    market = apply_vol_regime(market, thresholds, vol_col)
    rp = rate_proxy(panel)
    if rp is not None:
        market = market.join(rp, "date", "left")
    cols = [c for c in market.columns if c not in ("date", "mkt_ret")]
    info = {
        "market_source": source,
        "vol_regime_thresholds_train": {"calm_max": thresholds[0], "normal_max": thresholds[1]},
        "rate_proxy": rp is not None,
        "columns": cols,
    }
    return market, info


# ---------------------------------------------------------------------------
# Ablation tiers
# ---------------------------------------------------------------------------


def ablation_tiers(market_cols, news_cols=(), sentiment_macro_cols=(), report_cols=()) -> "OrderedDict[str, list]":
    """Cumulative feature sets: market, +reports, +news, +sentiment/macro. Empty groups are skipped."""
    groups = [("market", market_cols), ("reports", report_cols), ("news", news_cols), ("sentiment_macro", sentiment_macro_cols)]
    tiers, cols, name = OrderedDict(), [], []
    for label, group in groups:
        if not group and label != "market":
            continue
        cols = cols + [c for c in group if c not in cols]
        name.append(label)
        tiers["+".join(name)] = list(cols)
    return tiers


def assemble_tier(df: DataFrame, cols, output_col: str = "features") -> DataFrame:
    from pyspark.ml.feature import VectorAssembler

    return VectorAssembler(inputCols=list(cols), outputCol=output_col, handleInvalid="keep").transform(df)
