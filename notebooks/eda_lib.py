"""Spark functions for EDA and cleaning of the FNSPID price and news tables.

Used by 02b_eda_cleaning_and_nlp.py and by tests/. Native Spark SQL only, no
caching or RDD calls, so it works the same on local Spark and serverless.

Fitted values (fences, winsor caps, medians, means, stds) always come from the
train split and are then applied to every split.
"""

from __future__ import annotations

import math

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

UNIVERSE = ["AAPL", "MSFT", "AMZN", "GOOGL", "JPM", "XOM", "JNJ", "WMT", "CAT", "SPY"]
SECTORS = {
    "AAPL": "Tech",
    "MSFT": "Tech",
    "AMZN": "Cons. Disc.",
    "GOOGL": "Comm.",
    "JPM": "Financials",
    "XOM": "Energy",
    "JNJ": "Health Care",
    "WMT": "Cons. Staples",
    "CAT": "Industrials",
    "SPY": "Market ETF",
}

# columns 01_ingest.py writes, all strings because the csvs are read without inferSchema
EXPECTED_SCHEMAS = {
    "prices_raw": {
        "date": "date",
        "open": "double",
        "high": "double",
        "low": "double",
        "close": "double",
        "adj_close": "double",
        "volume": "double",
        "ticker": "string",
    },
    "news_raw": {
        "date": "timestamp",
        "article_title": "string",
        "stock_symbol": "string",
        "url": "string",
        "publisher": "string",
        "author": "string",
        "article": "string",
        "lsa_summary": "string",
        "source": "string",
    },
}

PRICE_NUMERIC = ["open", "high", "low", "close", "adj_close", "volume"]
SUSPECT_RETURN = 0.5  # a one day move this large in these names is a data error, not news


# ---------------------------------------------------------------------------
# Splits
# ---------------------------------------------------------------------------


def split_col(date: Column, train_end: int, val_end: int, test_end: int) -> Column:
    y = F.year(date)
    return (
        F.when(y <= train_end, "train")
        .when(y <= val_end, "validation")
        .when(y <= test_end, "test")
        .otherwise("holdout")
    )


# ---------------------------------------------------------------------------
# Schema, missing values, duplicates
# ---------------------------------------------------------------------------


def col_or_null(df: DataFrame, name: str) -> Column:
    return F.col(name) if name in df.columns else F.lit(None).cast("string").alias(name)


def schema_report(df: DataFrame, table: str) -> dict:
    expected = EXPECTED_SCHEMAS[table]
    actual = dict(df.dtypes)
    return {
        "columns": len(actual),
        "missing_columns": sorted(set(expected) - set(actual)),
        "unexpected_columns": sorted(set(actual) - set(expected)),
        "dtypes": actual,
    }


def integrity_profile(df: DataFrame, table: str, group_col: str | None = None) -> list[dict]:
    """One pass: rows, null rate per expected column, and parse failure rate per typed column.

    A parse failure is a non-null, non-blank string that does not cast to its expected type.
    """
    expected = {c: t for c, t in EXPECTED_SCHEMAS[table].items() if c in df.columns}
    aggs = [F.count("*").alias("rows")]
    for c, kind in expected.items():
        col = F.col(c)
        blank = col.isNull() | F.lower(F.trim(col.cast("string"))).isin("", "nan", "null", "none")
        aggs.append(F.avg(blank.cast("double")).alias(f"null__{c}"))
        if kind == "double":
            bad = ~blank & to_double(col).isNull()
        elif kind == "date":
            bad = ~blank & F.try_to_timestamp(F.substring(col.cast("string"), 1, 10), F.lit("yyyy-MM-dd")).isNull()
        elif kind == "timestamp":
            bad = ~blank & F.try_to_timestamp(F.regexp_replace(col.cast("string"), r"\s*UTC$", "")).isNull()
        else:
            continue
        aggs.append(F.avg(bad.cast("double")).alias(f"badparse__{c}"))
    grouped = df.groupBy(group_col) if group_col else df
    rows = grouped.agg(*aggs).collect()
    out = []
    for r in rows:
        d = r.asDict()
        rec = {"group": d.get(group_col) if group_col else "all", "rows": d["rows"], "null_rate": {}, "bad_parse_rate": {}}
        for k, v in d.items():
            if k.startswith("null__"):
                rec["null_rate"][k[6:]] = round(v or 0.0, 6)
            elif k.startswith("badparse__"):
                rec["bad_parse_rate"][k[10:]] = round(v or 0.0, 6)
        out.append(rec)
    return out


def to_double(c: Column) -> Column:
    """try_cast to double with NaN and infinities as null ("NaN" strings appear in pandas written csvs)."""
    x = c.try_cast("double")
    return F.when(F.isnan(x) | (F.abs(x) == float("inf")), None).otherwise(x)


def content_hash(*cols: Column) -> Column:
    """SHA-256 of normalized text, so the same story with different whitespace or case collides."""
    norm = [F.coalesce(F.lower(F.regexp_replace(F.trim(c), r"\s+", " ")), F.lit("")) for c in cols]
    return F.sha2(F.concat_ws("\u0001", *norm), 256)


def price_duplicates(prices: DataFrame) -> dict:
    keyed = prices.groupBy("ticker", "date").count()
    exact = prices.groupBy(*prices.columns).count()
    r = keyed.agg(
        F.sum(F.when(F.col("count") > 1, 1).otherwise(0)).alias("dup_keys"),
        F.sum(F.when(F.col("count") > 1, F.col("count") - 1).otherwise(0)).alias("extra_rows"),
    ).first()
    exact_extra = exact.agg(F.sum(F.when(F.col("count") > 1, F.col("count") - 1).otherwise(0))).first()[0]
    return {
        "duplicate_ticker_date_keys": int(r.dup_keys or 0),
        "extra_rows_on_duplicate_keys": int(r.extra_rows or 0),
        "exact_duplicate_extra_rows": int(exact_extra or 0),
    }


def news_duplicates(news: DataFrame) -> dict:
    """Duplicate urls, duplicate content hashes, and the overlap between the two source files."""
    h = news.withColumn("content_sha256", content_hash(col_or_null(news, "article_title"), col_or_null(news, "article")))
    by_hash = h.groupBy("content_sha256").agg(F.count("*").alias("n"), F.countDistinct("source").alias("sources"))
    by_url = h.filter(F.col("url").isNotNull()).groupBy("url").agg(F.count("*").alias("n"))
    hr = by_hash.agg(
        F.count("*").alias("distinct_hashes"),
        F.sum(F.when(F.col("n") > 1, F.col("n") - 1).otherwise(0)).alias("extra_rows"),
        F.sum(F.when(F.col("sources") > 1, 1).otherwise(0)).alias("hashes_in_both_sources"),
    ).first()
    ur = by_url.agg(
        F.count("*").alias("distinct_urls"), F.sum(F.when(F.col("n") > 1, F.col("n") - 1).otherwise(0)).alias("extra")
    ).first()
    return {
        "rows": h.count(),
        "distinct_content_hashes": int(hr.distinct_hashes or 0),
        "duplicate_hash_extra_rows": int(hr.extra_rows or 0),
        "hashes_in_both_sources": int(hr.hashes_in_both_sources or 0),
        "distinct_urls": int(ur.distinct_urls or 0),
        "duplicate_url_extra_rows": int(ur.extra or 0),
    }


# ---------------------------------------------------------------------------
# Cleaning
# ---------------------------------------------------------------------------


def clean_prices(prices_raw: DataFrame, tickers=None, start: str | None = None) -> DataFrame:
    """Typed, deduplicated daily prices with validity flags.

    - casts strings with try_cast so a bad cell is null instead of a failed job
    - keeps one row per (ticker, date), preferring the most complete row
    - flags impossible bars (non-positive prices, high < low, close outside [low, high]) and
      nulls their prices so they get imputed rather than feeding returns
    """
    df = prices_raw
    if tickers:
        df = df.filter(F.col("ticker").isin(list(tickers)))
    df = df.select(
        F.col("ticker"),
        F.try_to_timestamp(F.substring(F.col("date").cast("string"), 1, 10), F.lit("yyyy-MM-dd")).cast("date").alias("date"),
        *[to_double(F.col(c)).alias(c) for c in PRICE_NUMERIC],
    ).filter(F.col("date").isNotNull())
    if start:
        df = df.filter(F.col("date") >= F.lit(start).cast("date"))
    completeness = sum(F.col(c).isNotNull().cast("int") for c in PRICE_NUMERIC)
    w = Window.partitionBy("ticker", "date").orderBy(completeness.desc(), F.col("volume").desc_nulls_last())
    df = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    bad_bar = (
        (F.col("open") <= 0)
        | (F.col("close") <= 0)
        | (F.col("low") <= 0)
        | (F.col("high") < F.col("low"))
        | (F.col("close") > F.col("high") * 1.0001)
        | (F.col("close") < F.col("low") * 0.9999)
    )
    df = df.withColumn("bad_bar", F.coalesce(bad_bar, F.lit(False)))
    for c in ["open", "high", "low", "close", "adj_close"]:
        df = df.withColumn(c, F.when(F.col("bad_bar"), None).otherwise(F.col(c)))
    return df.withColumn("volume", F.when(F.col("volume") < 0, None).otherwise(F.col("volume")))


def build_price_features(prices: DataFrame) -> DataFrame:
    """Backward looking daily features plus the next session open-to-close target.

    Return columns use adj_close (split and dividend adjusted) and fall back to close.
    `next_oc_ret` is the target and only used for analysis plots, never as a feature.
    """
    w = Window.partitionBy("ticker").orderBy("date")
    px = F.coalesce("adj_close", "close")
    vol_prev = w.rowsBetween(-20, -1)
    df = (
        prices.withColumn("_px", px)
        .withColumn("ret_1d", F.col("_px") / F.lag("_px", 1).over(w) - 1)
        .withColumn("ret_5d", F.col("_px") / F.lag("_px", 5).over(w) - 1)
        .withColumn("ret_20d", F.col("_px") / F.lag("_px", 20).over(w) - 1)
        .withColumn("oc_ret", F.col("close") / F.col("open") - 1)
        .withColumn("intraday_range", (F.col("high") - F.col("low")) / F.col("open"))
        .withColumn("_vavg", F.avg("volume").over(vol_prev))
        .withColumn("rel_volume_20", F.when(F.col("_vavg") > 0, F.col("volume") / F.col("_vavg")))
        .withColumn("ma_gap_20", F.col("_px") / F.avg("_px").over(w.rowsBetween(-19, 0)) - 1)
        .withColumn("next_oc_ret", F.lead("oc_ret", 1).over(w))
    )
    suspect = F.abs(F.col("ret_1d")) > SUSPECT_RETURN
    df = df.withColumn("suspect_return", F.coalesce(suspect, F.lit(False))).withColumn(
        "ret_1d", F.when(F.col("suspect_return"), None).otherwise(F.col("ret_1d"))
    )
    df = df.withColumn("vol_20", F.stddev("ret_1d").over(w.rowsBetween(-19, 0)))
    return df.drop("_px", "_vavg")


# ---------------------------------------------------------------------------
# Summary statistics
# ---------------------------------------------------------------------------

STAT_NAMES = ["count", "mean", "std", "min", "q1", "median", "q3", "max", "skewness", "kurtosis"]


def summary_stats(df: DataFrame, cols, group_col: str | None = None, accuracy: int = 10000) -> list[dict]:
    """Mean, std, min/max, quartiles (percentile_approx), skewness, kurtosis for all cols in one job."""
    aggs = []
    for c in cols:
        x = F.col(c)
        aggs += [
            F.count(x).alias(f"{c}__count"),
            F.avg(x).alias(f"{c}__mean"),
            F.stddev(x).alias(f"{c}__std"),
            F.min(x).alias(f"{c}__min"),
            F.max(x).alias(f"{c}__max"),
            F.percentile_approx(x, [0.25, 0.5, 0.75], accuracy).alias(f"{c}__q"),
            F.skewness(x).alias(f"{c}__skewness"),
            F.kurtosis(x).alias(f"{c}__kurtosis"),
        ]
    rows = (df.groupBy(group_col) if group_col else df).agg(*aggs).collect()
    out = []
    for r in rows:
        d = r.asDict()
        for c in cols:
            q = d[f"{c}__q"] or [None, None, None]
            rec = {"feature": c, "count": d[f"{c}__count"]}
            if group_col:
                rec = {group_col: d[group_col], **rec}
            for s in ["mean", "std", "min", "max", "skewness", "kurtosis"]:
                rec[s] = _f(d[f"{c}__{s}"])
            rec["q1"], rec["median"], rec["q3"] = (_f(v) for v in q)
            out.append(rec)
    return out


def _f(v):
    if v is None:
        return None
    v = float(v)
    return None if math.isnan(v) or math.isinf(v) else v


# ---------------------------------------------------------------------------
# Outliers
# ---------------------------------------------------------------------------


def fit_outlier_bounds(df: DataFrame, cols, train_cond: Column, accuracy: int = 10000) -> dict:
    """IQR fences, z-score parameters, and 1st/99th percentile caps from train rows."""
    train = df.filter(train_cond)
    aggs = []
    for c in cols:
        aggs += [
            F.avg(c).alias(f"{c}__mean"),
            F.stddev(c).alias(f"{c}__std"),
            F.percentile_approx(c, [0.01, 0.25, 0.75, 0.99], accuracy).alias(f"{c}__q"),
        ]
    r = train.agg(*aggs).first().asDict()
    bounds = {}
    for c in cols:
        q = r[f"{c}__q"]
        if q is None:
            continue
        p01, q1, q3, p99 = (float(v) for v in q)
        iqr = q3 - q1
        bounds[c] = {
            "mean": _f(r[f"{c}__mean"]),
            "std": _f(r[f"{c}__std"]),
            "q1": q1,
            "q3": q3,
            "iqr": iqr,
            "iqr_lo": q1 - 1.5 * iqr,
            "iqr_hi": q3 + 1.5 * iqr,
            "p01": p01,
            "p99": p99,
        }
    return bounds


def flag_outliers(df: DataFrame, bounds: dict, z: float = 3.0) -> DataFrame:
    for c, b in bounds.items():
        x = F.col(c)
        df = df.withColumn(f"{c}__iqr_out", (x < b["iqr_lo"]) | (x > b["iqr_hi"]))
        zcol = (x - b["mean"]) / b["std"] if b["std"] else F.lit(None)
        df = df.withColumn(f"{c}__z_out", F.abs(zcol) > z)
    return df


def outlier_counts(flagged: DataFrame, cols, group_col: str = "split") -> list[dict]:
    aggs = [F.count("*").alias("rows")]
    for c in cols:
        aggs += [
            F.count(c).alias(f"{c}__n"),
            F.sum(F.col(f"{c}__iqr_out").cast("int")).alias(f"{c}__iqr"),
            F.sum(F.col(f"{c}__z_out").cast("int")).alias(f"{c}__z"),
            F.sum((F.col(f"{c}__iqr_out") & F.col(f"{c}__z_out")).cast("int")).alias(f"{c}__both"),
        ]
    out = []
    for r in flagged.groupBy(group_col).agg(*aggs).orderBy(group_col).collect():
        d = r.asDict()
        for c in cols:
            n = d[f"{c}__n"] or 0
            out.append(
                {
                    group_col: d[group_col],
                    "feature": c,
                    "non_null": n,
                    "iqr_outliers": int(d[f"{c}__iqr"] or 0),
                    "z_outliers": int(d[f"{c}__z"] or 0),
                    "both": int(d[f"{c}__both"] or 0),
                    "iqr_rate": (d[f"{c}__iqr"] or 0) / n if n else None,
                    "z_rate": (d[f"{c}__z"] or 0) / n if n else None,
                }
            )
    return out


def winsorize(df: DataFrame, col: str, lo: float, hi: float, out_col: str | None = None) -> DataFrame:
    x = F.col(col)
    return df.withColumn(out_col or col, F.when(x < lo, lo).when(x > hi, hi).otherwise(x))


# ---------------------------------------------------------------------------
# Imputation and scaling, fit on train
# ---------------------------------------------------------------------------


def fit_impute_scale(df: DataFrame, cols, train_cond: Column) -> dict:
    """Train medians for imputation, then train mean/std of the imputed values for scaling."""
    train = df.filter(train_cond)
    med = train.agg(*[F.percentile_approx(c, 0.5, 10000).alias(c) for c in cols]).first().asDict()
    imputed = train.select(*[F.coalesce(F.col(c), F.lit(med[c])).alias(c) for c in cols])
    mom = imputed.agg(*[F.avg(c).alias(f"{c}__m") for c in cols], *[F.stddev(c).alias(f"{c}__s") for c in cols]).first()
    params = {}
    for c in cols:
        s = _f(mom[f"{c}__s"]) or 1.0
        params[c] = {"median": _f(med[c]), "mean": _f(mom[f"{c}__m"]), "std": s if s > 0 else 1.0}
    return params


def apply_impute_scale(df: DataFrame, params: dict, suffix: str = "_z") -> DataFrame:
    for c, p in params.items():
        filled = F.coalesce(F.col(c), F.lit(p["median"]))
        df = df.withColumn(f"{c}__was_null", F.col(c).isNull()).withColumn(f"{c}{suffix}", (filled - p["mean"]) / p["std"])
    return df


def correlation_matrix(df: DataFrame, cols) -> list[list[float | None]]:
    """Pearson correlations for every pair in one aggregation (works under Spark Connect)."""
    pairs = [(a, b) for i, a in enumerate(cols) for b in cols[i + 1 :]]
    r = df.agg(*[F.corr(a, b).alias(f"{a}__{b}") for a, b in pairs]).first().asDict()
    m = [[1.0 if i == j else None for j in range(len(cols))] for i in range(len(cols))]
    for a, b in pairs:
        i, j = cols.index(a), cols.index(b)
        m[i][j] = m[j][i] = _f(r[f"{a}__{b}"])
    return m


# ---------------------------------------------------------------------------
# Synthetic tables shaped like prices_raw and news_raw
# ---------------------------------------------------------------------------


def synthetic_raw(spark, seed: int = 483, start: str = "2010-01-04", end: str = "2023-12-29"):
    """Small FNSPID shaped tables (string columns) with planted quality problems.

    Planted: duplicate ticker-days, null volumes, an impossible bar, a bad price
    print, a non-universe ticker, cross-source duplicate news, untagged news,
    null titles, and an unparseable timestamp. No return signal is planted.
    """
    import numpy as np
    import pandas as pd

    rng = np.random.default_rng(seed)
    days = pd.bdate_range(start, end)
    rows = []
    for k, t in enumerate(UNIVERSE + ["ZZZT"]):
        n = len(days)
        shocks = rng.standard_t(4, n) * 0.011 + 0.0003
        shocks[rng.integers(0, n, 6)] *= 6  # earnings sized moves
        close = 50 * (1 + k) * np.exp(np.cumsum(shocks))
        open_ = close * np.exp(rng.normal(0, 0.006, n))
        high = np.maximum(open_, close) * (1 + np.abs(rng.normal(0, 0.006, n)))
        low = np.minimum(open_, close) * (1 - np.abs(rng.normal(0, 0.006, n)))
        volume = rng.lognormal(16, 0.35, n)
        volume[rng.integers(0, n, 15)] *= rng.uniform(4, 10, 15)  # volume spikes
        for i, d in enumerate(days):
            rows.append([d.strftime("%Y-%m-%d"), f"{volume[i]:.0f}", f"{open_[i]:.4f}", f"{high[i]:.4f}",
                         f"{low[i]:.4f}", f"{close[i]:.4f}", f"{close[i]:.4f}", t])
    rows[100][1] = None
    rows[2000][1] = ""
    rows[3000][3], rows[3000][4] = rows[3000][4], rows[3000][3]  # high < low
    rows[4000][5] = rows[4000][6] = str(float(rows[4000][5]) * 3)  # bad print, +200% then back
    rows[4500][2] = "n/a"
    rows += [list(rows[50]), list(rows[51]), list(rows[7000])]
    prices = pd.DataFrame(rows, columns=["date", "volume", "open", "high", "low", "close", "adj_close", "ticker"])

    pos, neg = sorted(_lexicon()[0]), sorted(_lexicon()[1])
    filler = ["shares", "company", "quarter", "analysts", "market", "investors", "sales", "outlook", "update"]
    news = []
    for i in range(12000):
        t = UNIVERSE[rng.integers(0, 9)]
        ts = pd.Timestamp(start) + pd.Timedelta(seconds=int(rng.integers(0, int((pd.Timestamp(end) - pd.Timestamp(start)).total_seconds()))))
        words = list(rng.choice(filler, 4)) + list(rng.choice(pos, rng.integers(0, 3))) + list(rng.choice(neg, rng.integers(0, 3)))
        if rng.random() < 0.1:
            words.insert(0, "not")
        rng.shuffle(words)
        title = f"{t} " + " ".join(words)
        src = "external" if rng.random() < 0.6 else "nasdaq"
        news.append([ts.strftime("%Y-%m-%d %H:%M:%S UTC"), title, t, f"https://example.com/{i}", "Synthetic Wire",
                     None, title + ". " + " ".join(rng.choice(filler, 12)), title, None, None, None, src])
    for i in range(0, 600):  # the same stories in both files
        dup = list(news[i])
        dup[-1] = "nasdaq" if dup[-1] == "external" else "external"
        news.append(dup)
    for i in range(300):  # untagged
        news.append(["2015-06-01 12:00:00 UTC", "Markets update", None, f"https://example.com/u{i}", "Wire",
                     None, "Markets update", None, None, None, None, "external"])
    news[700][1] = None
    news[701][0] = "not a date"
    cols = ["date", "article_title", "stock_symbol", "url", "publisher", "author", "article", "lsa_summary",
            "luhn_summary", "textrank_summary", "lexrank_summary", "source"]
    news_df = pd.DataFrame(news, columns=cols)
    schema = ", ".join(f"{c} string" for c in cols)
    pschema = ", ".join(f"{c} string" for c in prices.columns)
    return spark.createDataFrame(prices, pschema), spark.createDataFrame(news_df, schema)


def _lexicon():
    from sentiment_macro import NEGATIVE_WORDS, POSITIVE_WORDS

    return POSITIVE_WORDS, NEGATIVE_WORDS
