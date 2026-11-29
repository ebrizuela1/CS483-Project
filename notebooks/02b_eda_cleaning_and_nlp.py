# Databricks notebook source
# MAGIC %md
# MAGIC # 02b EDA, cleaning, news sentiment and market regime
# MAGIC
# MAGIC Part A profiles and cleans every source the project uses (FNSPID prices, FNSPID news from the
# MAGIC `external` and `nasdaq` files): schema, missing values, parse failures, duplicates, summary
# MAGIC statistics, IQR and z-score outliers, and the treatment of each.
# MAGIC
# MAGIC Part B adds lexicon news sentiment and market regime features (`sentiment_macro.py`) aligned to
# MAGIC trading sessions with no lookahead, and checks they slot in as a fourth ablation tier.
# MAGIC
# MAGIC **Runs**
# MAGIC - Databricks (workspace or VS Code extension): `RUN_REAL_PILOT` defaults to true and reads
# MAGIC   `workspace.profitable.prices_raw` / `news_raw` from `01_ingest.py`.
# MAGIC - Laptop, no workspace: `RUN_REAL_PILOT=false python notebooks/02b_eda_cleaning_and_nlp.py` with a
# MAGIC   classic `pyspark` install. Uses synthetic tables with the same schema and planted defects, and
# MAGIC   writes to `examples/eda_synthetic_check/` so it is never mistaken for real results.
# MAGIC
# MAGIC Cells marked **DAG-n** are the ones to screenshot for `EDA.md`.

# COMMAND ----------

import json
import math
import os
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

import eda_lib as el
import sentiment_macro as sm
from config import DB, RAW_DIR, TEST_END, TRAIN_END, VAL_END

RUN_REAL_PILOT = os.environ.get("RUN_REAL_PILOT", "true").strip().lower() in ("1", "true", "yes")
WRITE_TABLES = RUN_REAL_PILOT  # silver/gold tables in workspace.profitable, real runs only
UNIVERSE = el.UNIVERSE
NEWS_ALIASES = {"GOOG": "GOOGL"}  # FNSPID tags some Alphabet news with the class C symbol
EDA_START = "2010-01-01"  # first full year of FNSPID news (see 02_eda.py)
TRAIN_END_DATE = f"{TRAIN_END}-12-31"
NEWS_WINDOW = 5  # sessions, about 7 calendar days


def get_spark():
    injected = globals().get("spark")  # Databricks notebooks inject `spark`
    if injected is not None:
        return injected
    if RUN_REAL_PILOT:
        from config import get_spark as databricks_session

        return databricks_session()
    import sys

    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # workers must match the driver's Python
    return (
        SparkSession.builder.appName("TradingCS483_EDA_Extension")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


spark = get_spark()


def repo_root():
    here = Path(globals().get("__file__", os.getcwd())).resolve()
    for p in [here, *here.parents]:
        if (p / "pyproject.toml").exists():
            return p
    return None


def output_dir():
    root = repo_root()
    candidates = []
    if root is not None:
        candidates.append(root / "docs" if RUN_REAL_PILOT else root / "examples" / "eda_synthetic_check")
    candidates.append(Path(RAW_DIR) / ("eda" if RUN_REAL_PILOT else "eda_synthetic"))
    for c in candidates:
        try:
            (c / "figures").mkdir(parents=True, exist_ok=True)
            probe = c / "figures" / ".write_probe"
            probe.write_text("ok")
            probe.unlink()
            return c
        except OSError:
            continue
    raise RuntimeError(f"no writable output dir in {candidates}")


OUT = output_dir()
FIG = OUT / "figures"
TAG = "" if RUN_REAL_PILOT else " [SYNTHETIC]"
summary = {
    "mode": "real" if RUN_REAL_PILOT else "synthetic",
    "universe": UNIVERSE,
    "splits": {"train": f"<= {TRAIN_END}", "validation": f"{TRAIN_END + 1}-{VAL_END}", "test": f"{VAL_END + 1}-{TEST_END}"},
    "eda_start": EDA_START,
}
print(f"mode={summary['mode']} output={OUT}")

# COMMAND ----------

# MAGIC %md ## Load raw sources

# COMMAND ----------

if RUN_REAL_PILOT:
    prices_raw = spark.table(f"{DB}.prices_raw")
    news_raw = spark.table(f"{DB}.news_raw")
else:
    prices_raw, news_raw = el.synthetic_raw(spark)

# COMMAND ----------

# MAGIC %md ## A1 Schema integrity

# COMMAND ----------

summary["schema"] = {"prices_raw": el.schema_report(prices_raw, "prices_raw"), "news_raw": el.schema_report(news_raw, "news_raw")}
for t, rep in summary["schema"].items():
    print(t, "missing:", rep["missing_columns"], "unexpected:", rep["unexpected_columns"])

# COMMAND ----------

# MAGIC %md ## A2 Missing values and parse failures, full tables (DAG-1)
# MAGIC One aggregation per table over every row, every ticker. Prices profile the whole FNSPID
# MAGIC price history, not only the universe.

# COMMAND ----------

summary["integrity"] = {
    "prices_raw_all_tickers": el.integrity_profile(prices_raw, "prices_raw"),
    "prices_raw_universe_by_ticker": el.integrity_profile(prices_raw.filter(F.col("ticker").isin(UNIVERSE)), "prices_raw", "ticker"),
    "news_raw_by_source": el.integrity_profile(news_raw, "news_raw", "source"),
    "news_raw_untagged_rows": news_raw.filter(F.col("stock_symbol").isNull()).count(),
}
for rec in summary["integrity"]["prices_raw_all_tickers"] + summary["integrity"]["news_raw_by_source"]:
    print(rec["group"], rec["rows"], {k: v for k, v in {**rec["null_rate"], **rec["bad_parse_rate"]}.items() if v})

# COMMAND ----------

# MAGIC %md ## A3 Duplicates (DAG-2)
# MAGIC Prices: duplicate (ticker, date) keys and exact duplicate rows. News: SHA-256 of normalized
# MAGIC title + body, duplicate urls, and stories present in both source files.

# COMMAND ----------

tagged = news_raw.filter(F.col("stock_symbol").isNotNull())
summary["duplicates"] = {"prices_raw": el.price_duplicates(prices_raw), "news_raw_tagged": el.news_duplicates(tagged)}
print(json.dumps(summary["duplicates"], indent=2))

# COMMAND ----------

# MAGIC %md ## A4 Clean prices and build the daily panel
# MAGIC Typed with `try_cast`, one row per ticker-day, impossible bars nulled, then backward looking
# MAGIC features. One day moves above 50% are treated as bad prints and nulled (`suspect_return`).

# COMMAND ----------

silver = el.clean_prices(prices_raw, tickers=UNIVERSE, start=EDA_START)
panel = el.build_price_features(silver).withColumn("split", el.split_col(F.col("date"), TRAIN_END, VAL_END, TEST_END))
if WRITE_TABLES:
    panel.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{DB}.silver_prices_universe")
    panel = spark.table(f"{DB}.silver_prices_universe")

coverage = panel.groupBy("ticker").agg(
    F.count("*").alias("rows"),
    F.min("date").alias("first"),
    F.max("date").alias("last"),
    F.sum(F.col("bad_bar").cast("int")).alias("bad_bars"),
    F.sum(F.col("suspect_return").cast("int")).alias("suspect_returns"),
    F.sum(F.col("volume").isNull().cast("int")).alias("null_volume"),
)
# a session is a date on which at least half the universe traded, a gap is a session a ticker is missing
sessions = panel.groupBy("date").count().filter(F.col("count") >= len(UNIVERSE) / 2).select("date")
spans = panel.groupBy("ticker").agg(F.min("date").alias("first"), F.max("date").alias("last"))
expected = sessions.crossJoin(spans).filter((F.col("date") >= F.col("first")) & (F.col("date") <= F.col("last")))
gaps = expected.join(panel.select("ticker", "date"), ["ticker", "date"], "left_anti").groupBy("ticker").count()
coverage_pd = coverage.join(gaps.withColumnRenamed("count", "missing_sessions"), "ticker", "left").fillna(0).orderBy("ticker").toPandas()
coverage_pd[["first", "last"]] = coverage_pd[["first", "last"]].astype(str)
summary["coverage"] = json.loads(coverage_pd.to_json(orient="records"))
summary["split_rows"] = {r.split: r["count"] for r in panel.groupBy("split").count().collect()}
print(coverage_pd.to_string(index=False))
print(summary["split_rows"])

# COMMAND ----------

# MAGIC %md ## A5 Summary statistics
# MAGIC Pooled train-split statistics, the same by split for drift, and per ticker for the target.

# COMMAND ----------

PRICE_FEATURES = ["ret_1d", "ret_5d", "ret_20d", "oc_ret", "next_oc_ret", "intraday_range", "rel_volume_20", "ma_gap_20", "vol_20"]
summary["stats_train"] = el.summary_stats(panel.filter("split = 'train'"), PRICE_FEATURES)
summary["stats_by_split"] = el.summary_stats(panel, ["next_oc_ret", "rel_volume_20", "intraday_range"], group_col="split")
summary["stats_target_by_ticker"] = el.summary_stats(panel, ["next_oc_ret"], group_col="ticker")


def fmt(v, nd=4):
    return "" if v is None else f"{v:.{nd}g}" if abs(v) < 1e-3 or abs(v) >= 1e4 else f"{v:.{nd}f}"


for r in summary["stats_train"]:
    print(f"{r['feature']:>15}", *[f"{s}={fmt(r[s])}" for s in ["mean", "std", "min", "q1", "median", "q3", "max", "skewness", "kurtosis"]])

# COMMAND ----------

# value counts for the categorical and text side
by_source = tagged.groupBy("source").count().orderBy("source").collect()
years = (
    tagged.withColumn("y", F.year(sm.parse_utc_ntz(F.col("date"))))
    .groupBy("y", "source").count().orderBy("y", "source").collect()
)
publishers = tagged.groupBy("publisher").count().orderBy(F.desc("count")).limit(10).collect()
universe_news = (
    tagged.withColumn("ticker", F.coalesce(F.create_map(*[F.lit(x) for kv in NEWS_ALIASES.items() for x in kv])[F.col("stock_symbol")], F.col("stock_symbol")))
    .filter(F.col("ticker").isin(UNIVERSE))
)
per_ticker_news = universe_news.groupBy("ticker").count().orderBy("ticker").collect()
summary["value_counts"] = {
    "news_by_source": {r.source: r["count"] for r in by_source},
    "news_by_year_source": [{"year": r.y, "source": r.source, "rows": r["count"]} for r in years],
    "top_publishers": {str(r.publisher): r["count"] for r in publishers},
    "universe_news_by_ticker": {r.ticker: r["count"] for r in per_ticker_news},
}
print(json.dumps(summary["value_counts"]["universe_news_by_ticker"]))

# COMMAND ----------

# MAGIC %md ## A6 Outliers: IQR (1.5 x IQR) and z-score (|z| > 3) (DAG-3)
# MAGIC Fences and z parameters are fitted on train rows only, then applied to every split.

# COMMAND ----------

OUTLIER_COLS = ["ret_1d", "oc_ret", "next_oc_ret", "rel_volume_20", "intraday_range"]
bounds = el.fit_outlier_bounds(panel, OUTLIER_COLS, F.col("split") == "train")
flagged = el.flag_outliers(panel, bounds)
summary["outlier_bounds_train"] = bounds
summary["outliers_by_split"] = el.outlier_counts(flagged, OUTLIER_COLS, "split")
summary["outliers_by_ticker"] = el.outlier_counts(flagged, OUTLIER_COLS, "ticker")
top_moves = (
    flagged.filter(F.col("next_oc_ret__z_out"))
    .select("ticker", "date", "next_oc_ret", "rel_volume_20")
    .orderBy(F.desc(F.abs("next_oc_ret"))).limit(10).toPandas()
)
top_moves["date"] = top_moves["date"].astype(str)
summary["largest_target_moves"] = json.loads(top_moves.to_json(orient="records"))
for r in summary["outliers_by_split"]:
    print(r["split"], r["feature"], r["iqr_outliers"], r["z_outliers"], fmt(r["iqr_rate"]), fmt(r["z_rate"]))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Treatment
# MAGIC | feature | treatment | why |
# MAGIC |---|---|---|
# MAGIC | `ret_*`, `oc_ret`, `next_oc_ret` | **retain** | Tails are real events (earnings, March 2020). Clipping the target would hide the losses a strategy pays for. Only >50% one day moves are treated as bad prints (A4). |
# MAGIC | `rel_volume_20` | **log1p, then cap at train p1/p99** | Spikes of 5-10x on index rebalances and earnings dominate any distance based model. |
# MAGIC | `intraday_range` | **cap at train p1/p99** | Heavy right tail from crash days, keep the ordering, drop the leverage. |
# MAGIC | `news_count_5s` | **log1p, retain** | Counts are legitimately bursty, the log compresses without dropping. |
# MAGIC | `sent_mean_5s` | **retain** | Bounded in [-1, 1] by construction. |

# COMMAND ----------

lv = F.log1p("rel_volume_20")
caps = el.fit_outlier_bounds(panel.withColumn("log_rel_volume_20", lv), ["log_rel_volume_20", "intraday_range"], F.col("split") == "train")
treated = el.winsorize(panel.withColumn("log_rel_volume_20", lv), "log_rel_volume_20", caps["log_rel_volume_20"]["p01"], caps["log_rel_volume_20"]["p99"], "rel_volume_t")
treated = el.winsorize(treated, "intraday_range", caps["intraday_range"]["p01"], caps["intraday_range"]["p99"], "intraday_range_t")
summary["treatment"] = {
    "returns": "retained",
    "rel_volume_20": {"transform": "log1p", "cap_train_p01": caps["log_rel_volume_20"]["p01"], "cap_train_p99": caps["log_rel_volume_20"]["p99"]},
    "intraday_range": {"cap_train_p01": caps["intraday_range"]["p01"], "cap_train_p99": caps["intraday_range"]["p99"]},
    "news_count": "log1p, retained",
}
summary["stats_after_treatment_train"] = el.summary_stats(treated.filter("split = 'train'"), ["rel_volume_20", "rel_volume_t", "intraday_range", "intraday_range_t"])

# COMMAND ----------

# MAGIC %md ## B1 News: clean, align to sessions, score sentiment (DAG-4)

# COMMAND ----------

news = (
    universe_news.withColumn("ts_utc", sm.parse_utc_ntz(F.col("date")))
    .filter(F.col("ts_utc").isNotNull())
    .withColumn("content_sha256", el.content_hash(el.col_or_null(universe_news, "article_title"), el.col_or_null(universe_news, "article")))
)
# the same story in both files counts once per ticker, earliest copy wins
first_copy = Window.partitionBy("ticker", "content_sha256").orderBy("ts_utc", "source")
news = news.withColumn("_rn", F.row_number().over(first_copy)).filter("_rn = 1").drop("_rn")
news = sm.add_lexicon_sentiment(news, text_cols=("article_title", "lsa_summary"))
news = sm.align_news_to_sessions(news, sessions, ts_col="ts_utc").filter(F.col("session").isNotNull())
news = news.select("ticker", "session", "ts_utc", "source", "publisher", "article_title", "sentiment", "sentiment_hits", "content_sha256")
if WRITE_TABLES:
    news.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{DB}.silver_news_sentiment")
    news = spark.table(f"{DB}.silver_news_sentiment")

summary["sentiment"] = {
    "stats_by_source": el.summary_stats(news, ["sentiment", "sentiment_hits"], group_col="source"),
    "share_with_lexicon_hit": news.agg(F.avg((F.col("sentiment_hits") > 0).cast("double"))).first()[0],
    "after_close_rolled_forward": news.filter(F.to_date("ts_utc") < F.col("session")).count(),
}
print(json.dumps(summary["sentiment"]["share_with_lexicon_hit"]))

# COMMAND ----------

# MAGIC %md ## B2 Rolling news features and market regime (DAG-5)

# COMMAND ----------

gold = sm.daily_news_features(news, treated, window=NEWS_WINDOW)
gold = gold.withColumn(f"log_news_count_{NEWS_WINDOW}s", F.log1p(f"news_count_{NEWS_WINDOW}s"))
macro, macro_info = sm.build_macro_features(panel, TRAIN_END_DATE)
gold = gold.join(macro.drop("mkt_ret"), "date", "left")
if WRITE_TABLES:
    gold.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{DB}.gold_eda_features")
    gold = spark.table(f"{DB}.gold_eda_features")
summary["macro"] = macro_info
summary["vol_regime_counts_by_split"] = [
    r.asDict() for r in gold.filter(F.col("ticker") == UNIVERSE[0]).groupBy("split", "vol_regime").count().orderBy("split", "vol_regime").collect()
]
print(json.dumps(macro_info, indent=2))

# COMMAND ----------

# MAGIC %md ## B3 Imputation, scaling, and ablation tiers
# MAGIC Medians, means and standard deviations come from train rows. The tiers are what a model
# MAGIC notebook would loop over; reports (SEC filings) are not in the lake yet so that tier is skipped.

# COMMAND ----------

MARKET_COLS = ["ret_1d", "ret_5d", "ret_20d", "ma_gap_20", "vol_20", "intraday_range_t", "rel_volume_t"]
NEWS_COLS = [f"log_news_count_{NEWS_WINDOW}s"]
SENT_MACRO_COLS = [f"sent_mean_{NEWS_WINDOW}s", f"has_news_{NEWS_WINDOW}s"] + macro_info["columns"]
ALL_FEATURES = MARKET_COLS + NEWS_COLS + SENT_MACRO_COLS

scale = el.fit_impute_scale(gold, ALL_FEATURES, F.col("split") == "train")
scaled = el.apply_impute_scale(gold, scale)
tiers = sm.ablation_tiers([f"{c}_z" for c in MARKET_COLS], [f"{c}_z" for c in NEWS_COLS], [f"{c}_z" for c in SENT_MACRO_COLS])
summary["impute_scale_train"] = scale
summary["ablation_tiers"] = {}
for name, cols in tiers.items():
    first = sm.assemble_tier(scaled.filter("split = 'train'"), cols).select("features").first()
    summary["ablation_tiers"][name] = {"columns": cols, "vector_size": first.features.size}
    print(name, first.features.size)
drift = scaled.groupBy("split").agg(*[F.avg(f"{c}_z").alias(c) for c in ALL_FEATURES]).orderBy("split").toPandas()
summary["scaled_mean_by_split"] = json.loads(drift.to_json(orient="records"))

# COMMAND ----------

# MAGIC %md ## Figures

# COMMAND ----------

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap  # noqa: E402

INK, INK2, MUTED, GRID, AXIS, SURFACE = "#0b0b0b", "#52514e", "#898781", "#e1e0d9", "#c3c2b7", "#fcfcfb"
BLUE, ORANGE, RED = "#2a78d6", "#eb6834", "#e34948"
DIVERGING = LinearSegmentedColormap.from_list("div", [RED, "#f0efec", BLUE])
plt.rcParams.update({
    "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
    "axes.edgecolor": AXIS, "axes.labelcolor": INK2, "axes.titlecolor": INK, "xtick.color": MUTED, "ytick.color": MUTED,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6, "axes.axisbelow": True,
    "axes.spines.top": False, "axes.spines.right": False, "font.size": 10, "axes.titlesize": 12,
    "axes.titleweight": "bold", "axes.titlelocation": "left", "legend.frameon": False,
})


def save(fig, name):
    fig.tight_layout()
    fig.savefig(FIG / name, dpi=160)
    plt.close(fig)
    print("wrote", FIG / name)


plot_cols = ["ticker", "date", "split", "next_oc_ret", "rel_volume_20", "rel_volume_t", "intraday_range", "intraday_range_t",
             f"sent_mean_{NEWS_WINDOW}s", f"news_count_{NEWS_WINDOW}s"]
pdf = gold.select(*plot_cols).toPandas()
train_pdf = pdf[pdf.split == "train"]

# 1 missing and unparseable values by source
recs = summary["integrity"]["prices_raw_all_tickers"] + summary["integrity"]["news_raw_by_source"]
labels, nulls, bads = [], [], []
for rec in recs:
    src = "prices" if rec["group"] == "all" else f"news/{rec['group']}"
    for c, v in rec["null_rate"].items():
        labels.append(f"{src}: {c}")
        nulls.append(v * 100)
        bads.append(rec["bad_parse_rate"].get(c, 0) * 100)
fig, ax = plt.subplots(figsize=(8, 0.28 * len(labels) + 1.2))
y = np.arange(len(labels))
ax.barh(y - 0.2, nulls, 0.38, color=BLUE, label="null or blank")
ax.barh(y + 0.2, bads, 0.38, color=ORANGE, label="present but unparseable")
ax.set_yticks(y, labels)
ax.invert_yaxis()
ax.set_xlabel("% of rows")
ax.set_title(f"Missing and unparseable values{TAG}")
ax.legend(loc="lower right")
save(fig, "fig_missing_rates.png")

# 2 target distribution with a normal of the same mean and std
x = train_pdf.next_oc_ret.dropna().to_numpy() * 100
fig, ax = plt.subplots(figsize=(8, 4.2))
ax.hist(x, bins=120, color=BLUE, edgecolor=SURFACE, linewidth=0.3, density=True, label="next session open-to-close")
grid = np.linspace(np.percentile(x, 0.1), np.percentile(x, 99.9), 300)
ax.plot(grid, np.exp(-((grid - x.mean()) ** 2) / (2 * x.var())) / math.sqrt(2 * math.pi * x.var()), color=INK2, lw=1.5, label="normal, same mean and std")
ax.set_xlim(grid[0], grid[-1])
ax.set_xlabel("return, %")
ax.set_ylabel("density")
k = next(r for r in summary["stats_train"] if r["feature"] == "next_oc_ret")["kurtosis"]
ax.set_title(f"Next session open-to-close return, train split, 10 tickers{TAG}")
ax.text(0.99, 0.95, f"excess kurtosis {k:.1f}\nn = {len(x):,}", transform=ax.transAxes, ha="right", va="top", color=INK2)
ax.legend(loc="upper left")
save(fig, "fig_oc_return_hist.png")

# 3 target by ticker, grouped by sector
order = sorted(UNIVERSE, key=lambda t: (el.SECTORS[t], t))
fig, ax = plt.subplots(figsize=(10, 4.6))
data = [pdf.loc[pdf.ticker == t, "next_oc_ret"].dropna().to_numpy() * 100 for t in order]
ax.boxplot(data, whis=1.5, widths=0.55, patch_artist=True, showfliers=True,
           boxprops=dict(facecolor="#cde2fb", edgecolor=BLUE), medianprops=dict(color=INK, lw=1.5),
           whiskerprops=dict(color=BLUE), capprops=dict(color=BLUE),
           flierprops=dict(marker="o", markersize=2.5, markerfacecolor=ORANGE, markeredgecolor="none", alpha=0.6))
ax.set_xticks(range(1, len(order) + 1), [f"{t}\n{el.SECTORS[t]}" for t in order], fontsize=8)
ax.set_ylabel("return, %")
ax.set_title(f"Next session open-to-close return by ticker, all splits (whiskers 1.5 x IQR){TAG}")
save(fig, "fig_oc_return_box_by_ticker.png")

# 4 outlier rates, train split
tr = [r for r in summary["outliers_by_split"] if r["split"] == "train"]
fig, ax = plt.subplots(figsize=(8, 3.8))
xs = np.arange(len(tr))
ax.bar(xs - 0.2, [100 * (r["iqr_rate"] or 0) for r in tr], 0.38, color=BLUE, label="outside 1.5 x IQR")
ax.bar(xs + 0.2, [100 * (r["z_rate"] or 0) for r in tr], 0.38, color=ORANGE, label="|z| > 3")
ax.set_xticks(xs, [r["feature"] for r in tr])
ax.set_ylabel("% of train rows")
ax.set_title(f"Outlier rate by rule, train split{TAG}")
ax.legend()
save(fig, "fig_outlier_counts.png")

# 5 before and after treatment
fig, axes = plt.subplots(2, 2, figsize=(10, 6))
pairs = [("rel_volume_20", "relative volume (raw)"), ("rel_volume_t", "log1p, capped at train p1/p99"),
         ("intraday_range", "intraday range (raw)"), ("intraday_range_t", "capped at train p1/p99")]
for ax, (c, title) in zip(axes.flat, pairs):
    v = train_pdf[c].dropna()
    ax.hist(v, bins=80, color=ORANGE if c.endswith("_t") else BLUE, edgecolor=SURFACE, linewidth=0.3)
    ax.set_title(title, fontsize=10)
    ax.set_ylabel("rows")
fig.suptitle(f"Outlier treatment, train split{TAG}", x=0.01, ha="left", fontweight="bold", color=INK)
save(fig, "fig_outlier_treatment.png")

# 6 correlation heatmap of the model features and the target
corr_cols = ALL_FEATURES + ["next_oc_ret"]
m = np.array([[np.nan if v is None else v for v in row] for row in el.correlation_matrix(gold.filter("split = 'train'"), corr_cols)])
summary["correlation_train"] = {"columns": corr_cols, "matrix": [[None if np.isnan(v) else round(float(v), 4) for v in row] for row in m]}
fig, ax = plt.subplots(figsize=(10, 8.5))
im = ax.imshow(m, cmap=DIVERGING, vmin=-1, vmax=1)
ax.set_xticks(range(len(corr_cols)), corr_cols, rotation=60, ha="right", fontsize=8)
ax.set_yticks(range(len(corr_cols)), corr_cols, fontsize=8)
ax.grid(False)
for i in range(len(corr_cols)):
    for j in range(len(corr_cols)):
        if not np.isnan(m[i, j]) and i != j and abs(m[i, j]) >= 0.2:
            ax.text(j, i, f"{m[i, j]:.2f}", ha="center", va="center", fontsize=6.5, color="#ffffff" if abs(m[i, j]) > 0.6 else INK)
fig.colorbar(im, ax=ax, shrink=0.7, label="Pearson r")
ax.set_title(f"Feature correlation, train split (|r| >= 0.2 labeled){TAG}")
save(fig, "fig_feature_corr.png")

# 7 sentiment: distribution, and the target by sentiment bucket
sent_pd = news.select("source", "sentiment").toPandas()
fig, (a1, a2) = plt.subplots(1, 2, figsize=(11, 4))
bins = np.linspace(-1, 1, 21)
for src, color in [("external", BLUE), ("nasdaq", ORANGE)]:
    v = sent_pd.loc[sent_pd.source == src, "sentiment"].dropna()
    if len(v):
        a1.hist(v, bins=bins, histtype="step", lw=2, color=color, density=True, label=f"{src} (n = {len(v):,})")
a1.set_xlabel("lexicon sentiment per article")
a1.set_ylabel("density")
a1.set_title("Article sentiment by source file")
a1.legend()
s = train_pdf[train_pdf[f"news_count_{NEWS_WINDOW}s"] > 0][[f"sent_mean_{NEWS_WINDOW}s", "next_oc_ret"]].dropna()
if len(s) >= 50:
    s = s.assign(bucket=pd.qcut(s[f"sent_mean_{NEWS_WINDOW}s"].rank(method="first"), 5, labels=False))
    g = s.groupby("bucket").next_oc_ret.agg(["mean", "std", "count"])
    a2.errorbar(g.index + 1, g["mean"] * 1e4, yerr=1.96 * g["std"] / np.sqrt(g["count"]) * 1e4, fmt="o", color=BLUE, ms=8, capsize=4, lw=2)
    a2.axhline(0, color=AXIS, lw=1)
    a2.set_xticks(range(1, 6), ["most\nnegative", "2", "3", "4", "most\npositive"])
a2.set_xlabel(f"{NEWS_WINDOW} session mean sentiment quintile (ticker-days with news)")
a2.set_ylabel("mean next open-to-close, bps (95% CI)")
a2.set_title("Target by sentiment quintile, train split")
fig.suptitle(f"News sentiment{TAG}", x=0.01, ha="left", fontweight="bold", color=INK)
save(fig, "fig_sentiment.png")

# 8 market regime
mk = macro.orderBy("date").toPandas()
lo, hi = macro_info["vol_regime_thresholds_train"].values()
fig, ax = plt.subplots(figsize=(11, 4))
ax.plot(mk.date, mk.mkt_vol_20 * 100, color=BLUE, lw=1.4)
for level, name in [(lo, "calm | normal"), (hi, "normal | stressed")]:
    ax.axhline(level * 100, color=INK2, lw=1, ls="--")
    ax.annotate(f"{name} {level * 100:.1f}%", xy=(0.005, level * 100), xycoords=("axes fraction", "data"), xytext=(0, 3),
                textcoords="offset points", va="bottom", color=INK2, fontsize=8,
                bbox=dict(boxstyle="square,pad=0.15", fc=SURFACE, ec="none"))
starts = [mk.date.min(), np.datetime64(f"{TRAIN_END + 1}-01-01"), np.datetime64(f"{VAL_END + 1}-01-01")]
for start, name in zip(starts, ["train", "validation", "test"]):
    if start != starts[0]:
        ax.axvline(start, color=AXIS, lw=1)
    ax.annotate(name, xy=(start, 1), xycoords=("data", "axes fraction"), xytext=(4, -4), textcoords="offset points",
                va="top", color=MUTED, fontsize=8)
ax.set_ylabel("20 session realized vol, annualized %")
ax.set_title(f"Market volatility regime ({macro_info['market_source']}), thresholds = train terciles{TAG}")
save(fig, "fig_macro_regime.png")

# COMMAND ----------

# MAGIC %md ## Write the summary

# COMMAND ----------


def md_table(rows, cols, nd=4):
    head = "| " + " | ".join(cols) + " |\n|" + "---|" * len(cols) + "\n"
    return head + "".join("| " + " | ".join(fmt(r.get(c), nd) if isinstance(r.get(c), float) else str(r.get(c, "")) for c in cols) + " |\n" for r in rows)


stat_cols = ["feature", "count", "mean", "std", "min", "q1", "median", "q3", "max", "skewness", "kurtosis"]
tables = [
    f"<!-- generated by notebooks/02b_eda_cleaning_and_nlp.py, mode={summary['mode']} -->\n",
    "## Rows by split\n\n" + md_table([{"split": k, "rows": v} for k, v in sorted(summary["split_rows"].items())], ["split", "rows"]),
    "## Coverage by ticker\n\n" + md_table(summary["coverage"], list(summary["coverage"][0].keys())),
    "## Duplicates\n\n" + md_table([{"table": k, **v} for k, v in summary["duplicates"].items()], ["table"] + sorted({c for v in summary["duplicates"].values() for c in v})),
    "## Summary statistics, train\n\n" + md_table(summary["stats_train"], stat_cols),
    "## Target by ticker\n\n" + md_table(summary["stats_target_by_ticker"], ["ticker"] + stat_cols[1:]),
    "## Outliers by split\n\n" + md_table(summary["outliers_by_split"], ["split", "feature", "non_null", "iqr_outliers", "z_outliers", "both", "iqr_rate", "z_rate"]),
    "## After treatment, train\n\n" + md_table(summary["stats_after_treatment_train"], stat_cols),
    "## Sentiment by source\n\n" + md_table(summary["sentiment"]["stats_by_source"], ["source"] + stat_cols),
    "## Ablation tiers\n\n" + md_table([{"tier": k, "vector_size": v["vector_size"]} for k, v in summary["ablation_tiers"].items()], ["tier", "vector_size"]),
]
(OUT / "eda_tables.md").write_text("\n".join(tables))
(OUT / "eda_summary.json").write_text(json.dumps(summary, indent=2, default=str))
print("wrote", OUT / "eda_summary.json", "and", OUT / "eda_tables.md")
