# Databricks notebook source
# side experiment: retrain the "+ reports + news" random forest with near duplicate headlines removed
# data question: do repeated (near duplicate) headlines hide or fake the news signal?
# run after 06_headline_dedup (uses its dedup/pairs and dedup/headline_keys).
#
# read only with respect to the main results:
# - reads the frozen gold feature table version recorded in feature_manifest.json and the bronze news table
# - writes no Delta tables, no experiment folder, no latest_experiment.json, no *_complete.json
# - every output goes to <run root>/dedup/side_experiment/
# the reported experiment in docs/ML.md is only read, for comparison.
# needs spark ml, so run with databricks environment version 4 or later (not default serverless)
import json
import math
import os
import time
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pyspark.ml import Pipeline
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.sql import functions as F
from pyspark.sql import Window

CONFIG_PATH = "/Volumes/dataset/source_data/project_files/TradingCS483_multisource/fnspid_sip_10_2019_full/config.json"
REPORTED_RUN_ID = "rf_20261130T030515_831d4b"  # the experiment reported in docs/ML.md
MAX_DIST = 0.5  # same story if jaccard distance <= this (06 saved pairs up to 0.7)

MARKET_FEATURES = ["return_1", "return_5", "return_20", "volatility_20", "relative_volume_20",
                   "session_return", "daily_range", "benchmark_return_1", "benchmark_return_5",
                   "intraday_rv", "intraday_up_fraction", "last_hour_volume_share", "minute_coverage",
                   "intraday_missing"]
REPORT_FEATURES = ["report_age_days", "report_tone", "report_log_words", "revenue_growth",
                   "profit_margin", "liabilities_to_assets", "report_missing",
                   "revenue_growth_missing", "profit_margin_missing", "liabilities_to_assets_missing"]
NEWS_FEATURES = ["news_count_1d", "news_count_7d", "news_mean_tone", "news_negative_fraction", "news_log_words"]


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def qid(value):
    return chr(96) + value.replace(chr(96), chr(96) * 2) + chr(96)


def table_name(cfg, layer, suffix):
    return ".".join(map(qid, [cfg["catalog"], cfg["schemas"][layer], cfg["dataset_id"] + "_" + suffix]))


def load_table(name, version=None):
    reader = spark.read
    if version is not None:
        reader = reader.option("versionAsOf", version)
    return reader.table(name)


cfg = read_json(CONFIG_PATH)
spark.conf.set("spark.sql.session.timeZone", "UTC")
ROOT = Path(cfg["root"])
DEDUP = ROOT / "dedup"
OUT = DEDUP / "side_experiment"
require((DEDUP / "pairs").exists(), "Run 06_headline_dedup first: missing dedup/pairs.")
os.makedirs(OUT, exist_ok=True)

reported = read_json(ROOT / "experiments" / REPORTED_RUN_ID / "metrics.json")
settings = reported["settings"]  # identical grid, costs, buffers, seed as the reported run
manifest = read_json(ROOT / "feature_manifest.json")
require(reported["feature_manifest"]["feature_table_version"] == manifest["feature_table_version"],
        "Feature table changed since the reported experiment; comparison would not be like for like.")
frame = load_table(manifest["feature_table"], manifest["feature_table_version"]).cache()
print("reported experiment:", REPORTED_RUN_ID, "| feature table version:", manifest["feature_table_version"], "| rows:", frame.count())

# COMMAND ----------
# 1. which headlines to drop. a headline is dropped for a ticker if an EARLIER headline for that same ticker
# is within MAX_DIST of it (ties broken by id). only past headlines decide, so no future information
# enters the features. direct pairs are used (not clusters) because chaining through a later headline would leak.
keys = spark.read.parquet(str(DEDUP / "headline_keys"))
pairs = spark.read.parquet(str(DEDUP / "pairs")).filter(F.col("dist") <= MAX_DIST)
k = keys.withColumn("symbol", F.explode("symbols")).select("id", "symbol", F.to_timestamp("available_at").alias("avail"))
both = pairs.select("a", "b").union(pairs.select(F.col("b").alias("a"), F.col("a").alias("b")))
earlier = (
    both.join(k.toDF("a", "symbol", "avail_a"), "a")
    .join(k.toDF("b", "symbol", "avail_b"), ["b", "symbol"])
    .filter((F.col("avail_a") < F.col("avail_b")) | ((F.col("avail_a") == F.col("avail_b")) & (F.col("a") < F.col("b"))))
)
drop = (
    earlier.select(F.col("b").alias("id"), "symbol").distinct()
    .join(keys.select("id", "article_id", "content_hash", "available_at"), "id")
    .drop("id")
    .cache()
)
print("ticker headline rows dropped as repeats:", drop.count())

# COMMAND ----------
# 2. rebuild the five news features exactly as notebook 03 add_news does, minus the dropped rows.
# returns a dataframe; nothing is written.
def news_panel(base, exclude=None):
    news = (load_table(table_name(cfg, "bronze", "news"))
            .withColumn("symbol", F.explode("symbols")).filter(F.col("symbol").isin(cfg["stocks"]))
            .withColumn("published", F.to_timestamp("created_at"))
            .withColumn("available", F.to_timestamp("available_at"))
            .dropDuplicates(["symbol", "article_id", "content_hash", "available_at"]))
    if exclude is not None:
        x = exclude.alias("x")
        cond = [F.col("n0." + c).eqNullSafe(F.col("x." + c)) for c in ("symbol", "article_id", "content_hash", "available_at")]
        news = news.alias("n0").join(x, cond, "left_anti")
    minimal = base.select("symbol", "date", "cutoff").alias("f")
    n = news.alias("n")
    joined = minimal.join(n, (F.col("f.symbol") == F.col("n.symbol")) &
                          (F.col("n.available") <= F.col("f.cutoff")) &
                          (F.col("n.available") > F.col("f.cutoff") - F.expr("INTERVAL 7 DAYS")), "left")
    order = Window.partitionBy("f.symbol", "f.date", "n.article_id").orderBy(F.col("n.available").desc_nulls_last(), F.col("n.content_hash").desc_nulls_last())
    joined = joined.withColumn("version_rank", F.row_number().over(order)).filter("version_rank = 1")
    return joined.groupBy(F.col("f.symbol").alias("symbol"), F.col("f.date").alias("date")).agg(
        F.count("n.article_id").cast("double").alias("news_count_7d"),
        F.sum(F.when(F.col("n.available") > F.col("f.cutoff") - F.expr("INTERVAL 1 DAY"), 1.0).otherwise(0.0)).alias("news_count_1d"),
        F.coalesce(F.avg("n.tone"), F.lit(0.0)).alias("news_mean_tone"),
        F.coalesce(F.avg(F.when(F.col("n.article_id").isNotNull(), (F.col("n.tone") < 0).cast("double"))), F.lit(0.0)).alias("news_negative_fraction"),
        F.log1p(F.coalesce(F.sum("n.word_count"), F.lit(0))).alias("news_log_words"),
        F.max("n.available").alias("news_latest_available_at"))


def with_news(base, panel):
    out = base.join(panel, ["symbol", "date"], "left")
    for name in NEWS_FEATURES:  # same cleaning as 03 finalize_features
        out = out.withColumn(name, F.when(F.col(name).isNotNull() & ~F.isnan(name) & (F.abs(F.col(name)) < float("inf")), F.col(name)).cast("double"))
    return out


base = frame.drop(*NEWS_FEATURES, "news_latest_available_at")

# sanity check: rebuilding WITHOUT dropping anything must reproduce the frozen news features
rebuilt = with_news(base, news_panel(base)).select("symbol", "date", *NEWS_FEATURES)
mismatch = rebuilt.alias("r").join(frame.select("symbol", "date", *NEWS_FEATURES).alias("o"), ["symbol", "date"]).filter(
    " OR ".join(f"NOT (abs(coalesce(r.{c}, 0) - coalesce(o.{c}, 0)) < 1e-9)" for c in NEWS_FEATURES)).count()
require(mismatch == 0, f"Rebuilt news features differ from the frozen table on {mismatch} rows; the side experiment would not be comparable.")
print("rebuild check passed: news features reproduced exactly")

dedup_frame = with_news(base, news_panel(base, drop)).cache()
require(dedup_frame.count() == frame.count(), "Row count changed.")
require(dedup_frame.filter(F.col("news_latest_available_at") > F.col("cutoff")).limit(1).count() == 0, "Future news entered features.")

compare = frame.select("symbol", "date", "split", F.col("news_count_7d").alias("before")).join(
    dedup_frame.select("symbol", "date", F.col("news_count_7d").alias("after")), ["symbol", "date"]).toPandas()
print(compare[["before", "after"]].describe())

# COMMAND ----------
# 3. training: same pipeline and selection as 04 fit_one_variant (median imputer fit on train,
# random forest grid scored by validation rmse, trade threshold chosen on validation growth,
# 90% residual interval from calibration, test scored once). predictions stay in memory.
def regression_scores(df, prediction_column="prediction"):
    error = F.col(prediction_column) - F.col("target_return")
    return df.agg(F.count("*").alias("test_rows"), F.avg(F.abs(error)).alias("mae"),
                  F.sqrt(F.avg(error ** 2)).alias("rmse"),
                  F.avg(((F.col(prediction_column) > 0) == (F.col("target_return") > 0)).cast("double")).alias("direction_accuracy"),
                  F.avg((F.col("target_return") > 0).cast("double")).alias("always_up_accuracy")).first().asDict()


def daily_strategy(df, buy_column, cost_bps):
    c = float(cost_bps) / 10000
    net = (1 + F.col("target_return")) * (1 - c) / (1 + c) - 1
    return (df.groupBy("next_date").agg(
        (F.sum(F.when(buy_column, net).otherwise(0.0)) / len(cfg["stocks"])).alias("net_return"),
        (F.sum(F.when(buy_column, F.col("target_return")).otherwise(0.0)) / len(cfg["stocks"])).alias("gross_return"),
        F.sum(buy_column.cast("long")).alias("trades")).withColumnRenamed("next_date", "date"))


def choose_policy(vp, cost_bps, buffers, minimum_trades):
    c = cost_bps / 10000
    breakeven = (1 + c) / (1 - c) - 1
    candidates = [{"mode": "cash", "threshold": None, "validation_log_growth": 0.0, "validation_trades": 0}]
    for buffer in buffers:
        threshold = breakeven + float(buffer)
        row = daily_strategy(vp, F.col("prediction") > threshold, cost_bps).agg(
            F.sum(F.log1p("net_return")).alias("growth"), F.sum("trades").alias("trades")).first()
        candidates.append({"mode": "threshold", "threshold": threshold,
                           "validation_log_growth": float(row["growth"]), "validation_trades": int(row["trades"])})
    eligible = [r for r in candidates if r["mode"] == "cash" or r["validation_trades"] >= minimum_trades]
    return max(eligible, key=lambda r: (r["validation_log_growth"], -r["validation_trades"])), candidates


def portfolio_statistics(returns):
    r = np.asarray(returns, dtype=float)
    wealth = np.cumprod(1 + r)
    peak = np.maximum.accumulate(np.concatenate(([1.0], wealth)))[1:]
    sd = float(r.std(ddof=1)) if len(r) > 1 else 0.0
    return {"sessions": len(r), "net_return": float(wealth[-1] - 1), "max_drawdown": float(np.min(wealth / peak - 1)),
            "annualized_volatility": sd * math.sqrt(252),
            "sharpe_zero_cash_rate": float(r.mean() / sd * math.sqrt(252)) if sd > 0 else None}


def fit_variant(df, variant, requested):
    train = df.filter(F.col("split") == "train")
    validation = df.filter(F.col("split") == "validation")
    non_null = train.agg(*[F.count(c).alias(c) for c in requested]).first().asDict()
    columns = [c for c in requested if non_null[c] > 0]
    outputs = ["imputed_" + c for c in columns]
    best, best_rmse, best_params, scores = None, float("inf"), None, []
    t0 = time.time()
    for p in settings["rf_grid"]:
        model = Pipeline(stages=[
            Imputer(strategy="median", inputCols=columns, outputCols=outputs),
            VectorAssembler(inputCols=outputs, outputCol="features", handleInvalid="error"),
            RandomForestRegressor(featuresCol="features", labelCol="target_return", predictionCol="prediction",
                                  numTrees=p["numTrees"], maxDepth=p["maxDepth"], minInstancesPerNode=10, seed=settings["seed"])]).fit(train)
        rmse = float(regression_scores(model.transform(validation))["rmse"])
        scores.append({"parameters": p, "validation_rmse": rmse})
        if rmse < best_rmse:
            best, best_rmse, best_params = model, rmse, p
    base_cols = ["symbol", "date", "next_date", "target_return", "return_5"]
    vp = best.transform(validation).select(*base_cols, "prediction").cache()
    policy, candidates = choose_policy(vp, settings["cost_bps_per_side"], settings["threshold_buffers"], settings["min_validation_trades"])
    radius = best.transform(df.filter(F.col("split") == "calibration")).select(
        F.abs(F.col("prediction") - F.col("target_return")).alias("e")).agg(
        F.percentile_approx("e", settings["interval_level"], 10000)).first()[0]
    buy = F.lit(False) if policy["mode"] == "cash" else F.col("prediction") > policy["threshold"]
    pred = (best.transform(df.filter(F.col("split") == "test")).select(*base_cols, "prediction")
            .withColumn("lower", F.col("prediction") - F.lit(float(radius)))
            .withColumn("upper", F.col("prediction") + F.lit(float(radius)))
            .withColumn("buy", buy).cache())
    test_metrics = regression_scores(pred)
    test_metrics["interval_coverage"] = float(pred.agg(F.avg(
        ((F.col("target_return") >= F.col("lower")) & (F.col("target_return") <= F.col("upper"))).cast("double"))).first()[0])
    daily = daily_strategy(pred, F.col("buy"), settings["cost_bps_per_side"]).withColumn("strategy", F.lit(variant)).toPandas().sort_values("date")
    try:
        importance = [{"feature": c, "importance": float(v)} for c, v in zip(columns, best.stages[-1].featureImportances)]
    except Exception as exc:  # same fallback as 04
        print("feature importance unavailable on this client:", type(exc).__name__)
        importance = [{"feature": c, "importance": float("nan")} for c in columns]
    print(f"{variant}: {time.time() - t0:.0f} s, params {best_params}, validation rmse {best_rmse:.6f}, policy {policy['mode']}")
    return {"variant": variant, "selected_parameters": best_params, "validation_rmse": best_rmse, "candidate_scores": scores,
            "policy": policy, "policy_candidates": candidates, "interval_radius": float(radius), "test_metrics": test_metrics,
            "feature_importance": importance,
            "portfolio": {**portfolio_statistics(daily["net_return"]), "trades": int(daily["trades"].sum()),
                          "gross_return": float((1 + daily["gross_return"]).prod() - 1)}}, daily


ALL = MARKET_FEATURES + REPORT_FEATURES + NEWS_FEATURES
# the original variant is refit too, so both sides of the comparison come from this same code
original, daily_original = fit_variant(frame, "market_reports_news", ALL)
deduped, daily_deduped = fit_variant(dedup_frame, "market_reports_news_dedup", ALL)

# COMMAND ----------
# 4. results, next to the reported numbers from docs/ML.md
rows = []
for m in reported["models"]:
    rows.append({"model": m["variant"] + " (reported)", **{k: m["test_metrics"][k] for k in ("mae", "rmse", "direction_accuracy", "interval_coverage")},
                 "policy": m["policy"]["mode"], "net_return": reported["portfolio_metrics"].get(m["variant"], {}).get("net_return")})
for m in (original, deduped):
    rows.append({"model": m["variant"] + " (this notebook)", **{k: m["test_metrics"][k] for k in ("mae", "rmse", "direction_accuracy", "interval_coverage")},
                 "policy": m["policy"]["mode"], "net_return": m["portfolio"]["net_return"]})
for r in reported["predictive_references"]:
    rows.append({"model": r["variant"], "mae": r["mae"], "rmse": r["rmse"], "direction_accuracy": r["direction_accuracy"]})
results = pd.DataFrame(rows)
print(results.to_string(index=False))
results.to_csv(OUT / "test_comparison.csv", index=False)

rep = next(m for m in reported["models"] if m["variant"] == "market_reports_news")
gap = abs(rep["test_metrics"]["rmse"] - original["test_metrics"]["rmse"])
print(f"refit vs reported market_reports_news rmse difference: {gap:.2e} (should be ~0; if not, compare only the two rows from this notebook)")

pd.concat([daily_original, daily_deduped]).to_csv(OUT / "daily_backtest.csv", index=False)
with open(OUT / "metrics.json", "w") as f:
    json.dump({"reported_run_id": REPORTED_RUN_ID, "max_distance": MAX_DIST, "dropped_ticker_headline_rows": drop.count(),
               "feature_table": manifest["feature_table"], "feature_table_version": manifest["feature_table_version"],
               "refit_vs_reported_rmse_gap": gap, "models": [original, deduped]}, f, indent=2, default=str)

# COMMAND ----------
# 5. figures
fig, ax = plt.subplots(1, 3, figsize=(15, 4))

c = compare[compare["before"] > 0]
ax[0].hist([c["before"], c["after"]], bins=30, label=["original", "deduped"])
ax[0].set_xlabel("news_count_7d (rows with news)")
ax[0].set_ylabel("ticker sessions")
ax[0].set_title("7 day headline count")
ax[0].legend()

imp = pd.DataFrame(original["feature_importance"]).merge(pd.DataFrame(deduped["feature_importance"]), on="feature", suffixes=("_original", "_dedup"))
imp = imp[imp["feature"].isin(NEWS_FEATURES)].set_index("feature")
imp.plot.barh(ax=ax[1])
ax[1].set_xlabel("random forest importance")
ax[1].set_title("news feature importance")

for name, d in (("original news", daily_original), ("deduped news", daily_deduped)):
    ax[2].plot(pd.to_datetime(d["date"]), (1 + d["net_return"]).cumprod() - 1, label=name)
ax[2].axhline(0, color="grey", linewidth=0.8)
ax[2].set_ylabel("cumulative net return")
ax[2].set_title("test period, after costs")
ax[2].tick_params(axis="x", rotation=30)
ax[2].legend()
plt.tight_layout()
plt.savefig(OUT / "dedup_vs_original.png", dpi=150)
plt.show()
print("outputs in", OUT)
