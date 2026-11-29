"""Causal features plus separately named, next-session outcome columns."""
from __future__ import annotations

from pathlib import Path
from time import perf_counter

from pyspark.sql import Window, functions as F

from .storage import save_json

BASE_FEATURES = ["ret_1", "ret_5", "ret_20", "ret_60", "sma_gap_5", "sma_gap_20",
                 "sma_gap_60", "volatility_20", "volume_ratio_20", "range_ratio",
                 "day_return", "rsi_14", "log_trend_20", "trend_fit_r2_20",
                 "benchmark_ret_1", "benchmark_ret_20", "benchmark_volatility_20"]
MINUTE_FEATURES = ["intraday_rv", "intraday_up_fraction", "last_hour_volume_share", "minute_coverage"]


def feature_names(cfg):
    from .textdata import TEXT_FEATURES
    return BASE_FEATURES + (MINUTE_FEATURES if cfg["interval"] == "1Min" else []) + (TEXT_FEATURES if cfg.get("use_text") else [])


def causal_features(daily):
    w = Window.partitionBy("symbol").orderBy("session_idx")
    df = daily.filter("session_valid")
    df = df.withColumn("_log_close", F.log("close"))
    for lag in (1, 5, 20, 60):
        df = df.withColumn(f"ret_{lag}", F.col("close") / F.lag("close", lag).over(w) - 1)
    df = df.withColumn("_change", F.col("close") - F.lag("close").over(w))
    df = (df.withColumn("_gain", F.greatest(F.col("_change"), F.lit(0.0)))
          .withColumn("_loss", F.greatest(-F.col("_change"), F.lit(0.0))))
    for n in (5, 20, 60):
        df = df.withColumn(f"sma_gap_{n}", F.col("close") / F.avg("close").over(w.rowsBetween(1 - n, 0)) - 1)
    w20, w14 = w.rowsBetween(-19, 0), w.rowsBetween(-13, 0)
    df = (df.withColumn("volatility_20", F.stddev_samp("ret_1").over(w20))
          .withColumn("volume_ratio_20", F.col("volume") / F.avg("volume").over(w20))
          .withColumn("range_ratio", (F.col("high") - F.col("low")) / F.col("close"))
          .withColumn("day_return", F.col("close") / F.col("open") - 1)
          .withColumn("_avg_gain", F.avg("_gain").over(w14))
          .withColumn("_avg_loss", F.avg("_loss").over(w14)))
    df = df.withColumn("rsi_14", F.when((F.col("_avg_gain") + F.col("_avg_loss")) == 0, 50.0)
                       .otherwise(100 * F.col("_avg_gain") / (F.col("_avg_gain") + F.col("_avg_loss"))))
    # A rolling least-squares line in log-price space: slope per session and its R².
    # This is a causal trend descriptor, not the earlier error-bounded PLA optimizer.
    df = (df.withColumn("log_trend_20", F.covar_samp("session_idx", "_log_close").over(w20) /
                        F.var_samp("session_idx").over(w20))
          .withColumn("trend_fit_r2_20", F.coalesce(F.pow(F.corr("session_idx", "_log_close").over(w20), 2), F.lit(0.0)))
          .withColumn("history_complete", (F.col("session_idx") - F.lag("session_idx", 60).over(w)) == 60))
    return df.drop("_log_close", "_change", "_gain", "_loss", "_avg_gain", "_avg_loss")


def make_features(daily, cfg):
    features = causal_features(daily)
    benchmark = features.filter((F.col("symbol") == cfg["benchmark"]) & F.col("history_complete")).select(
        "date", F.col("ret_1").alias("benchmark_ret_1"), F.col("ret_20").alias("benchmark_ret_20"),
        F.col("volatility_20").alias("benchmark_volatility_20"))
    features = features.join(benchmark, "date", "left").filter(F.col("symbol") != cfg["benchmark"])
    # Join to the exchange calendar's next session, NEVER to the next observed row.
    outcomes = daily.filter("session_valid").select(
        "symbol", F.col("date").alias("next_date"), F.col("open").alias("target_open"),
        F.col("close").alias("target_close"), F.col("session_close").alias("target_available_at"))
    features = (features.join(outcomes, ["symbol", "next_date"], "left")
                .withColumn("target_return", F.col("target_close") / F.col("target_open") - 1)
                .withColumn("label_up", F.when(F.col("target_return").isNotNull(),
                                               (F.col("target_return") > 0).cast("double"))))
    if cfg.get("use_text"):
        from .textdata import join_text
        features = join_text(features, cfg)
    finite = F.col("history_complete")
    for key in feature_names(cfg):
        finite = finite & F.col(key).isNotNull() & ~F.isnan(key) & (F.abs(F.col(key)) < float("inf"))
    return features.withColumn("features_ready", F.coalesce(finite, F.lit(False)))


def build_gold(spark, cfg):
    started = perf_counter()
    root = Path(cfg["root"])
    daily = spark.read.parquet(str(root / "silver" / "daily"))
    frame = make_features(daily, cfg).cache()
    report = frame.agg(F.count("*").alias("rows"),
                       F.sum(F.col("features_ready").cast("long")).alias("feature_ready_rows"),
                       F.sum((F.col("features_ready") & F.col("target_return").isNull()).cast("long"))
                        .alias("ready_rows_without_next_session_outcome")).first().asDict()
    frame.write.mode("overwrite").partitionBy("year").parquet(str(root / "gold" / "features"))
    report["elapsed_seconds"] = perf_counter() - started
    save_json(root / "reports" / "feature_profile.json", {**report, "feature_columns": feature_names(cfg)})
    frame.unpersist()
    return report


def temporal_partitions(frame, cfg):
    ready = frame.filter("features_ready")
    train_cut = F.lit(cfg["train_end"]).cast("date")
    val_cut = F.lit(cfg["validation_end"]).cast("date")
    cal_cut = F.lit(cfg["calibration_end"]).cast("date")
    end_cut = F.lit(cfg["end"]).cast("date")
    # The target MUST be entirely within its partition: boundary-crossing labels are purged.
    cuts = {
        "train": (F.col("date") < train_cut) & (F.col("next_date") < train_cut),
        "validation": (F.col("date") >= train_cut) & (F.col("next_date") < val_cut),
        "calibration": (F.col("date") >= val_cut) & (F.col("next_date") < cal_cut),
        "test": (F.col("date") >= cal_cut) & (F.col("next_date") < end_cut),
    }
    return {name: ready.filter(condition) for name, condition in cuts.items()}
