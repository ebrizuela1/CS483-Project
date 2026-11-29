from __future__ import annotations

from pathlib import Path
from time import perf_counter

from pyspark.sql import Window, functions as F

from .spark import calendar_frame
from .storage import inventory, raw_root, save_json, utcnow

BAR_SCHEMA = ("symbol string, timestamp string, open double, high double, low double, close double, "
              "volume double, source string, feed string, interval string, adjustment string, retrieved_at string")


def read_bronze(spark, cfg):
    path = raw_root(cfg)
    if not path.exists():
        raise FileNotFoundError(f"No raw data at {path}. Run ingest or demo first.")
    return (spark.read.schema(BAR_SCHEMA).option("recursiveFileLookup", "true")
            .option("pathGlobFilter", "bars.jsonl.gz").json(str(path))
            .withColumn("timestamp", F.try_to_timestamp("timestamp"))
            .withColumn("retrieved_at", F.try_to_timestamp("retrieved_at"))
            .withColumn("date", F.to_date(F.from_utc_timestamp("timestamp", "America/New_York")))
            .filter(F.col("date").isNull() | ((F.col("date") >= F.lit(cfg["start"]).cast("date")) &
                    (F.col("date") < F.lit(cfg["end"]).cast("date"))))
            .filter(F.col("symbol").isNull() | F.col("symbol").isin(cfg["symbols"])))


def quality_filter(frame):
    finite = F.lit(True)
    for key in ("open", "high", "low", "close", "volume"):
        finite = finite & F.col(key).isNotNull() & ~F.isnan(key) & (F.abs(F.col(key)) < F.lit(float("inf")))
    valid = (finite & (F.least("open", "high", "low", "close") > 0) &
             (F.col("volume") > 0) & (F.col("high") >= F.greatest("open", "low", "close")) &
             (F.col("low") <= F.least("open", "close") + F.lit(1e-9)) & F.col("timestamp").isNotNull() &
             F.col("retrieved_at").isNotNull() & F.col("symbol").isNotNull())
    return frame.withColumn("valid", F.coalesce(valid, F.lit(False)))


def deduplicate(frame):
    # Latest retrieved snapshot wins; hash is a deterministic tie-breaker.
    frame = frame.withColumn("_hash", F.sha2(F.to_json(F.struct(*sorted(frame.columns))), 256))
    window = Window.partitionBy("symbol", "timestamp").orderBy(F.desc("retrieved_at"), F.desc("_hash"))
    return (frame.withColumn("_rank", F.row_number().over(window)).filter("_rank = 1")
            .drop("_hash", "_rank", "valid"))


def daily_from_minutes(bars, calendar, cfg):
    regular = (bars.join(F.broadcast(calendar), "date", "inner")
               .filter((F.col("timestamp") >= F.col("session_open")) &
                       (F.col("timestamp") < F.col("session_close"))))
    w = Window.partitionBy("symbol", "date").orderBy("timestamp")
    regular = (regular.withColumn("_prev", F.lag("close").over(w))
               .withColumn("_lr", F.log(F.col("close") / F.coalesce("_prev", "open"))))
    daily = regular.groupBy("symbol", "date").agg(
        F.min_by("open", "timestamp").alias("open"), F.max("high").alias("high"),
        F.min("low").alias("low"), F.max_by("close", "timestamp").alias("close"),
        F.sum("volume").alias("volume"), F.count("*").alias("minute_count"),
        F.sqrt(F.sum(F.col("_lr") ** 2)).alias("intraday_rv"),
        F.avg((F.col("close") > F.col("open")).cast("double")).alias("intraday_up_fraction"),
        F.sum(F.when(F.col("timestamp") >= F.col("session_close") - F.expr("INTERVAL 1 HOUR"),
                     F.col("volume")).otherwise(0.0)).alias("_last_hour_volume"),
        F.min("timestamp").alias("first_bar_at"), F.max("timestamp").alias("last_bar_at"))
    daily = (daily.join(calendar, "date", "inner")
             .withColumn("minute_coverage", F.col("minute_count") / F.col("expected_minutes"))
             .withColumn("last_hour_volume_share", F.col("_last_hour_volume") / F.col("volume"))
             .drop("_last_hour_volume"))
    # Require endpoint observations; do not silently pretend a midday quote is the open/close.
    return daily.withColumn("session_valid",
        (F.col("minute_coverage") >= cfg["min_minute_coverage"]) &
        (F.col("first_bar_at") == F.col("session_open")) &
        (F.col("last_bar_at") == F.col("session_close") - F.expr("INTERVAL 1 MINUTE")))


def build_silver(spark, cfg):
    started = perf_counter()
    root = Path(cfg["root"])
    raw = read_bronze(spark, cfg).cache()
    marked = quality_filter(raw).cache()
    raw_count = raw.count()
    bad = marked.filter(~F.col("valid"))
    bad_count = bad.count()
    bad.write.mode("overwrite").parquet(str(root / "silver" / "quarantine"))
    clean = deduplicate(marked.filter("valid")).cache()
    clean_count = clean.count()
    if clean_count == 0:
        raise ValueError("No valid market bars remain.")
    (clean.withColumn("year", F.year("date")).withColumn("month", F.month("date"))
     .repartition(cfg["shuffle_partitions"], "symbol").write.mode("overwrite")
     .partitionBy("year", "month").parquet(str(root / "silver" / "bars")))
    calendar = calendar_frame(spark, cfg["start"], cfg["end"])
    if cfg["interval"] == "1Min":
        daily = daily_from_minutes(clean, calendar, cfg)
    else:
        daily = (clean.select("symbol", "date", "open", "high", "low", "close", "volume")
                 .join(F.broadcast(calendar), "date", "inner").withColumn("session_valid", F.lit(True)))
    # Only sessions that have actually ended can enter features/evaluation.
    daily = daily.filter(F.col("session_close") < F.current_timestamp()).cache()
    coverage = daily.groupBy("symbol").agg(
        F.count("*").alias("observed_sessions"), F.sum(F.col("session_valid").cast("long")).alias("usable_sessions"),
        F.min("date").alias("first_date"), F.max("date").alias("last_date")).collect()
    daily_count = daily.count()
    (daily.withColumn("year", F.year("date")).write.mode("overwrite")
     .partitionBy("year").parquet(str(root / "silver" / "daily")))
    report = {"measured_at_utc": utcnow(), "source": cfg["provider"], "feed": cfg["feed"],
              "interval": cfg["interval"], "raw_rows_in_scope": raw_count,
              "invalid_rows": bad_count, "duplicate_rows_removed": raw_count - bad_count - clean_count,
              "clean_bar_rows": clean_count, "daily_rows": daily_count,
              "coverage_by_symbol": [r.asDict() for r in coverage],
              "requested_symbols": cfg["symbols"], "inventory": inventory(root)}
    report["elapsed_seconds"] = perf_counter() - started
    report["input_rows_per_second"] = raw_count / report["elapsed_seconds"]
    save_json(root / "reports" / "data_profile.json", report)
    raw.unpersist(); marked.unpersist(); clean.unpersist(); daily.unpersist()
    return report
