from __future__ import annotations

import csv
import hashlib
import json
import math
import platform
import uuid
from datetime import datetime, timezone
from pathlib import Path

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.regression import RandomForestRegressor
from pyspark.sql import functions as F

from .backtest import daily_portfolio, performance, policy_condition, select_policy
from .features import feature_names, temporal_partitions
from .spark import calendar_frame
from .storage import save_json, utcnow


def fit_models(train, cfg):
    columns = feature_names(cfg)
    assembler = VectorAssembler(inputCols=columns, outputCol="features", handleInvalid="error")
    common = dict(featuresCol="features", numTrees=cfg["trees"], maxDepth=cfg["max_depth"],
                  minInstancesPerNode=cfg["min_instances_per_node"], seed=cfg["seed"])
    reg = Pipeline(stages=[assembler, RandomForestRegressor(labelCol="target_return", **common)]).fit(train)
    cls = Pipeline(stages=[assembler, RandomForestClassifier(labelCol="label_up", **common)]).fit(train)
    return reg, cls


def predict(frame, reg, cls):
    result = reg.transform(frame)
    # Apply the classifier estimator directly to the same assembled features.
    classifier = cls.stages[-1].copy({cls.stages[-1].predictionCol: "predicted_class"})
    result = classifier.transform(result)
    return result.withColumn("p_up", vector_to_array("probability")[1])


def predictive_metrics(pred, train_mean, radius):
    err = F.col("prediction") - F.col("target_return")
    row = pred.agg(
        F.count("*").alias("rows"), F.sqrt(F.avg(err ** 2)).alias("rmse"),
        F.avg(F.abs(err)).alias("mae"),
        F.sqrt(F.avg((F.col("target_return") - train_mean) ** 2)).alias("constant_train_mean_rmse"),
        F.sqrt(F.avg(F.col("target_return") ** 2)).alias("zero_return_rmse"),
        F.avg(((F.col("prediction") > 0) == (F.col("target_return") > 0)).cast("double")).alias("return_direction_accuracy"),
        F.avg(((F.col("p_up") >= .5) == (F.col("label_up") == 1)).cast("double")).alias("classifier_accuracy"),
        F.avg((F.col("p_up") - F.col("label_up")) ** 2).alias("brier_score"),
        F.avg((F.abs(err) <= radius).cast("double")).alias("empirical_interval_coverage"),
        F.avg("label_up").alias("positive_label_fraction"),
        F.countDistinct("label_up").alias("classes")).first().asDict()
    row["roc_auc"] = (BinaryClassificationEvaluator(labelCol="label_up", rawPredictionCol="p_up",
                                                   metricName="areaUnderROC").evaluate(pred)
                      if row.pop("classes") == 2 else None)
    return row


def write_csv(path, rows, fieldnames=None):
    rows = list(rows)
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows and not fieldnames:
        return
    with path.open("w", newline="", encoding="utf-8") as out:
        writer = csv.DictWriter(out, fieldnames=fieldnames or list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def run_experiment(spark, cfg, run_name=None):
    root = Path(cfg["root"])
    run_id = run_name or (datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6])
    report_dir, model_dir = root / "reports" / run_id, root / "models" / run_id
    if report_dir.exists() or model_dir.exists():
        raise FileExistsError(f"Run {run_id} already exists; use a new name to preserve results.")
    report_dir.mkdir(parents=True)
    frame = spark.read.parquet(str(root / "gold" / "features"))
    parts = {name: data.cache() for name, data in temporal_partitions(frame, cfg).items()}
    stats = {}
    for name, data in parts.items():
        stats[name] = data.agg(F.count("*").alias("rows"),
                              F.sum(F.col("target_return").isNull().cast("long")).alias("missing_outcomes"),
                              F.min("date").alias("first_signal_date"), F.max("date").alias("last_signal_date"),
                              F.max("next_date").alias("last_outcome_date")).first().asDict()
        if stats[name]["rows"] < cfg["min_partition_rows"]:
            raise ValueError(f"Too few feature-ready rows in {name}: {stats[name]}. Adjust dates or collect more data.")
        if cfg["strict_outcomes"] and stats[name]["missing_outcomes"]:
            raise ValueError(f"{name} contains {stats[name]['missing_outcomes']} missing next-session outcomes. "
                             "Repair coverage or shorten the data window; do not silently remove losing/delisted stocks.")
    parts = {name: data.filter(F.col("target_return").isNotNull()) for name, data in parts.items()}
    for name, stat in stats.items():
        if stat["rows"] - stat["missing_outcomes"] < cfg["min_partition_rows"]:
            raise ValueError(f"Too few labeled rows in {name} after missing-outcome exclusions.")
    if parts["train"].select("label_up").distinct().count() != 2:
        raise ValueError("Training requires both positive and nonpositive returns.")
    if cfg.get("use_text"):
        for name, data in parts.items():
            if data.filter(F.col("text_count") > 0).count() == 0:
                raise ValueError(f"No time-eligible text in {name}; collect aligned history before claiming a text experiment.")
    train_mean = parts["train"].agg(F.avg("target_return")).first()[0]
    reg, cls = fit_models(parts["train"], cfg)
    predictions = {name: predict(parts[name], reg, cls).cache() for name in ("validation", "calibration", "test")}
    policy, candidates = select_policy(predictions["validation"], cfg)
    calibration = predictions["calibration"].withColumn("_abs_error", F.abs(F.col("prediction") - F.col("target_return")))
    n = calibration.count()
    # Finite-sample rank correction; no exchangeability guarantee is claimed for market time series.
    q = min(1.0, math.ceil((n + 1) * (1 - cfg["interval_alpha"])) / n)
    radius = calibration.approxQuantile("_abs_error", [q], 0.0)[0]
    scores = {name: predictive_metrics(predictions[name], train_mean, radius) for name in ("validation", "test")}
    calendar = calendar_frame(spark, cfg["start"], cfg["end"])
    # Entry dates correspond to signal dates in the test range. This also handles weekend boundaries.
    test_dates = calendar.filter((F.col("date") >= F.lit(cfg["calibration_end"]).cast("date")) &
                                 (F.col("next_date") < F.lit(cfg["end"]).cast("date")))
    test_sessions = test_dates.select(F.col("next_date").alias("date"))
    daily = daily_portfolio(predictions["test"], test_sessions, cfg, policy)
    daily_rows = [row.asDict() for row in daily.collect()]  # One row per session, never the raw bar panel.
    if not daily_rows:
        raise ValueError("No evaluation sessions.")
    strategy_scores = {name: performance([row[name] for row in daily_rows])
                       for name in ("strategy", "eligible_equal_weight_intraday", "momentum_intraday")}
    strategy_scores["cash"] = performance([0.0] * len(daily_rows))
    growth = {k: 1.0 for k in ("strategy", "eligible_equal_weight_intraday", "momentum_intraday")}
    for row in daily_rows:
        for key in growth:
            growth[key] *= 1 + row[key]
            row[f"{key}_equity"] = growth[key]
    write_csv(report_dir / "daily_backtest.csv", daily_rows)
    predictions["test"].select("symbol", "date", "next_date", "target_return", "prediction", "p_up",
                               policy_condition(policy).alias("buy")).write.mode("error").parquet(str(report_dir / "test_predictions"))
    reg.write().save(str(model_dir / "regressor")); cls.write().save(str(model_dir / "classifier"))
    importance = sorted(zip(feature_names(cfg), map(float, reg.stages[-1].featureImportances)), key=lambda x: -x[1])
    write_csv(report_dir / "feature_importance.csv", [{"feature": k, "importance": v} for k, v in importance])
    evidence = {"run_id": run_id, "created_at_utc": utcnow(), "data_kind": cfg["provider"],
                "synthetic": cfg["provider"] == "synthetic", "config": cfg,
                "python_version": platform.python_version(), "spark_version": spark.version,
                "partitions": stats, "predictive_metrics": scores, "portfolio_metrics": strategy_scores,
                "test_trades": sum(r["trades"] for r in daily_rows), "policy": policy,
                "validation_candidates": candidates, "interval": {"radius": radius, "alpha": cfg["interval_alpha"],
                "calibration_rows": n, "interpretation": "Empirical pooled residual interval; no time-series coverage guarantee."},
                "feature_columns": feature_names(cfg), "mean_train_return": train_mean}
    from .storage import raw_root
    # Freeze a small manifest copy with the experiment; raw data itself remains outside Git.
    snapshot = [json.loads(p.read_text()) for p in sorted(raw_root(cfg).rglob("manifest.json"))]
    snapshot_digest = hashlib.sha256(json.dumps(snapshot, sort_keys=True).encode()).hexdigest()
    save_json(report_dir / "input_manifests.json", snapshot)
    evidence["input_manifest_sha256"] = snapshot_digest
    save_json(report_dir / "metrics.json", evidence)
    save_json(model_dir / "metadata.json", evidence)
    save_json(root / "models" / "latest.json", {"run_id": run_id})
    save_json(root / "reports" / "latest.json", {"run_id": run_id})
    for data in predictions.values():
        data.unpersist()
    generate_signals(spark, cfg, run_id)
    from .report import render_report
    render_report(report_dir)
    return evidence


def generate_signals(spark, cfg, run_id=None):
    root = Path(cfg["root"])
    run_id = run_id or json.loads((root / "models" / "latest.json").read_text())["run_id"]
    model_dir, out = root / "models" / run_id, root / "reports" / run_id
    meta = json.loads((model_dir / "metadata.json").read_text())
    # Changing the provider/universe/feature definition would invalidate these saved models.
    for key in ("provider", "feed", "interval", "adjustment", "symbols", "benchmark", "cost_bps_per_side", "use_text"):
        if cfg[key] != meta["config"][key]:
            raise ValueError(f"Config {key} differs from the saved model; train a matching model.")
    frame = spark.read.parquet(str(root / "gold" / "features"))
    latest = spark.read.parquet(str(root / "silver" / "daily")).agg(F.max("date")).first()[0]
    latest_frame = frame.filter((F.col("date") == F.lit(latest)) & F.col("features_ready"))
    reg = PipelineModel.load(str(model_dir / "regressor"))
    cls = PipelineModel.load(str(model_dir / "classifier"))
    scored = predict(latest_frame, reg, cls)
    radius = meta["interval"]["radius"]
    scored = scored.select("symbol", "date", "next_date", "prediction", "p_up",
                           (F.col("prediction") - radius).alias("return_lower"),
                           (F.col("prediction") + radius).alias("return_upper"),
                           F.when(policy_condition(meta["policy"]), "BUY_NEXT_OPEN").otherwise("STAY_CASH").alias("signal"))
    rows = [row.asDict() for row in scored.orderBy("symbol").collect()]
    present = {row["symbol"] for row in rows}
    for symbol in cfg["symbols"]:
        if symbol != cfg["benchmark"] and symbol not in present:
            rows.append({"symbol": symbol, "date": latest, "next_date": None, "prediction": None, "p_up": None,
                         "return_lower": None, "return_upper": None, "signal": "NO_CURRENT_FEATURES"})
    for row in rows:
        row["exit_rule"] = "Close at the end of the entry session; no overnight position."
        row["as_of_only"] = True
        row["data_kind"] = cfg["provider"]
    write_csv(out / "signals.csv", rows)
    save_json(out / "signals.json", {"as_of_session": latest, "run_id": run_id, "signals": rows,
                                    "notice": "Historical/as-of research signals. Never interpret an old data cutoff as a live signal."})
    return rows
