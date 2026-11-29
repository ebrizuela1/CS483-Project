# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "\"PyYAML>=6,<7\"",
#   "\"requests>=2.32,<3\"",
#   "\"exchange-calendars>=4.5,<5\"",
#   "\"yfinance==1.8.0\"",
#   "\"beautifulsoup4>=4.12,<5\"",
# ]
# ///
# MAGIC %md
# MAGIC # TradingCS483 checkpoint
# MAGIC Run this in the actual shared workspace. Set both widgets below to existing paths.
# MAGIC This starts with a small offline Spark test, not a real-market download.

# COMMAND ----------

# MAGIC %pip install "PyYAML>=6,<7" "requests>=2.32,<3" "exchange-calendars>=4.5,<5" "yfinance==1.8.0" "beautifulsoup4>=4.12,<5"

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

from pathlib import Path
import sys

# Replace CATALOG with your catalog. The code path is found from this notebook's folder
# (notebooks/ at the repo root), so it works from any team member's Git folder or bundle sync.
CATALOG = "dataset" # catalog name
repo = next((p for p in [Path.cwd(), *Path.cwd().parents] if (p / "src" / "tradingcs483").exists()), None)
assert repo is not None, "run this notebook from the repo's notebooks/ folder so src/tradingcs483 can be found"

root = (
    f"/Volumes/{CATALOG}/source_data/"
    "project_files/daily_pilot"
)

assert (repo / "pyproject.toml").exists(), (
    "repo must point to the folder containing pyproject.toml"
)
assert (repo / "src" / "tradingcs483").exists()

sys.path.insert(0, str(repo / "src"))

print("Code:", repo)
print("Data:", root)

# COMMAND ----------

from tradingcs483.config import load_config
from tradingcs483.spark import session
from tradingcs483.demo import smoke

cfg = load_config(repo / "configs" / "pilot.yaml", root=root)
cfg["spark_master"] = None  # Reuse this notebook's attached classic Spark session.
spark = session(cfg)
validation = smoke(spark, root)
display(spark.createDataFrame([(validation["status"], validation["output_rows"], validation["sum_id"], spark.version)],
                             "status string, rows long, sum_id long, spark_version string"))
print(validation)

# COMMAND ----------

# MAGIC %md
# MAGIC Save the output and have each team member repeat the test. Instructor access must also
# MAGIC be verified separately. The following optional cell downloads a small daily pilot only
# MAGIC when RUN_REAL_PILOT is deliberately set to True.

# COMMAND ----------

RUN_REAL_PILOT = False
if RUN_REAL_PILOT:
    from tradingcs483.providers import ingest
    from tradingcs483.lake import build_silver
    from tradingcs483.features import build_gold
    from tradingcs483.model import run_experiment
    ingest(cfg)
    print(build_silver(spark, cfg))
    print(build_gold(spark, cfg))
    result = run_experiment(spark, cfg)
    print(result["run_id"])

# COMMAND ----------

# Download raw data and save
from tradingcs483.providers import ingest

print("Symbols:", cfg["symbols"])
print("Date range:", cfg["start"], "to", cfg["end"])

manifests = ingest(cfg)

print("Completed data shards:", len(manifests))

# COMMAND ----------

# Process raw data
from tradingcs483.lake import build_silver

silver_summary = build_silver(spark, cfg)
print(silver_summary)

# COMMAND ----------

# Compute features
from tradingcs483.features import build_gold

feature_summary = build_gold(spark, cfg)
print(feature_summary)

# COMMAND ----------

# Verify
daily = spark.read.parquet(f"{root}/silver/daily")
features = spark.read.parquet(f"{root}/gold/features")

display(daily.orderBy("symbol", "date").limit(20))
display(features.orderBy("symbol", "date").limit(20))

# COMMAND ----------

# DBTITLE 1,from tradingcs483.lake import read_bronze
from tradingcs483.lake import read_bronze

def table_name(layer, name):
    return f"`{CATALOG}`.`{layer}`.`{name}`"

outputs = [
    ("source_data", "daily_prices_pilot", read_bronze(spark, cfg)),
    ("cleaned_data", "daily_prices_pilot", daily),
    ("features_and_predictions", "model_features_pilot", features),
]

for layer, name, frame in outputs:
    destination = table_name(layer, name)

    frame.write.format("delta").saveAsTable(
        destination
    )

    print("Created:", destination)

# COMMAND ----------

from tradingcs483.model import run_experiment

result = run_experiment(spark, cfg)

print("Run ID:", result["run_id"])

# COMMAND ----------

import json

print(json.dumps(
    result["predictive_metrics"]["test"],
    indent=2
))

# COMMAND ----------

report_dir = Path(root) / "reports" / result["run_id"]

displayHTML(
    (report_dir / "report.html").read_text()
)

# COMMAND ----------

# DBTITLE 1,predictions = spark.read.parquet(
predictions = spark.read.parquet(
    str(report_dir / "test_predictions")
)

predictions.write.format("delta").saveAsTable(
    table_name("features_and_predictions", "test_predictions_pilot")
)