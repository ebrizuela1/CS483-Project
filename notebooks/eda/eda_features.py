# Databricks notebook source
# eda of the model feature table across sources and splits (requirement 3)
# input: features table of the run written by 03_multisource_features
# output: figures and features_stats.md in the run eda/ folder
import os

import matplotlib.pyplot as plt
import numpy as np
from pyspark.sql import Window
from pyspark.sql import functions as F

RUN = "fnspid_sip_10_2019_full"
T = f"dataset.{{}}.{RUN}_{{}}"
FIG = f"/Volumes/dataset/source_data/project_files/TradingCS483_multisource/{RUN}/eda"
os.makedirs(FIG, exist_ok=True)
out = []

MARKET = ["return_1", "return_5", "return_20", "volatility_20", "relative_volume_20", "session_return", "daily_range",
          "benchmark_return_1", "benchmark_return_5", "intraday_rv", "intraday_up_fraction", "last_hour_volume_share", "minute_coverage"]
REPORTS = ["report_age_days", "report_tone", "report_log_words", "revenue_growth", "profit_margin", "liabilities_to_assets"]
NEWS = ["news_count_1d", "news_count_7d", "news_mean_tone", "news_negative_fraction", "news_log_words"]
SPLITS = ["train", "validation", "calibration", "test"]


def show(title, df):
    pdf = df.toPandas()
    print(f"\n{title}\n{pdf.to_string(index=False)}")
    rows = ["| " + " | ".join(pdf.columns) + " |", "|" + " --- |" * len(pdf.columns)]
    rows += ["| " + " | ".join(f"{v:.4g}" if isinstance(v, float) else str(v) for v in r) + " |" for r in pdf.itertuples(index=False)]
    out.append(f"\n### {title}\n\n" + "\n".join(rows) + "\n")
    return pdf


def save(name):
    plt.tight_layout()
    plt.savefig(f"{FIG}/{name}.png", dpi=150)
    plt.close()


features = spark.table(T.format("features_and_predictions", "features")).filter("split != 'purged_boundary'")
split_order = F.array_position(F.array(*[F.lit(s) for s in SPLITS]), F.col("split"))

# COMMAND ----------

# target by split, up_share in test is the always up baseline the models must beat
show("target return by split", features.groupBy("split").agg(
    F.count("*").alias("rows"),
    F.avg("target_return").alias("mean"),
    F.stddev("target_return").alias("std"),
    F.avg((F.col("target_return") > 0).cast("int")).alias("up_share"),
    F.first(split_order).alias("k"),
).orderBy("k").drop("k"))

show("test up share by symbol", features.filter("split = 'test'").groupBy("symbol").agg(
    F.avg((F.col("target_return") > 0).cast("int")).alias("up_share"),
    F.avg("target_return").alias("mean_return"),
).orderBy("symbol"))

p = features.select("split", "target_return").toPandas()
fig, ax = plt.subplots(figsize=(7, 3.5))
bins = np.linspace(-0.06, 0.06, 61)
for s in SPLITS:
    ax.hist(p[p.split == s].target_return.clip(-0.06, 0.06), bins=bins, density=True, histtype="step", label=s)
ax.set_title("next session open to close return by split")
ax.legend()
save("features_target_by_split")

# COMMAND ----------

# distribution shift, medians of key inputs by split (2020 and 2022 were volatile years)
key = ["volatility_20", "intraday_rv", "relative_volume_20", "news_count_1d", "report_age_days"]
show("median of key features by split", features.groupBy("split").agg(
    *[F.percentile_approx(c, 0.5).alias(c) for c in key], F.first(split_order).alias("k")
).orderBy("k").drop("k"))

# COMMAND ----------

# persistence, lag 1 autocorrelation of the target within each stock
w = Window.partitionBy("symbol").orderBy("date")
lagged = features.withColumn("prev_target", F.lag("target_return").over(w))
show("lag 1 autocorrelation of target by symbol", lagged.groupBy("symbol").agg(
    F.corr("target_return", "prev_target").alias("autocorr"),
    F.count("prev_target").alias("pairs"),
).orderBy("symbol"))

# COMMAND ----------

# feature correlations on training rows, strongly correlated inputs share importance in a forest
cols = MARKET + REPORTS + NEWS
train = features.filter("split = 'train'").select(*cols, "target_return").toPandas()
corr = train.corr()
pairs = corr.loc[cols, cols].where(np.triu(np.ones((len(cols), len(cols))), 1).astype(bool)).stack()
top = pairs.reindex(pairs.abs().sort_values(ascending=False).index).head(10).reset_index()
top.columns = ["feature_a", "feature_b", "corr"]
show("most correlated feature pairs, train", spark.createDataFrame(top))
target = corr["target_return"].drop("target_return")
show("strongest correlations with target, train", spark.createDataFrame(
    target.reindex(target.abs().sort_values(ascending=False).index).head(8).reset_index().set_axis(["feature", "corr"], axis=1)
))

fig, ax = plt.subplots(figsize=(9, 8))
im = ax.imshow(corr.loc[cols, cols], cmap="RdBu_r", vmin=-1, vmax=1)
ax.set_xticks(range(len(cols)), cols, rotation=90, fontsize=7)
ax.set_yticks(range(len(cols)), cols, fontsize=7)
for b in [len(MARKET) - 0.5, len(MARKET) + len(REPORTS) - 0.5]:
    ax.axhline(b, color="black", lw=0.8)
    ax.axvline(b, color="black", lw=0.8)
fig.colorbar(im, shrink=0.7)
ax.set_title("feature correlation, train (market | reports | news)")
save("features_corr_heatmap")

with open(f"{FIG}/features_stats.md", "w") as f:
    f.write(f"# feature table eda, run `{RUN}`\n" + "".join(out))
