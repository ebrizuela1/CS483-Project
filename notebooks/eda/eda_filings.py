# Databricks notebook source
# eda of sec 10-K and 10-Q filings (requirement 3)
# input: filings and features tables of the run written by 02 and 03
# output: figures and filings_stats.md in the run eda/ folder
import os

import matplotlib.pyplot as plt
from pyspark.sql import functions as F

RUN = "fnspid_sip_10_2019_full"
T = f"dataset.{{}}.{RUN}_{{}}"
FIG = f"/Volumes/dataset/source_data/project_files/TradingCS483_multisource/{RUN}/eda"
os.makedirs(FIG, exist_ok=True)
out = []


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


filings = (
    spark.table(T.format("source_data", "filings"))
    .withColumn("form", F.regexp_replace("form", "/A$", ""))
    .withColumn("lag_days", F.datediff(F.to_date("filed_date"), F.to_date("financial_period_end")))
)
features = spark.table(T.format("features_and_predictions", "features"))

# COMMAND ----------

# reporting delay, days from the end of the reported period to the filing date
show("days from period end to filing", filings.filter("lag_days is not null").groupBy("form").agg(
    F.count("*").alias("filings"),
    F.percentile_approx("lag_days", 0.5).alias("median_days"),
    F.min("lag_days").alias("min_days"),
    F.max("lag_days").alias("max_days"),
).orderBy("form"))

p = filings.filter("lag_days is not null").select("form", "lag_days").toPandas()
forms = sorted(p.form.unique())
fig, ax = plt.subplots(figsize=(6, 3.5))
ax.boxplot([p[p.form == f].lag_days for f in forms], whis=1.5)
ax.set_xticks(range(1, len(forms) + 1), forms)
ax.set_title("days from period end to filing")
save("filings_lag_box")

# COMMAND ----------

# text length and tone by form, the model keeps only the first 200K characters
show("text and tone by form", filings.groupBy("form").agg(
    F.count("*").alias("filings"),
    F.percentile_approx("word_count", 0.5).alias("median_words"),
    F.avg(F.col("text_truncated").cast("int")).alias("share_truncated"),
    F.avg("tone").alias("mean_tone"),
).orderBy("form"))

show("missing financial facts by symbol", filings.groupBy("symbol").agg(
    F.count("*").alias("filings"),
    F.sum(F.col("revenue_growth").isNull().cast("int")).alias("no_revenue_growth"),
    F.sum(F.col("profit_margin").isNull().cast("int")).alias("no_profit_margin"),
    F.sum(F.col("liabilities_to_assets").isNull().cast("int")).alias("no_liabilities_to_assets"),
).orderBy("symbol"))

# COMMAND ----------

# are moves bigger right after a filing becomes usable? report_age_days is days since the latest filing was available
age = (
    F.when(F.col("report_age_days") <= 1, "0-1")
    .when(F.col("report_age_days") <= 5, "1-5")
    .when(F.col("report_age_days") <= 30, "5-30")
    .otherwise("30+")
)
moves = show("next session absolute return by report age (days)", features.filter("split != 'purged_boundary'").groupBy(age.alias("report_age")).agg(
    F.count("*").alias("rows"),
    F.avg(F.abs("target_return")).alias("mean_abs_return"),
    F.min("report_age_days").alias("k"),
).orderBy("k").drop("k"))

fig, ax = plt.subplots(figsize=(6, 3.5))
ax.bar(moves.report_age, moves.mean_abs_return * 100)
ax.set_xlabel("days since the latest filing was available")
ax.set_title("mean absolute next session return (%)")
save("filings_age_vs_abs_return")

with open(f"{FIG}/filings_stats.md", "w") as f:
    f.write(f"# filings eda, run `{RUN}`\n" + "".join(out))
