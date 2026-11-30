# Databricks notebook source
# eda of fnspid news headlines (requirement 3)
# input: news and features tables of the run written by 02 and 03
# output: figures and news_stats.md in the run eda/ folder
import os

import matplotlib.pyplot as plt
from pyspark.sql import Window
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


news = (
    spark.table(T.format("source_data", "news"))
    .withColumn("symbol", F.col("symbols")[0])
    .withColumn("day", F.to_date("publication_date"))
)
features = spark.table(T.format("features_and_predictions", "features"))

# COMMAND ----------

# weekend headlines exist but there is no session to trade them, so 03 moves text to the next open
days = show("headlines by weekday", news.groupBy(F.date_format("day", "E").alias("weekday"), F.dayofweek("day").alias("d")).agg(
    F.count("*").alias("headlines")
).withColumn("share", F.col("headlines") / F.sum("headlines").over(Window.partitionBy())).orderBy("d").drop("d"))

fig, ax = plt.subplots(figsize=(6, 3.5))
ax.bar(days.weekday, days.share * 100)
ax.set_title("share of headlines by weekday (%)")
save("news_weekday")

show("headlines per symbol", news.groupBy("symbol").agg(
    F.count("*").alias("headlines"),
    F.countDistinct("day").alias("days_with_news"),
    F.percentile_approx("word_count", 0.5).alias("median_words"),
).orderBy(F.desc("headlines")))

# COMMAND ----------

# word list tone, most headlines contain no listed word and score 0
show("tone by symbol", news.groupBy("symbol").agg(
    F.avg((F.col("tone") != 0).cast("int")).alias("share_nonzero_tone"),
    F.avg("tone").alias("mean_tone"),
    F.avg((F.col("tone") < 0).cast("int")).alias("share_negative"),
).orderBy("symbol"))

tone = news.filter("tone != 0").select("tone").toPandas()
fig, ax = plt.subplots(figsize=(6, 3.5))
ax.hist(tone.tone, bins=40)
ax.set_title(f"headline tone, nonzero only ({len(tone)} of {news.count()} headlines)")
save("news_tone_hist")

# COMMAND ----------

# do days with more headlines come before bigger moves? news_count_1d is already lagged to the next session
bucket = (
    F.when(F.col("news_count_1d") == 0, "0")
    .when(F.col("news_count_1d") <= 2, "1-2")
    .when(F.col("news_count_1d") <= 5, "3-5")
    .when(F.col("news_count_1d") <= 10, "6-10")
    .otherwise("11+")
)
moves = show("next session absolute return by headline count", features.filter("split != 'purged_boundary'").groupBy(bucket.alias("headlines_1d")).agg(
    F.count("*").alias("rows"),
    F.avg(F.abs("target_return")).alias("mean_abs_return"),
    F.avg((F.col("target_return") > 0).cast("int")).alias("up_share"),
    F.min("news_count_1d").alias("k"),
).orderBy("k").drop("k"))

fig, ax = plt.subplots(figsize=(6, 3.5))
ax.bar(moves.headlines_1d, moves.mean_abs_return * 100)
ax.set_xlabel("headlines in the prior day")
ax.set_title("mean absolute next session return (%)")
save("news_count_vs_abs_return")

with open(f"{FIG}/news_stats.md", "w") as f:
    f.write(f"# news eda, run `{RUN}`\n" + "".join(out))
