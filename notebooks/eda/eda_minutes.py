# Databricks notebook source
# eda of alpaca minute bars (requirement 3)
# input: minutes table of the run written by 02_historical_sources
# output: figures and minutes_stats.md in the run eda/ folder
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


# regular session only, minute 0 is the 9:30 bar and minute 389 the 15:59 bar
ny = F.from_utc_timestamp(F.to_timestamp("timestamp"), "America/New_York")
m = (
    spark.table(T.format("source_data", "minutes"))
    .withColumn("ny", ny)
    .withColumn("session", F.to_date("ny"))
    .withColumn("minute", F.hour("ny") * 60 + F.minute("ny") - 570)
    .filter("minute >= 0 and minute < 390")
    .withColumn("ret", F.log(F.col("close") / F.col("open")))
)

# COMMAND ----------

# intraday profile: share of each session's volume traded in each minute, averaged over all sessions
w = Window.partitionBy("symbol", "session")
prof = (
    m.withColumn("vol_share", F.col("volume") / F.sum("volume").over(w))
    .groupBy("minute")
    .agg(F.avg("vol_share").alias("vol_share"), F.avg(F.abs("ret")).alias("abs_ret"))
    .orderBy("minute")
)
part = F.when(F.col("minute") < 30, "first 30 min").when(F.col("minute") >= 360, "last 30 min").otherwise("middle 330 min")
show("share of session volume by part of day", prof.groupBy(part.alias("part")).agg(F.sum("vol_share").alias("volume_share"), F.avg("abs_ret").alias("mean_abs_1min_return")).orderBy("part"))

p = prof.toPandas()
fig, ax = plt.subplots(1, 2, figsize=(12, 3.5))
ax[0].plot(p.minute, p.vol_share * 100)
ax[0].set_title("share of session volume per minute (%)")
ax[1].plot(p.minute, p.abs_ret * 1e4)
ax[1].set_title("mean absolute 1 minute return (bps)")
for a in ax:
    a.set_xticks([0, 90, 180, 270, 389], ["9:30", "11:00", "12:30", "14:00", "15:59"])
save("minutes_intraday_profile")

# COMMAND ----------

# realized volatility per session, the same quantity as the intraday_rv model feature
rv = m.groupBy("symbol", "session").agg(F.sqrt(F.sum(F.col("ret") ** 2)).alias("rv"))
show("daily realized volatility by symbol", rv.groupBy("symbol").agg(
    F.percentile_approx("rv", 0.5).alias("median_rv"),
    F.avg("rv").alias("mean_rv"),
    F.max("rv").alias("max_rv"),
).orderBy("symbol"))

monthly = rv.groupBy("symbol", F.date_trunc("month", "session").alias("month")).agg(F.avg("rv").alias("rv"))
show("highest volatility months, mean over symbols", monthly.groupBy("month").agg(F.avg("rv").alias("mean_rv")).orderBy(F.desc("mean_rv")).limit(5))

p = monthly.toPandas().pivot(index="month", columns="symbol", values="rv").sort_index()
fig, ax = plt.subplots(figsize=(12, 4))
for s in p.columns:
    ax.plot(p.index, p[s] * 100, lw=1, color="black" if s == "SPY" else None, label=s)
ax.set_title("monthly mean of daily realized volatility (%)")
ax.legend(ncol=6, fontsize=7)
save("minutes_monthly_rv")

# COMMAND ----------

with open(f"{FIG}/minutes_stats.md", "w") as f:
    f.write(f"# minute bar eda, run `{RUN}`\n" + "".join(out))
