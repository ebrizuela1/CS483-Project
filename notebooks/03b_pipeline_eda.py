# Databricks notebook source
# eda and cleaning diagnostics for the tables the model uses (requirement 3)
# input: run tables written by 02_historical_sources and 03_multisource_features
# output: figures and stats.md in the run eda/ folder on the volume
import os

import matplotlib.pyplot as plt
from pyspark.sql import Window
from pyspark.sql import functions as F

RUN = "fnspid_sip_cat_xom_wmt_2019_full"
T = f"dataset.{{}}.{RUN}_{{}}"
FIG = f"/Volumes/dataset/source_data/project_files/TradingCS483_multisource/{RUN}/eda"
os.makedirs(FIG, exist_ok=True)

daily = spark.table(T.format("source_data", "daily")).withColumn("date", F.to_date("date"))
minutes = spark.table(T.format("source_data", "minutes")).withColumn("ts", F.to_timestamp("timestamp"))
news = spark.table(T.format("source_data", "news"))
filings = spark.table(T.format("source_data", "filings"))
features = spark.table(T.format("features_and_predictions", "features"))

report = [f"# eda stats, run `{RUN}`\n"]


def cell(v):
    # summary() returns numbers as strings, so round those too
    try:
        f = float(v)
    except (TypeError, ValueError):
        return str(v)
    if isinstance(v, (int, bool)):
        return str(v)
    return str(int(f)) if f.is_integer() and abs(f) < 1e6 else f"{f:.4g}"


def section(title):
    print(f"\n== {title}")
    report.append(f"\n## {title}\n")


def show(title, df):
    """print a small spark result and append it to stats.md as a markdown table"""
    pdf = df.toPandas()
    print(title)
    print(pdf.to_string(index=False))
    rows = ["| " + " | ".join(pdf.columns) + " |", "|" + " --- |" * len(pdf.columns)]
    rows += ["| " + " | ".join(cell(v) for v in r) + " |" for r in pdf.itertuples(index=False)]
    report.append(f"\n### {title}\n\n" + "\n".join(rows) + "\n\n")


def note(text):
    print(text)
    report.append(f"- {text}\n")


def null_counts(df):
    return df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns])


def outliers(df, col, by="symbol"):
    """iqr fences and abs z score above 3, fitted per group since scales differ by stock"""
    s = df.groupBy(by).agg(
        F.percentile_approx(col, 0.25, 10000).alias("q1"),
        F.percentile_approx(col, 0.75, 10000).alias("q3"),
        F.mean(col).alias("m"),
        F.stddev(col).alias("sd"),
    ).withColumn("lo", F.col("q1") - 1.5 * (F.col("q3") - F.col("q1"))).withColumn("hi", F.col("q3") + 1.5 * (F.col("q3") - F.col("q1")))
    return df.join(s, by).groupBy(by, "lo", "hi").agg(
        F.count(col).alias("n"),
        F.sum(((F.col(col) < F.col("lo")) | (F.col(col) > F.col("hi"))).cast("int")).alias("iqr_outliers"),
        F.sum((F.abs((F.col(col) - F.col("m")) / F.col("sd")) > 3).cast("int")).alias("z_gt_3"),
    ).orderBy(by)


def save(name):
    plt.tight_layout()
    plt.savefig(f"{FIG}/{name}.png", dpi=150)
    plt.close()


# COMMAND ----------

section("1. daily bars (yahoo)")
w = Window.partitionBy("symbol").orderBy("date")
daily = daily.withColumn("daily_return", F.col("close") / F.lag("close").over(w) - 1)

show("rows per symbol", daily.groupBy("symbol").agg(F.count("*").alias("rows"), F.min("date").alias("first"), F.max("date").alias("last")).orderBy("symbol"))
show("summary", daily.select("open", "high", "low", "close", "volume", "daily_return").summary())
show("null counts", null_counts(daily))
note(f"duplicate symbol days: {daily.groupBy('symbol', 'date').count().filter('count > 1').count()}")
bad_ohlc = daily.filter(
    (F.col("high") < F.greatest("open", "close", "low")) | (F.col("low") > F.least("open", "close", "high")) | (F.col("volume") < 0)
)
note(f"ohlc integrity violations: {bad_ohlc.count()}")
show("daily_return outliers", outliers(daily.dropna(subset=["daily_return"]), "daily_return"))
show("volume outliers", outliers(daily, "volume"))

# box plots per stock, whiskers at 1.5 iqr so points beyond are the outliers counted above
pdf = daily.dropna(subset=["daily_return"]).select("symbol", "daily_return", "volume").toPandas()
syms = sorted(pdf.symbol.unique())
fig, ax = plt.subplots(1, 2, figsize=(12, 4))
ax[0].boxplot([pdf[pdf.symbol == s].daily_return for s in syms], whis=1.5)
ax[0].set_title("daily close to close return")
ax[1].boxplot([pdf[pdf.symbol == s].volume / 1e6 for s in syms], whis=1.5)
ax[1].set_title("daily volume (millions)")
for a in ax:
    a.set_xticks(range(1, len(syms) + 1), syms)
save("box_daily_return_volume")

# COMMAND ----------

section("2. minute bars (alpaca)")
ny = F.from_utc_timestamp("ts", "America/New_York")
mins = F.hour(ny) * 60 + F.minute(ny)
minutes = minutes.withColumn("session", F.to_date(ny)).withColumn("regular", (mins >= 570) & (mins < 960))

show("bars per symbol", minutes.groupBy("symbol").agg(F.count("*").alias("bars"), F.avg(F.col("regular").cast("int")).alias("regular_share")).orderBy("symbol"))
show("null counts", null_counts(minutes.drop("ts", "session", "regular")))
note(f"duplicate symbol timestamps: {minutes.groupBy('symbol', 'ts').count().filter('count > 1').count()}")

# per session coverage, 390 regular minutes in a full session
sessions = minutes.filter("regular").groupBy("symbol", "session").agg(
    F.count("*").alias("bars"), F.sum("volume").alias("volume")
).withColumn("coverage", F.col("bars") / 390)
show("regular session summary", sessions.select("bars", "coverage", "volume").summary())
note(f"sessions below 50% coverage: {sessions.filter('coverage < 0.5').count()} of {sessions.count()}")
show("regular minute volume outliers", outliers(minutes.filter("regular"), "volume"))
for name in ["daily_quarantine", "minute_quarantine", "missing_daily_sessions"]:
    note(f"{name} rows: {spark.table(T.format('cleaned_data', name)).count()}")

# COMMAND ----------

section("3. news headlines (fnspid)")
tagged = news.withColumn("symbol", F.explode("symbols")).withColumn("month", F.substring("publication_date", 1, 7))

show("headlines per symbol", tagged.groupBy("symbol").agg(F.count("*").alias("headlines"), F.min("publication_date").alias("first"), F.max("publication_date").alias("last")).orderBy("symbol"))
show("headline summary", news.select("word_count", "tone").summary())
show("timestamp precision", news.groupBy("timestamp_precision").count())
show("null counts", null_counts(news.select("headline", "publication_date", "available_at", "url", "word_count", "tone")))
note(f"duplicate content hashes: {news.groupBy('content_hash').count().filter('count > 1').count()}")

monthly = tagged.groupBy("symbol", "month").count()
show("headlines per symbol month", monthly.select("count").summary())
show("headlines per month outliers", outliers(monthly, "count"))

pm = monthly.toPandas().pivot(index="month", columns="symbol", values="count").fillna(0).sort_index()
pm.plot.bar(figsize=(14, 4), width=0.8)
plt.ylabel("headlines")
plt.title("fnspid headlines per month")
plt.xticks(fontsize=6)
save("bar_headlines_per_month")

# COMMAND ----------

section("4. sec filings")
show("filings per symbol and form", filings.groupBy("symbol", "form").count().orderBy("symbol", "form"))
show("filing summary", filings.select("word_count", "tone", "revenue_growth", "profit_margin", "liabilities_to_assets").summary())
show("null counts", null_counts(filings.select("form", "filed_date", "available_at", "text", "revenue_growth", "profit_margin", "liabilities_to_assets")))
note(f"truncated texts: {filings.filter('text_truncated').count()}")

# COMMAND ----------

section("5. model feature table")
num = [c for c, t in features.dtypes if t == "double"]
show("rows per split", features.groupBy("split").count().orderBy("split"))
show("feature summary, part 1", features.select(*num[:12]).summary())
show("feature summary, part 2", features.select(*num[12:]).summary())

# null share per feature, the model fills these with the training median
nulls = features.select([F.avg(F.col(c).isNull().cast("int")).alias(c) for c in num]).toPandas().T[0].sort_values()
show("null share per feature", spark.createDataFrame([(k, float(v)) for k, v in nulls.items()], ["feature", "null_share"]))

train = features.filter("split = 'train'").dropna(subset=["target_return"])
corr = sorted(((c, train.stat.corr(c, "target_return")) for c in num if c != "target_return"), key=lambda x: -abs(x[1] or 0))
show("train correlation with target_return", spark.createDataFrame([(c, float(r) if r == r and r is not None else None) for c, r in corr], "feature string, corr double"))
show("target_return outliers", outliers(features.dropna(subset=["target_return"]), "target_return"))
show("intraday_rv outliers", outliers(features.dropna(subset=["intraday_rv"]), "intraday_rv"))

fp = features.dropna(subset=["target_return"]).select("symbol", "target_return", "intraday_rv").toPandas()
fsyms = sorted(fp.symbol.unique())
fig, ax = plt.subplots(1, len(fsyms), figsize=(12, 3.5), sharey=True)
for a, s in zip(ax, fsyms):
    a.hist(fp[fp.symbol == s].target_return, bins=60)
    a.set_title(s)
    a.set_xlabel("next session open to close return")
ax[0].set_ylabel("sessions")
save("hist_target_return")

plt.figure(figsize=(6, 4.5))
for s in fsyms:
    d = fp[fp.symbol == s]
    plt.scatter(d.intraday_rv, d.target_return.abs(), s=6, alpha=0.5, label=s)
plt.xlabel("intraday realized volatility (session t)")
plt.ylabel("abs next session return")
plt.legend()
plt.title("top feature vs target size")
save("scatter_rv_vs_abs_target")

# COMMAND ----------

# 6. missing values in the model feature table, raw and quarantine tables are clean (see sections 1 and 2)
nz = nulls[nulls > 0]
plt.figure(figsize=(8, 3.5))
plt.barh(nz.index, nz.values)
plt.xlabel("share of feature rows missing")
plt.title("missing model features (filled with training median in 04)")
save("bar_missing_features")

with open(f"{FIG}/stats.md", "w") as f:
    f.write("".join(report))
print("eda outputs in", FIG, sorted(os.listdir(FIG)))
