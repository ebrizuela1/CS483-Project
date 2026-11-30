# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# daily feature table for CAT, WMT, XOM: the team's market and news features plus text embeddings and filing fundamentals
# point in time rule: a row's features only use news and filings whose available_at is at or before that row's cutoff
from pyspark.ml.feature import RegexTokenizer, StopWordsRemover, Word2Vec
from pyspark.ml.functions import vector_to_array
from pyspark.sql import Window
from pyspark.sql import functions as F

from signal_config import (
    CLEANED_DB, EMB_DIM, OUT_DB, PREFIX, SOURCE_DB, SPLIT_TRAIN_END, TICKERS, get_spark,
)

spark = get_spark()


def src(name):
    return spark.table(f"{SOURCE_DB}.{PREFIX}_{name}")


def cleaned(name):
    return spark.table(f"{CLEANED_DB}.{PREFIX}_{name}")


# COMMAND ----------

# base rows: one per ticker per trading day, with the team's target and cutoff
market = cleaned("market_features").filter(F.col("symbol").isin(TICKERS))
for t in TICKERS:
    market = market.withColumn(f"is_{t}", (F.col("symbol") == t).cast("double"))
news_feats = cleaned("news_features").drop("news_latest_available_at")
base = market.join(news_feats, ["symbol", "date"], "left")
# news since the previous trading day's cutoff is what is new for this row, weekends roll into Monday
keys = base.select("symbol", "date", "cutoff").withColumn(
    "prev_cutoff",
    F.coalesce(F.lag("cutoff").over(Window.partitionBy("symbol").orderBy("date")), F.col("cutoff") - F.expr("INTERVAL 1 DAY")),
)

# check the team's news features respect the cutoff, a violation here would leak the future into training
leaks = cleaned("news_features").join(market.select("symbol", "date", "cutoff"), ["symbol", "date"]).filter(
    F.col("news_latest_available_at") > F.col("cutoff")
).count()
print("news_features rows newer than their cutoff:", leaks)

# COMMAND ----------

# text: news headline plus summary, and filing text truncated to 20k chars, one shared word2vec model
news = (
    src("news")
    .select(
        F.explode("symbols").alias("symbol"),
        "content_hash",
        F.col("available_at").cast("timestamp").alias("available_at"),
        F.concat_ws(" ", "headline", "summary").alias("text"),
    )
    .filter(F.col("symbol").isin(TICKERS))
    .dropDuplicates(["symbol", "content_hash"])
)
filings = src("filings").select(
    "symbol",
    "form",
    F.col("available_at").cast("timestamp").alias("available_at"),
    F.substring("text", 1, 20000).alias("text"),
    F.col("tone").alias("filing_tone"),
    "revenue_growth",
    "profit_margin",
    "liabilities_to_assets",
).filter(F.col("symbol").isin(TICKERS))

tok = RegexTokenizer(inputCol="text", outputCol="raw_tokens", pattern=r"[^a-z]+", minTokenLength=2)
stop = StopWordsRemover(inputCol="raw_tokens", outputCol="tokens")


def tokens(df):
    return stop.transform(tok.transform(df.fillna("", ["text"])))


news_tok, filing_tok = tokens(news), tokens(filings)
# fit only on text public before the validation year, so later language never shapes the vectors
corpus = news_tok.select("tokens", "available_at").unionByName(filing_tok.select("tokens", "available_at"))
w2v = Word2Vec(vectorSize=EMB_DIM, minCount=5, windowSize=5, maxIter=3, seed=42, inputCol="tokens", outputCol="emb")
w2v_model = w2v.fit(corpus.filter(F.col("available_at") < F.lit(SPLIT_TRAIN_END).cast("timestamp")))


def embed(df):
    return w2v_model.transform(df).withColumn("emb", vector_to_array("emb"))


# COMMAND ----------

# news embedding: mean vector of the articles that became public since the previous cutoff
news_emb = (
    keys.join(embed(news_tok).select("symbol", "available_at", "emb"), "symbol")
    .filter((F.col("available_at") <= F.col("cutoff")) & (F.col("available_at") > F.col("prev_cutoff")))
    .groupBy("symbol", "date")
    .agg(*[F.avg(F.col("emb")[i]).alias(f"news_emb_{i}") for i in range(EMB_DIM)])
)

# filings: the latest filing public at the cutoff carries its fundamentals and text embedding until the next one
asof = keys.drop("prev_cutoff").join(embed(filing_tok).drop("text", "raw_tokens", "tokens"), "symbol").filter(
    F.col("available_at") <= F.col("cutoff")
)
latest = asof.groupBy("symbol", "date", "cutoff").agg(
    F.max("available_at").alias("last_filing_at"),
    *[F.max_by(c, "available_at").alias(c) for c in ["filing_tone", "revenue_growth", "profit_margin", "liabilities_to_assets"]],
    *[F.max_by(F.col("emb")[i], "available_at").alias(f"filing_emb_{i}") for i in range(EMB_DIM)],
    F.sum(((F.col("form") == "8-K") & (F.col("available_at") > F.col("cutoff") - F.expr("INTERVAL 30 DAYS"))).cast("int")).alias("n_8k_30d"),
).drop("cutoff")

# COMMAND ----------

features = (
    base.join(news_emb, ["symbol", "date"], "left")
    .join(latest, ["symbol", "date"], "left")
    .withColumn("days_since_filing", F.datediff(F.col("cutoff"), F.col("last_filing_at")))
    .withColumn("filing_recent", (F.col("days_since_filing") <= 5).cast("double"))
    .fillna(999, ["days_since_filing"])
    .drop("last_filing_at")
    .filter(F.col("target_return").isNotNull())
    # buy label: the next period's return is positive, trading costs are charged in the backtest when the position changes
    .withColumn("label", (F.col("target_return") > 0).cast("double"))
    .fillna(0.0)  # no news or no filing yet, the counts and days_since_filing tell the model a zero means missing
)
features.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{OUT_DB}.signal_features_daily")

# COMMAND ----------

f = spark.table(f"{OUT_DB}.signal_features_daily")
f.groupBy("symbol", F.year("date").alias("year")).agg(
    F.count("*").alias("rows"),
    F.round(F.avg((F.col("news_count_1d") > 0).cast("int")), 2).alias("news_days"),
    F.round(F.avg("label"), 3).alias("up_rate"),
    F.round(F.avg((F.col("days_since_filing") < 999).cast("int")), 2).alias("has_filing"),
).orderBy("symbol", "year").show(30)
# target_return should match the next row's return_1 if the team defines it as next day close to close
nxt = f.selectExpr("symbol", "date AS prev_date", "return_1 AS next_return_1")
chk = f.join(nxt, (f.symbol == nxt.symbol) & (f.next_date == nxt.prev_date)).select(
    F.corr("target_return", "next_return_1").alias("corr")
).first()
print("corr(target_return, next day's return_1):", chk["corr"])