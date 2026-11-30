# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,imports
# text embedding extension of the baseline feature table
# input: the baseline gold table written by 03_multisource_features (same rows, splits, market, report, news features)
# adds: word2vec embeddings of the headlines that became public since the previous cutoff, and of the latest report's text
# point in time rule: a row only uses headlines and reports whose available_at is at or before that row's cutoff
from pyspark.ml.feature import RegexTokenizer, StopWordsRemover, Word2Vec
from pyspark.ml.functions import vector_to_array
from pyspark.sql import Window
from pyspark.sql import functions as F

from signal_config import EMB_DIM, bronze, get_spark, gold

spark = get_spark()

base = spark.table(gold("features"))
tickers = [r["symbol"] for r in base.select("symbol").distinct().orderBy("symbol").collect()]
print("baseline table", gold("features"), "tickers", tickers)
base.groupBy("split").agg(F.count("*").alias("rows"), F.min("date").alias("first"), F.max("date").alias("last")).orderBy("first").show()

# news since the previous trading day's cutoff is what is new for this row, weekends roll into Monday
keys = base.select("symbol", "date", "cutoff").withColumn(
    "prev_cutoff",
    F.coalesce(F.lag("cutoff").over(Window.partitionBy("symbol").orderBy("date")), F.col("cutoff") - F.expr("INTERVAL 1 DAY")),
)
# word2vec is fit only on text public before the validation split starts
fit_cutoff = base.filter(F.col("split") == "validation").agg(F.min("cutoff")).first()[0]
print("word2vec fit on text available before", fit_cutoff)

# COMMAND ----------

# headlines only, same as the baseline (FNSPID article bodies and generated summaries are not model inputs)
news = (
    spark.table(bronze("news"))
    .withColumn("symbol", F.explode("symbols"))
    .filter(F.col("symbol").isin(tickers))
    .select("symbol", "article_id", F.col("available_at").cast("timestamp").alias("available_at"), F.col("headline").alias("text"))
    .dropDuplicates(["symbol", "article_id"])
)
# 10-K and 10-Q text, the baseline keeps the first 200k characters, the embedding reads the first 20k
reports = spark.table(bronze("filings")).filter(F.col("symbol").isin(tickers)).select(
    "symbol", F.col("available_at").cast("timestamp").alias("available_at"), F.substring("text", 1, 20000).alias("text")
)

tok = RegexTokenizer(inputCol="text", outputCol="raw_tokens", pattern=r"[^a-z]+", minTokenLength=2)
stop = StopWordsRemover(inputCol="raw_tokens", outputCol="tokens")


def tokens(df):
    return stop.transform(tok.transform(df.fillna("", ["text"])))


news_tok, report_tok = tokens(news), tokens(reports)
corpus = news_tok.select("tokens", "available_at").unionByName(report_tok.select("tokens", "available_at"))
w2v = Word2Vec(vectorSize=EMB_DIM, minCount=5, windowSize=5, maxIter=3, seed=42, inputCol="tokens", outputCol="emb")
w2v_model = w2v.fit(corpus.filter(F.col("available_at") < F.lit(fit_cutoff)))


def embed(df):
    return w2v_model.transform(df).withColumn("emb", vector_to_array("emb"))


# COMMAND ----------

news_emb = (
    keys.join(embed(news_tok).select("symbol", "available_at", "emb"), "symbol")
    .filter((F.col("available_at") <= F.col("cutoff")) & (F.col("available_at") > F.col("prev_cutoff")))
    .groupBy("symbol", "date")
    .agg(*[F.avg(F.col("emb")[i]).alias(f"news_emb_{i}") for i in range(EMB_DIM)])
)
# the latest report public at the cutoff, carried until the next one
report_emb = (
    keys.drop("prev_cutoff")
    .join(embed(report_tok).select("symbol", "available_at", "emb"), "symbol")
    .filter(F.col("available_at") <= F.col("cutoff"))
    .groupBy("symbol", "date")
    .agg(*[F.max_by(F.col("emb")[i], "available_at").alias(f"report_emb_{i}") for i in range(EMB_DIM)])
)

emb_cols = [f"news_emb_{i}" for i in range(EMB_DIM)] + [f"report_emb_{i}" for i in range(EMB_DIM)]
features = (
    base.join(news_emb, ["symbol", "date"], "left")
    .join(report_emb, ["symbol", "date"], "left")
    .fillna(0.0, emb_cols)  # no new headline or no report yet, news_count_1d and report_missing say so
    .withColumn("label", (F.col("target_return") > 0).cast("double"))
)
features.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(gold("signal_features"))

# COMMAND ----------

f = spark.table(gold("signal_features"))
print("rows", f.count(), "same as baseline:", f.count() == base.count())
f.groupBy("split", "symbol").agg(
    F.count("*").alias("rows"),
    F.round(F.avg((F.col("news_emb_0") != 0).cast("int")), 2).alias("days_with_new_headlines"),
    F.round(F.avg((F.col("report_emb_0") != 0).cast("int")), 2).alias("days_with_report"),
    F.round(F.avg("label"), 3).alias("up_rate"),
).orderBy("split", "symbol").show(40)
for word in ["beat", "miss", "earnings"]:
    try:
        print(f"words closest to '{word}' in the embedding")
        w2v_model.findSynonyms(word, 6).show()
    except Exception:  # the word is rarer than minCount in these headlines
        print("  not in vocabulary")