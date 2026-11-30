# Databricks notebook source
# near duplicate headline detection with minhash lsh (requirement 4, extra method)
# data question: how much fnspid headline volume is the same story reworded or republished,
# and how much does that inflate the news count features?
# methods: minhash lsh similarity join (pyspark.ml) + connected components / degree centrality on the
# headline similarity graph. 07_dedup_news_variant uses the saved pairs to retrain the news model.
# read only: reads the run news table, writes only to the run dedup/ folder.
# does not touch features, model, or backtest outputs, so reported results are unchanged.
# needs spark ml, so run with databricks environment version 4 or later (not default serverless)
import os
import time
import warnings

import matplotlib.pyplot as plt
import pandas as pd
from pyspark.ml.feature import HashingTF, MinHashLSH, NGram, RegexTokenizer
from pyspark.sql import Window
from pyspark.sql import functions as F

RUN = "fnspid_sip_10_2019_full"
NEWS = f"dataset.source_data.{RUN}_news"
OUT = f"/Volumes/dataset/source_data/project_files/TradingCS483_multisource/{RUN}/dedup"
THRESHOLDS = [0.3, 0.5, 0.7]  # jaccard distance, lower = more similar
CHOSEN = 0.5  # distance used for clusters and feature impact
TABLES = 5  # minhash hash tables, more = higher recall, slower
TABLE_SWEEP = [1, 2, 5, 10]
RECALL_SYMBOL = "CAT"  # brute force ground truth is computed on one ticker
SEED = 483
os.makedirs(OUT, exist_ok=True)
# the global row_number below is intentional (one time ordered id over ~57k headlines); silence its repeated notice
warnings.filterwarnings("ignore", message=".*No Partition Defined for Window operation.*")

report =[f"# headline dedup (minhash lsh), run `{RUN}`\n"]


def note(text):
    print(text)
    report.append(f"- {text}\n")


def table(title, pdf):
    print(f"\n{title}\n{pdf.to_string(index=False)}")
    rows = ["| " + " | ".join(map(str, pdf.columns)) + " |", "|" + " --- |" * len(pdf.columns)]
    rows += ["| " + " | ".join(f"{v:.4g}" if isinstance(v, float) else str(v) for v in r) + " |" for r in pdf.itertuples(index=False)]
    report.append(f"\n### {title}\n\n" + "\n".join(rows) + "\n\n")


def save(name):
    plt.tight_layout()
    plt.savefig(f"{OUT}/{name}.png", dpi=150)
    plt.close()


def similar_pairs(model, hashed_data, max_distance):
    """self similarity join -> (a, b, dist) with a < b. hashed_data must come from model.transform.
    the distance column is read by position because spark connect can ignore distCol and name it 'distCol'."""
    joined = model.approxSimilarityJoin(hashed_data, hashed_data, max_distance, distCol="dist")
    return joined.select(F.col("datasetA.id").alias("a"), F.col("datasetB.id").alias("b"), F.col(joined.columns[-1]).alias("dist")).filter("a < b")


# COMMAND ----------
# 1. shingles: lowercase word tokens plus word bigrams, as a set per headline.
# bigrams keep word order, unigrams keep short headlines comparable.
news = spark.table(NEWS).select("article_id", "headline", "symbols", "publication_date", "available_at", "content_hash").filter(F.col("headline").isNotNull())
# deterministic id, ordered by time so the smallest id in a cluster is the earliest headline
news = news.withColumn("id", F.row_number().over(Window.orderBy("available_at", "publication_date", "headline", "article_id", "content_hash")))

docs = RegexTokenizer(inputCol="headline", outputCol="tokens", pattern="[^a-z0-9$%&']+", toLowercase=True).transform(news)
docs = NGram(n=2, inputCol="tokens", outputCol="bigrams").transform(docs)
docs = docs.withColumn("shingles", F.array_distinct(F.concat("tokens", "bigrams")))
total = docs.count()
docs = docs.filter(F.size("tokens") >= 3)  # very short headlines match too easily, and empty vectors break minhash
docs = HashingTF(inputCol="shingles", outputCol="vec", numFeatures=1 << 18, binary=True).transform(docs).cache()
kept = docs.count()
note(f"headlines: {total:,}, used: {kept:,}, skipped (< 3 tokens): {total - kept:,}")

# COMMAND ----------
# 2. "training": fit draws TABLES random hash functions; transform computes each headline's signature.
# approxSimilarityJoin only compares headlines that share a hash bucket, then returns their exact jaccard distance.
t0 = time.time()
lsh = MinHashLSH(inputCol="vec", outputCol="hashes", numHashTables=TABLES, seed=SEED).fit(docs)
hashed = lsh.transform(docs).cache()
pairs = (
    similar_pairs(lsh, hashed, max(THRESHOLDS))
    .cache()
)
n_pairs = pairs.count()
note(f"minhash lsh: {TABLES} tables, {n_pairs:,} candidate pairs at distance <= {max(THRESHOLDS)}, {time.time() - t0:.1f} s")
note(f"brute force would compare {kept * (kept - 1) // 2:,} pairs")

sweep = []
for t in THRESHOLDS:
    p = pairs.filter(F.col("dist") <= t)
    ids = p.select(F.col("a").alias("id")).union(p.select(F.col("b").alias("id"))).distinct().count()
    sweep.append({"max_distance": t, "pairs": p.count(), "headlines_in_a_pair": ids, "share_of_headlines": ids / kept})
table("pairs by threshold", pd.DataFrame(sweep))

pdist = pairs.select("dist").toPandas()
plt.hist(pdist["dist"], bins=35)
plt.xlabel("jaccard distance")
plt.ylabel("pairs")
plt.title("candidate pair distances")
save("hist_pair_distance")

# COMMAND ----------
# 3. recall vs brute force on one ticker. lsh can miss pairs (never in a shared bucket);
# it cannot report a wrong distance, so recall is the measurable error.
sub = docs.filter(F.array_contains("symbols", RECALL_SYMBOL)).select("id", "shingles", "vec").cache()
n_sub = sub.count()
x, y = sub.alias("x"), sub.alias("y")
brute = (
    x.join(y, F.col("x.id") < F.col("y.id"))
    .select(
        F.col("x.id").alias("a"),
        F.col("y.id").alias("b"),
        (1 - F.size(F.array_intersect("x.shingles", "y.shingles")) / F.size(F.array_union("x.shingles", "y.shingles"))).alias("dist"),
    )
    .filter(F.col("dist") <= max(THRESHOLDS))
    .cache()
)
truth = {t: brute.filter(F.col("dist") <= t).count() for t in THRESHOLDS}

rec = []
for k in TABLE_SWEEP:
    t0 = time.time()
    m = MinHashLSH(inputCol="vec", outputCol="hashes", numHashTables=k, seed=SEED).fit(sub)
    found = similar_pairs(m, m.transform(sub), max(THRESHOLDS)).cache()
    found.count()
    secs = time.time() - t0
    for t in THRESHOLDS:
        # count found pairs that are also true pairs (hashing can nudge a distance across the threshold)
        hit = found.select("a", "b").join(brute.filter(F.col("dist") <= t).select("a", "b"), ["a", "b"]).count()
        rec.append({"tables": k, "max_distance": t, "true_pairs": truth[t], "found": hit, "recall": hit / truth[t] if truth[t] else float("nan"), "seconds": secs})
    found.unpersist()
rec = pd.DataFrame(rec)
note(f"recall check on {RECALL_SYMBOL}: {n_sub:,} headlines, {n_sub * (n_sub - 1) // 2:,} brute force pairs")
table(f"recall vs brute force ({RECALL_SYMBOL})", rec)

for t in THRESHOLDS:
    r = rec[rec["max_distance"] == t]
    plt.plot(r["tables"], r["recall"], marker="o", label=f"distance <= {t}")
plt.xlabel("hash tables")
plt.ylabel("recall")
plt.ylim(0, 1.05)
plt.legend()
plt.title(f"minhash recall vs brute force, {RECALL_SYMBOL}")
save("line_recall_vs_tables")

# COMMAND ----------
# 4. precision needs a human: export a sample per distance band to label same_story = 1 or 0.
# after labeling, upload as labeled_sample.csv to OUT and rerun the next cell.
text = docs.select("id", "headline", "publication_date")
bands = [0.0] + THRESHOLDS
sample = (
    pairs.join(text.toDF("a", "headline_a", "date_a"), "a")
    .join(text.toDF("b", "headline_b", "date_b"), "b")
    .withColumn("band", F.expr(" ".join(["CASE"] + [f"WHEN dist <= {hi} THEN '{lo}-{hi}'" for lo, hi in zip(bands, bands[1:])] + ["END"])))
    .withColumn("r", F.rand(SEED))
    .withColumn("rank", F.row_number().over(Window.partitionBy("band").orderBy("r")))
    .filter("rank <= 35")
    .select("band", "dist", "headline_a", "date_a", "headline_b", "date_b")
    .orderBy("band", "dist")
    .toPandas()
)
sample["same_story"] = ""
sample.to_csv(f"{OUT}/labeling_sample.csv", index=False)
note(f"wrote {len(sample)} pairs to labeling_sample.csv for hand labeling")

# COMMAND ----------
labeled = f"{OUT}/labeled_sample.csv"
if os.path.exists(labeled):
    lab = pd.read_csv(labeled).dropna(subset=["same_story"])
    prec = lab.groupby("band")["same_story"].agg(["count", "mean"]).reset_index().rename(columns={"count": "labeled", "mean": "precision"})
    table("precision by distance band (hand labeled)", prec)
else:
    print("no labeled_sample.csv yet, skipping precision")

# COMMAND ----------
# 5. graph analysis: headlines are nodes, pairs at distance <= CHOSEN are edges.
# connected components (distributed min label propagation) give the near duplicate clusters;
# the label is the smallest id in the component, i.e. the earliest headline, used as the representative.
# GraphFrames is used as a cross check when the runtime has it.
edges = pairs.filter(F.col("dist") <= CHOSEN).select("a", "b").cache()
n_edges = edges.count()


def checkpoint(frame):
    """cut the lineage each round so the iterative plan does not grow"""
    try:
        return frame.localCheckpoint()
    except Exception:
        frame = frame.cache()
        frame.count()
        return frame


def connected_components(nodes, edges, max_iter=50):
    """each round, every node takes the smallest label among itself and its neighbors; stops when no label changes"""
    both = edges.select(F.col("a").alias("src"), F.col("b").alias("dst")).union(edges.select(F.col("b").alias("src"), F.col("a").alias("dst")))
    labels = checkpoint(nodes.select(F.col("id").cast("long").alias("id"), F.col("id").cast("long").alias("label")))
    for rounds in range(1, max_iter + 1):
        spread = both.join(labels, both.src == labels.id).select(F.col("dst").cast("long").alias("id"), "label")
        new = checkpoint(labels.union(spread).groupBy("id").agg(F.min("label").alias("label")))
        changed = new.join(labels.withColumnRenamed("label", "old"), "id").filter("label < old").count()
        labels = new
        if changed == 0:
            return labels, rounds
    raise RuntimeError(f"connected components did not converge in {max_iter} rounds")


t0 = time.time()
labels, rounds = connected_components(docs.select("id"), edges)
note(f"graph: {kept:,} nodes, {n_edges:,} edges at distance <= {CHOSEN}; connected components converged in {rounds} rounds, {time.time() - t0:.1f} s")

try:
    from graphframes import GraphFrame

    gf = GraphFrame(docs.select("id"), edges.select(F.col("a").alias("src"), F.col("b").alias("dst")))
    gcc = gf.connectedComponents(algorithm="graphx")
    same = gcc.groupBy("component").count().count() == labels.groupBy("label").count().count()
    note(f"graphframes cross check: same number of components = {same}")
except Exception as exc:
    print("graphframes not available, skipping cross check:", type(exc).__name__)

clustered = docs.join(labels.withColumnRenamed("label", "root"), "id").cache()

sizes = clustered.groupBy("root").count()
multi = sizes.filter("count > 1")
note(f"distance <= {CHOSEN}: {multi.count():,} clusters with 2+ headlines, largest {sizes.agg(F.max('count')).first()[0]}")

# degree centrality: the headlines with the most near duplicates are the most reprinted stories
degree = edges.select(F.col("a").alias("id")).union(edges.select(F.col("b").alias("id"))).groupBy("id").count().withColumnRenamed("count", "degree")
central = degree.orderBy(F.desc("degree")).limit(10).join(docs.select("id", "publication_date", "headline"), "id").orderBy(F.desc("degree"))
table("most connected headlines (degree centrality)", central.select("degree", "publication_date", "headline").toPandas())

# network figure of the largest components (small subgraph collected to the driver)
try:
    import networkx as nx

    big = multi.orderBy(F.desc("count")).limit(6).select("root")
    nodes_big = clustered.join(big, "root").select("id", "root").limit(400)
    sub_edges = edges.join(nodes_big.select(F.col("id").alias("a")), "a").join(nodes_big.select(F.col("id").alias("b")), "b").toPandas()
    color = dict(nodes_big.toPandas().itertuples(index=False))
    g = nx.Graph()
    g.add_nodes_from(color)
    g.add_edges_from(sub_edges[["a", "b"]].itertuples(index=False))
    roots_order = {r: i for i, r in enumerate(sorted(set(color.values())))}
    plt.figure(figsize=(8, 6))
    nx.draw_networkx(g, pos=nx.spring_layout(g, seed=SEED), node_size=25, with_labels=False, width=0.3,
                     node_color=[roots_order[color[v]] for v in g.nodes], cmap="tab10")
    plt.axis("off")
    plt.title(f"largest near duplicate components (edges = jaccard distance <= {CHOSEN})")
    save("graph_largest_components")
except ImportError:
    print("networkx not available, skipping network figure")

# saved for 07_dedup_news_variant (only new files under dedup/)
docs.select("id", "article_id", "content_hash", "available_at", "symbols").write.mode("overwrite").parquet(f"{OUT}/headline_keys")
pairs.write.mode("overwrite").parquet(f"{OUT}/pairs")

cs = multi.select("count").toPandas()
plt.hist(cs["count"], bins=range(2, int(cs["count"].max()) + 2) if len(cs) else 10, log=True)
plt.xlabel("headlines in cluster")
plt.ylabel("clusters (log)")
plt.title(f"near duplicate cluster sizes, distance <= {CHOSEN}")
save("hist_cluster_sizes")

top = (
    multi.orderBy(F.desc("count")).limit(10)
    .join(clustered.select(F.col("id").alias("root"), "headline", "publication_date"), "root")
    .orderBy(F.desc("count"))
    .select("count", "publication_date", "headline")
    .toPandas()
)
table("largest clusters (representative headline)", top)

# COMMAND ----------
# 6. effect on the news count inputs: per ticker totals and per ticker day counts, before and after dedup.
# dedup is within a ticker, so a story tagged to two tickers still counts once for each.
tagged = clustered.withColumn("symbol", F.explode("symbols")).withColumn("day", F.to_date("publication_date"))
per_symbol = (
    tagged.groupBy("symbol")
    .agg(
        F.count("*").alias("headlines"),
        F.countDistinct("content_hash").alias("after_exact"),
        F.countDistinct("root").alias("after_near"),
    )
    .withColumn("exact_dup_share", 1 - F.col("after_exact") / F.col("headlines"))
    .withColumn("near_dup_share", 1 - F.col("after_near") / F.col("headlines"))
    .orderBy("symbol")
    .toPandas()
)
table("duplicates per ticker", per_symbol)

daily = (
    tagged.groupBy("symbol", "day")
    .agg(F.count("*").alias("before"), F.countDistinct("root").alias("after"))
    .agg(
        F.count("*").alias("ticker_days_with_news"),
        F.mean("before").alias("mean_before"),
        F.mean("after").alias("mean_after"),
        F.max("before").alias("max_before"),
        F.max("after").alias("max_after"),
        F.mean((F.col("after") < F.col("before")).cast("int")).alias("share_of_days_changed"),
        F.corr("before", "after").alias("corr_before_after"),
    )
    .toPandas()
)
table("daily headline count per ticker, before vs after", daily)

ax = per_symbol.plot.bar(x="symbol", y=["headlines", "after_exact", "after_near"], figsize=(9, 4), rot=0)
ax.set_ylabel("headlines")
ax.set_title(f"headlines per ticker: raw, exact dedup, near dedup (distance <= {CHOSEN})")
ax.legend(["raw", "exact hash dedup", "minhash near dedup"])
save("bar_dedup_per_ticker")

# COMMAND ----------
with open(f"{OUT}/stats.md", "w") as f:
    f.writelines(report)
print(f"wrote {OUT}/stats.md and figures")
