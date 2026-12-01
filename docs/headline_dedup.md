# Near Duplicate Headlines

Team Profitable, Requirement 4 additional analysis.

Notebooks: [06_headline_dedup.py](../notebooks/06_headline_dedup.py) (MinHash LSH and graph clustering), [07_dedup_news_variant.py](../notebooks/07_dedup_news_variant.py) (model retrained on deduplicated news).

## Question

Do repeated (reworded or republished) FNSPID headlines inflate the news features, and are they hiding or faking a news signal?

Why it matters: As news releases, many different groups report on the same thing leading to duplicate information which can inflate the results when training based on sentiment and news volume.

## Method

- **Shingles.** Each headline becomes a set of lowercase words and word bigrams. Headlines under 3 words are skipped.
- **MinHash LSH.** with 5 hash tables. We then return pairs within a certain Jaccard distance threshold. Only headlines that share a hash buckets are compared
- **Graph analysis.** Headlines are nodes and pairs at distance <= 0.5 are edges.
  - Connected components (distributed min label propagation) group headlines into stories.
  - Degree centrality finds the most reprinted stories.
- **Model check.** Retrain the + reports + news random forest with repeats removed, using the same settings, splits, and seed as ML.md

### Why this method

Comparing every pair of headlines takes over 1 billion comparisons. LSH only compares headlines that share a hash bucket, which makes the search close to linear, and it runs natively in Spark.

## Performance

Recall is checked against brute force Jaccard on CAT: 2,890 headlines, 4,174,605 pairs.

| Hash tables | Recall ≤ 0.3 | Recall ≤ 0.5 | Recall ≤ 0.7 | Seconds |
| --- | --- | --- | --- | --- |
| 1 | 97.9% (1,874 / 1,914) | 89.5% (3,394 / 3,791) | 62.1% (7,561 / 12,181) | 5.1 |
| 2 | 99.5% (1,904 / 1,914) | 95.7% (3,628 / 3,791) | 69.7% (8,488 / 12,181) | 5.5 |
| **5 (used)** | **100% (1,914 / 1,914)** | **99.7% (3,778 / 3,791)** | **78.6% (9,577 / 12,181)** | **6.3** |
| 10 | 100% (1,914 / 1,914) | 100% (3,791 / 3,791) | 81.9% (9,971 / 12,181) | 7.6 |

Each cell shows recall as found / true pairs. With 5 tables, LSH finds essentially every pair at distance ≤ 0.5, the cutoff used for clustering and the model check. Recall is lower only at 0.7, which is too loose to use anyway.

![Recall vs hash tables](figures/dedup/line_recall_vs_tables.png)

## Results

### How much is repeated

| Max Jaccard distance | Pairs | Headlines with a near duplicate | Share |
| --- | --- | --- | --- |
| 0.3 | 52,109 | 21,020 | 37.1% |
| 0.5 | 280,289 | 28,773 | 50.8% |
| 0.7 | 1,066,853 | 37,919 | 67.0% |

![Pair distances](figures/dedup/hist_pair_distance.png)

### Duplicates per ticker

![Duplicates per ticker](figures/dedup/bar_dedup_per_ticker.png)

### Story clusters
![Cluster sizes](figures/dedup/hist_cluster_sizes.png)

### Effect on the model (+ reports + news, test Jan to Nov 2023)
| Variant | Test MAE | Test RMSE | Direction accuracy | Policy |
| --- | --- | --- | --- | --- |
| original news (refit, matches ML.md exactly) | 0.00943 | 0.01274 | 0.490 | cash |
| deduped news | 0.00946 | 0.01279 | 0.483 | cash |
| predict zero (reference) | 0.00938 | 0.01267 | 0.487 | |
![Original vs deduped news](figures/dedup/dedup_vs_original.png)

## Answer
  Overall, although this was able to identify and reduce the overall number of duplicate pieces of news, there was not an effecct on the outcome of predictions. The model resulted in the same outcome of preferring to hold cash over everything
___