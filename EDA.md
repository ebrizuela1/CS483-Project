# EDA and Data Cleaning (Requirement 3)

Code: [`notebooks/02b_eda_cleaning_and_nlp.py`](notebooks/02b_eda_cleaning_and_nlp.py), with the Spark logic in
[`notebooks/eda_lib.py`](notebooks/eda_lib.py) and [`notebooks/sentiment_macro.py`](notebooks/sentiment_macro.py).
Tests: [`tests/eda/`](tests/eda/). Builds on the source level profiling in [`notebooks/02_eda.py`](notebooks/02_eda.py).

> **Filling in this report.** Every number marked `TODO(real run)` comes from running the notebook on Databricks.
> The run writes `docs/eda_summary.json` (everything) and `docs/eda_tables.md` (the same results as Markdown
> tables to paste below) plus the figures in `docs/figures/`. A synthetic run of the same code, with planted
> defects, lives in [`examples/eda_synthetic_check/`](examples/eda_synthetic_check/) and shows what each output looks like.
> Do not quote synthetic numbers as results.

## 1. Sources and scope

| Source | Table | Grain | Used for |
|---|---|---|---|
| FNSPID `full_history.zip` (Hugging Face) | `workspace.profitable.prices_raw` | ticker x trading day, OHLCV + adj close | returns, volume, range, target |
| FNSPID `All_external.csv` | `workspace.profitable.news_raw`, `source = 'external'` | article | news counts, sentiment |
| FNSPID `nasdaq_exteral_data.csv` | `workspace.profitable.news_raw`, `source = 'nasdaq'` | article | news counts, sentiment |

- **Integrity diagnostics (schema, nulls, parse failures, duplicates) run on the full tables**, every ticker and every
  article, as distributed aggregations.
- **Feature level EDA runs on the 10 ticker universe** `AAPL MSFT AMZN GOOGL JPM XOM JNJ WMT CAT SPY` from
  2010-01-01 (the first full year of FNSPID news) to the end of the data.
- **Splits** come from `notebooks/config.py`: train `<= 2018`, validation `2019-2020`, test `2021-2023`. Every fitted
  value in this report (fences, caps, medians, means, regime thresholds) is fitted on train rows only.
- **Target**: next session open-to-close return, `close[t+1] / open[t+1] - 1`. Used only for analysis here.

## 2. Reproduce

```sh
# Databricks (VS Code extension or workspace): reads the real tables, writes docs/ and three Delta tables
#   workspace.profitable.silver_prices_universe, silver_news_sentiment, gold_eda_features
run notebooks/02b_eda_cleaning_and_nlp.py

# Laptop without the workspace: synthetic tables, writes examples/eda_synthetic_check/
# uses the separate local Spark venv, not the databricks-connect .venv (which has no local Spark engine).
# Spark 4.0 needs Java 17 or 21, not 24; on macOS: brew install openjdk@21
export JAVA_HOME=/opt/homebrew/opt/openjdk@21
python3.12 -m venv .venv-local && source .venv-local/bin/activate
pip install "pyspark==4.0.1" pandas pyarrow numpy matplotlib pytest
RUN_REAL_PILOT=false python notebooks/02b_eda_cleaning_and_nlp.py

# unit tests for this work
SPARK_LOCAL_IP=127.0.0.1 python -m pytest tests/eda -q
```

## 3. Schemas

`01_ingest.py` reads the CSVs without `inferSchema`, so **every raw column is a string**. Types are enforced in
cleaning with `try_cast` (malformed cell -> null and counted, never a failed job).

| Table | Column | Expected type | Notes |
|---|---|---|---|
| prices_raw | `date` | date | `yyyy-MM-dd` |
| prices_raw | `open high low close adj_close volume` | double | `adj_close` is split and dividend adjusted |
| prices_raw | `ticker` | string | from the CSV file name |
| news_raw | `date` | timestamp (UTC) | `yyyy-MM-dd HH:mm:ss UTC` |
| news_raw | `article_title stock_symbol url publisher author article lsa_summary` | string | `stock_symbol` null = untagged wire news |
| news_raw | `source` | string | `external` or `nasdaq` |

Schema check results (missing / unexpected columns): `TODO(real run)` from `eda_summary.json -> schema`.

## 4. Cleaning pipeline

| Step | Rule | Why |
|---|---|---|
| Type | `try_cast` to double/date, `NaN`/`inf` strings -> null | raw tables are strings; pandas written CSVs carry `NaN` tokens that would poison every rolling mean |
| Dedupe prices | one row per (ticker, date), keep the most complete row | duplicate keys double count a day in every window |
| Impossible bars | price <= 0, `high < low`, close outside `[low, high]` -> `bad_bar`, prices nulled | bad prints, not market moves |
| Bad prints | one day adjusted return beyond +/-50% -> `suspect_return`, return nulled | no move that size exists for these names without a corporate action, which `adj_close` already handles |
| Zero volume | relative volume undefined when the trailing average is 0 | avoids divide by zero |
| News ticker | `GOOG` -> `GOOGL`, keep universe, drop untagged | universe alignment |
| News dedupe | SHA-256 of normalized title + body, earliest copy per ticker kept | the two FNSPID files overlap |
| News timing | published at or after 16:00 New York -> next session, then mapped to the first session on or after that day | no lookahead into the next session's open-to-close |
| Impute | train median, plus a `__was_null` indicator | no lookahead |
| Scale | z-score with train mean/std | no lookahead |

## 5. Missing values, parse failures, duplicates

![missing](docs/figures/fig_missing_rates.png)

| Source | Rows | Notable null rates | Parse failures |
|---|---|---|---|
| prices_raw (all tickers) | `TODO(real run)` | `TODO(real run)` | `TODO(real run)` |
| news_raw external | `TODO(real run)` | `TODO(real run)` | `TODO(real run)` |
| news_raw nasdaq | `TODO(real run)` | `TODO(real run)` | `TODO(real run)` |

Duplicates (`eda_summary.json -> duplicates`):

| Check | Result |
|---|---|
| prices duplicate (ticker, date) keys | `TODO(real run)` |
| prices exact duplicate rows | `TODO(real run)` |
| news duplicate content hashes (extra rows) | `TODO(real run)` |
| news stories in both source files | `TODO(real run)` |
| news duplicate urls (extra rows) | `TODO(real run)` |

Universe coverage (rows, first/last date, bad bars, suspect returns, null volume, sessions missing inside each
ticker's span): paste `docs/eda_tables.md -> Coverage by ticker`. `TODO(real run)`

**Resolution.** Duplicate price keys collapse to one row. Duplicate stories count once per ticker. Missing
sessions are not forward filled (a filled price creates a fake zero return); windows simply see fewer rows.

## 6. Summary statistics

Pooled train split, 10 tickers. Mean, std, min/max, skewness and kurtosis are exact aggregates; quartiles and
median use `percentile_approx` (accuracy 10,000), all computed in a single distributed job per table.

`TODO(real run)`: paste `docs/eda_tables.md -> Summary statistics, train` and `Target by ticker`.

Value counts (`eda_summary.json -> value_counts`): articles by source, by year and source, top 10 publishers,
universe articles per ticker. `TODO(real run)`

What to check when filling this in:
- `next_oc_ret` mean should be a few bps with std near 1-2%; a mean far from zero means a units or join bug.
- `rel_volume_20` should have median near 1 and strong right skew.
- Kurtosis of daily returns well above 0 (fat tails) is expected and is why returns are retained, not clipped.

## 7. Outliers

Both rules run on every feature, with parameters from train rows only:
- **IQR**: outside `[Q1 - 1.5 IQR, Q3 + 1.5 IQR]`
- **Z-score**: `|x - mean_train| / std_train > 3`

![outlier rates](docs/figures/fig_outlier_counts.png)

`TODO(real run)`: paste `docs/eda_tables.md -> Outliers by split`. The ten largest target moves are in
`eda_summary.json -> largest_target_moves`; check them against known events (earnings dates, March 2020).

| Feature | Treatment | Rationale |
|---|---|---|
| `ret_1d ret_5d ret_20d oc_ret next_oc_ret` | **retain** | Tails are real (earnings, COVID crash). Clipping the target hides exactly the losses a strategy must pay for. Only the >50% bad print rule removes values. |
| `rel_volume_20` | **log1p, then cap at train p1/p99** | 5-10x spikes on index rebalances and earnings dominate distance based models |
| `intraday_range` | **cap at train p1/p99** | crash day tail, ordering kept |
| `news_count_5s` | **log1p, retain** | bursty but legitimate |
| `sent_mean_5s` | **retain** | bounded to [-1, 1] by construction |

![treatment](docs/figures/fig_outlier_treatment.png)

Caps: `eda_summary.json -> treatment`. Before and after statistics: `docs/eda_tables.md -> After treatment, train`.

## 8. Visualizations

| Figure | Shows | Observation |
|---|---|---|
| ![](docs/figures/fig_oc_return_hist.png) | pooled target vs a normal with the same mean and std | `TODO(real run)`: peak height and tail mass vs the normal, excess kurtosis printed on the chart |
| ![](docs/figures/fig_oc_return_box_by_ticker.png) | target by ticker grouped by sector, whiskers at 1.5 IQR | `TODO(real run)`: which names have the widest boxes (expect XOM, AMZN) vs narrowest (SPY, JNJ, WMT) |
| ![](docs/figures/fig_feature_corr.png) | Pearson r on train, all model features and the target | `TODO(real run)`: redundancy among `ret_5d`, `ret_20d`, `ma_gap_20`; `vol_20` vs `mkt_vol_20`; any feature with |r| > 0.05 to the target |
| ![](docs/figures/fig_sentiment.png) | sentiment by source file; mean target by sentiment quintile with 95% CI | `TODO(real run)`: whether the two files score alike; whether quintile means are monotone and the CIs clear zero |
| ![](docs/figures/fig_macro_regime.png) | market realized vol with train fitted regime thresholds | `TODO(real run)`: share of validation and test days in the stressed regime vs train (`vol_regime_counts_by_split`) |

## 9. Extension: news sentiment and market regime

**Sentiment** (`sentiment_macro.add_lexicon_sentiment`). A finance lexicon (about 100 positive and 100 negative
headline words, Loughran-McDonald style, with ambiguous words such as *risk* and *fine* left out) scores
`article_title + lsa_summary`. A negator within the three previous tokens flips a word. Score =
`net / hits`, in [-1, 1], 0 when no lexicon word appears. It is written as native Spark SQL higher order
functions (`transform`, `filter`, `aggregate`), so there is no Python UDF and it scales with the cluster. A pure
Python reference implementation is tested against the Spark one. `add_finbert_sentiment` is an optional pandas UDF
with `ProsusAI/finbert` for a Databricks ML runtime; the lexicon is the default because it is cheap and transparent.

Share of universe articles with at least one lexicon hit: `TODO(real run)` (`sentiment.share_with_lexicon_hit`).

**Per ticker-session news features** (`daily_news_features`): rolling 5 session (about 7 calendar days) article
count, mean sentiment, and a has-news flag. No news gives sentiment 0.0, which is the neutral value, not a fitted one.

**Market regime** (`build_macro_features`):
- `mkt_vol_20`: 20 session realized vol of SPY, annualized (equal weighted universe if SPY is missing)
- `vol_regime`: 0 calm / 1 normal / 2 stressed, thresholds = train terciles of `mkt_vol_20`
- `mkt_trend_200`: market level vs its 200 session average
- `rate_proxy_20`: TLT minus SHY trailing return, only when both ETFs are in `prices_raw` (FNSPID has no yields)

**No lookahead, enforced by tests** (`tests/eda/test_sentiment_macro.py`, `tests/eda/test_eda_lib.py`): post-close news rolls
forward (across DST, independent of the Spark session time zone); rolling windows never include later rows;
regime thresholds do not move when post-train data changes; outlier fences ignore test rows; imputation uses
train medians.

**Ablation tiers** (`sentiment_macro.ablation_tiers`), cumulative, ready for the Requirement 4 model loop:

| Tier | Columns |
|---|---|
| market | `ret_1d ret_5d ret_20d ma_gap_20 vol_20 intraday_range_t rel_volume_t` |
| market+news | + `log_news_count_5s` |
| market+news+sentiment_macro | + `sent_mean_5s has_news_5s mkt_vol_20 mkt_trend_200 vol_regime` (+ `rate_proxy_20` if available) |

A `reports` tier slots in between market and news once SEC filing features exist (`report_cols=`).

## 10. Spark execution DAGs

Run `02b_eda_cleaning_and_nlp` on Databricks serverless, then capture the cells marked **DAG-n** in the notebook.

**How to open the DAG on serverless.** Serverless compute does not expose the classic Spark UI. Under the cell
output open **See performance**, pick the query, and open its **query profile**; switch to the graph view so the
operators (Scan, Exchange, HashAggregate, Window, BroadcastHashJoin) are visible with row counts and time. On a
classic cluster, use **Spark UI -> SQL / DataFrame -> the query -> DAG** instead. Save screenshots to
`docs/dags/` with the names below.

| Shot | Cell | What the DAG should show | File |
|---|---|---|---|
| DAG-1 | A2 integrity profile, `prices_raw` all tickers | full table scan -> partial HashAggregate on every task -> Exchange (single) -> final HashAggregate | `docs/dags/dag1_integrity_prices.png` |
| DAG-2 | A3 news duplicates | scan -> SHA-256 project -> Exchange hashpartitioning(content_sha256) -> HashAggregate, the shuffle that finds duplicates | `docs/dags/dag2_news_duplicates.png` |
| DAG-3 | A6 outlier counts | Window (partition by ticker, order by date) for features -> outlier flags -> HashAggregate by split | `docs/dags/dag3_outliers.png` |
| DAG-4 | B1 sentiment and session alignment | scan news -> Project with higher order functions (sentiment) -> Window dedupe -> BroadcastHashJoin to the day -> session map | `docs/dags/dag4_sentiment.png` |
| DAG-5 | B2 gold write | joins of price panel, rolling news Window, macro Window -> Delta write | `docs/dags/dag5_gold.png` |

![DAG-1](docs/dags/dag1_integrity_prices.png)
![DAG-2](docs/dags/dag2_news_duplicates.png)
![DAG-3](docs/dags/dag3_outliers.png)
![DAG-4](docs/dags/dag4_sentiment.png)
![DAG-5](docs/dags/dag5_gold.png)

## 11. Limitations

- No SEC filings or intraday bars are in the lake yet; the `reports` tier is empty and `intraday_range` is a daily
  high-low proxy.
- FNSPID news coverage is uneven by year and ticker (see `02_eda.py` coverage plot); many ticker-days have no news,
  so `has_news_5s` carries as much as the sentiment value.
- The lexicon misses context (sarcasm, "beat" in a non-earnings sense). FinBERT is available for a comparison run.
- If SPY is absent from `full_history`, the market series falls back to the equal weighted universe;
  `eda_summary.json -> macro.market_source` records which one was used.
