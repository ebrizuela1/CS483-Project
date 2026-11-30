# EDA and Data Cleaning

Pipeline tables are from run `fnspid_sip_10_2019_full` (CAT, XOM, WMT, INTC, CVX, KO, COST, MRK, GS, NKE, SPY as context). All code runs on Databricks serverless (Spark 4.2).

## Methodology

| Layer | Code | Data |
| --- | --- | --- |
| full FNSPID profiling | [notebooks/02_eda_fnspid_full.py](../notebooks/02_eda_fnspid_full.py) | `workspace.profitable.prices_raw` (20.2M rows), `news_raw` (28.6M rows) |
| pipeline integrity and outliers | [notebooks/03b_pipeline_eda.py](../notebooks/03b_pipeline_eda.py) | bronze daily, minutes, news, filings, and the gold feature table |
| cleaning | [notebooks/03_multisource_features.ipynb](../notebooks/03_multisource_features.ipynb) | silver and gold tables |
| per source deep dives | [notebooks/eda/](../notebooks/eda/) | one notebook per teammate, below |

Every table gets null counts, duplicate checks, and summary statistics. Outliers use IQR fences (1.5 x IQR) and |z| > 3, fitted per stock because price and volume scales differ by stock. Results and figures are written to the run `eda/` folder on the volume and copied to [figures/eda/](figures/eda/).

### Teammate deep dives

| Member | Source | Notebook | Write up |
| --- | --- | --- | --- |
| asxvi | gold feature table | [eda_features.py](../notebooks/eda/eda_features.py) | [alex_eda.md](eda/alex_eda.md) |
| ebrizuela1 | FNSPID headlines | [eda_news.py](../notebooks/eda/eda_news.py) | [edgar_eda.md](eda/edgar_eda.md) |
| KhoiLe01 | SEC filings | [eda_filings.py](../notebooks/eda/eda_filings.py) | [khoi_eda.md](eda/khoi_eda.md) |
| dillonpath | Alpaca minute bars | [eda_minutes.py](../notebooks/eda/eda_minutes.py) | [dillon_eda.md](eda/dillon_eda.md) |

## Sources profiled

| Source | Table | Rows | Checks |
| --- | --- | --- | --- |
| FNSPID prices | `workspace.profitable.prices_raw` | 20,153,872 | dates, nulls, duplicate ticker days |
| FNSPID news | `workspace.profitable.news_raw` | 28,606,813 | untagged rows, cross file duplicates, timestamps |
| Yahoo daily | `..._daily` | 14,740 | nulls, duplicates, OHLC integrity, outliers |
| Alpaca minutes | `..._minutes` | 6,593,596 | duplicates, session coverage, volume outliers |
| FNSPID headlines | `..._news` | 56,594 | nulls, duplicate text, monthly counts, tone |
| SEC filings | `..._filings` | 280 | form counts, missing facts, truncated text |
| features | `..._features` | 12,370 | null share, split balance, correlations |

## Key findings

### Full FNSPID

- 9.8M news rows have no ticker (Reuters 8.56M, Bloomberg 0.45M, lenta.ru 0.80M), copied into both source files. Only tagged rows are used.
- The external file is fully contained in the nasdaq file, so only the nasdaq file is read.
- No tagged news before 2009, and 99% of timestamps are midnight and marked unverified, so text is used from the next session open.
- Large caps have empty news months (AAPL 25, MSFT 27, AMZN 35 from 2020), which limits the universe to stocks covered every month.

Tagged articles grow from 2009 to a peak of about 1.16M in 2019. The external file stops after 2020, so 2021 to 2023 come from the nasdaq file only.

![FNSPID articles with a ticker per year](figures/eda/articles_per_year.png)

Among tickers that ever get news, the share of ticker weeks with at least one article peaks at 0.45 in 2018 and drops to 0.27 in 2021. Most stocks have no news in most weeks, so news features are sparse.

![weekly news coverage](figures/eda/weekly_coverage.png)

### Market data (daily and minute)

- 0 nulls (apart from 11 first day returns), 0 duplicate symbol days, 0 OHLC violations, 0 duplicate minute timestamps, 0 quarantined rows.
- 13 of 13,616 symbol sessions have under 50% minute coverage. Their intraday features are masked.
- Trading is U shaped: the first and last 30 minutes hold 15% and 18% of daily volume. March 2020 is the most volatile month by far (4.6% mean daily realized volatility).

### Headlines

- Median 87 headlines per stock month (min 4, max 429), from 2,890 (CAT) to 8,915 (INTC) per stock.
- 7% fall on weekends and move to the next open. Only 5 to 7% get a nonzero word list tone.
- 1,376 rows (2.4%) are true duplicates (same stock, day, and text). Kept, which slightly inflates counts.
- More headlines come before bigger moves (0.94% at 0 headlines vs 1.16% at 11+), but direction does not improve.

### Filings

- 7 10-K and 21 10-Q per stock (COST 20, CVX one extra 10-Q/A). 157 of 280 texts hit the 200K character cap, almost every 10-K.
- Missing financial facts depend on the company (GS has no revenue growth or profit margin, 5 stocks have no liabilities to assets), so liabilities to assets is missing for 50% of feature rows.
- Moves right after a filing are no bigger than on other days.

### Features and target

- The target is close to noise: mean 0.03%, std 1.3%, lag 1 autocorrelation between -0.13 and 0.04.
- Up share drifts from 49.6% (train) to 51.3% (test), which is the always up baseline the models must beat.
- The strongest correlation with the target on train is `benchmark_return_1` at -0.14. Features overlap within groups (`daily_range` and `intraday_rv` 0.89) but barely across groups.

## Outliers

Per stock fences, summed over stocks.

| Column | Rows | IQR outliers | \|z\| > 3 | Handling |
| --- | --- | --- | --- | --- |
| daily return | 14,729 | 721 (4.9%) | 235 | kept, real market moves |
| daily volume | 14,740 | 780 (5.3%) | 264 | kept, model uses relative volume |
| regular minute volume | 5,280,204 | 416,681 (7.9%) | 53,337 | kept, open and close spikes |
| headlines per month | 600 | 13 (2.2%) | 6 | kept, news bursts are signal |
| target return | 12,370 | 470 (3.8%) | 177 | kept, random forest is robust to tails |
| intraday realized volatility | 12,355 | 599 (4.8%) | 200 | kept |

## Cleaning

- All sources aligned to NYSE sessions. Missing sessions are logged, not filled.
- Invalid rows go to quarantine tables (`daily_quarantine`, `minute_quarantine`), exact duplicates dropped on symbol and timestamp.
- Headlines and filings are usable from the first session open strictly after their date, so there is no lookahead.
- Sessions under 50% minute coverage get masked intraday features.
- Missing report facts are filled with the training median plus a missing flag. No scaling, since the model is tree based.
- Chronological splits (train 2019 to 2020, validation 2021, calibration 2022, test Jan to Nov 2023), boundary rows purged.

## Figures

![daily return and volume by stock](figures/eda/box_daily_return_volume.png)

![headlines per month](figures/eda/bar_headlines_per_month.png)

![target return distribution](figures/eda/hist_target_return.png)

![intraday volatility vs size of the next move](figures/eda/scatter_rv_vs_abs_target.png)

![missing share per feature](figures/eda/bar_missing_features.png)

More figures for each source are in the teammate write ups.

## Spark Execution

Serverless compute has no Spark UI, so the execution DAGs come from Databricks jobs (task graphs) and query profiles (operator graphs).

The FNSPID job loads and profiles the full dataset: setup -> ingest (30 GB CSV parsed into Delta) -> profiling.

![FNSPID job DAG](figures/dag/dag_fnspid_job.png)

The pipeline job runs every stage as a serverless notebook task. EDA (`03b`) runs after features (`03`) and in parallel with model comparison (`04`).

![Pipeline job DAG](figures/dag/dag_pipeline_job.png)

A query profile from the pipeline: two table scans, a union, a shuffle on symbol and date, grouping aggregates, and a filter, executed as parallel stages.

![Spark query profile](figures/dag/spark_process.png)

A query profile over the full FNSPID news table: three parallel scans of all 28.61M rows, grouping aggregates on source and year, ticker, and publisher, shuffles that move rows between workers by key, and two joins that merge the branches. The scans take 89.5% of the time.

![Spark query profile, full news scan](figures/dag/dag_news_scan.png)
