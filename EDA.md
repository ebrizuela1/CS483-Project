# EDA and Data Cleaning

Code: [`notebooks/02_eda_fnspid_full.py`](notebooks/02_eda_fnspid_full.py) (full FNSPID) and
[`notebooks/03b_pipeline_eda.py`](notebooks/03b_pipeline_eda.py) (pipeline tables). Cleaning lives in
[`notebooks/03_multisource_features.ipynb`](notebooks/03_multisource_features.ipynb). All run on Databricks Serverless
(Spark 4.2.0) against run `fnspid_sip_cat_xom_wmt_2019_full`. Numbers marked `__` come from the run's `eda/stats.md`.

## 1. Sources profiled

| Source | Table | Rows | Checks |
|---|---|---|---|
| FNSPID prices | `workspace.profitable.prices_raw` | 20.15M | dates, nulls, duplicate ticker-days |
| FNSPID news | `workspace.profitable.news_raw` | 28.6M | untagged rows, cross-file duplicates, timestamps |
| Yahoo daily | `dataset.source_data.*_daily` | 5,360 | OHLC integrity, nulls, duplicates, outliers |
| Alpaca minutes | `dataset.source_data.*_minutes` | 2,703,216 | duplicates, session coverage, volume outliers |
| FNSPID headlines (CAT, XOM, WMT) | `dataset.source_data.*_news` | 18,558 | nulls, duplicate hashes, monthly counts |
| SEC filings | `dataset.source_data.*_filings` | 84 | form counts, nulls, truncated text |

## 2. Key findings

- **FNSPID news is messy at scale.** Untagged Reuters, Bloomberg and lenta.ru rows are copied into both source
  files (`__` shared URLs); many timestamps sit at exactly midnight (date-only precision); no tagged news before 2009.
- **Market data is clean.** `__` duplicate symbol-days, `__` OHLC violations, `__` duplicate minute timestamps.
- **Intraday coverage:** `__` of `__` sessions have below 50% minute coverage.
- **News is sparse and bursty.** Median `__` headlines per stock-month, with spikes flagged as outliers.
- **Features barely correlate with the target.** Largest |corr| with `target_return` on train is `__` (`__`), as
  expected for daily returns.

## 3. Outliers

Per-stock IQR fences (1.5 x IQR) and |z| > 3, fitted per symbol since scales differ.

| Column | IQR outliers | \|z\| > 3 | Handling |
|---|---|---|---|
| `daily_return` | `__` | `__` | retained (real market moves, e.g. March 2020) |
| `volume` | `__` | `__` | retained; models use relative volume |
| `target_return` | `__` | `__` | retained; random forest is robust to tails |
| `intraday_rv` | `__` | `__` | retained |
| headlines per month | `__` | `__` | retained; news bursts are signal |

## 4. Cleaning

- Align all sources to the XNYS calendar; missing sessions are logged, not filled.
- Invalid rows go to quarantine tables (`daily_quarantine`, `minute_quarantine`); exact duplicates dropped.
- News is assigned to the first session that opens strictly after publication (no lookahead).
- Split: train < 2021, validation 2021, calibration 2022, test Jan to Nov 2023; boundary rows purged.
- No scaling: tree models do not need it, and features are already scale-free (returns, ratios).

## 5. Figures

| Figure | Shows |
|---|---|
| ![](docs/eda/box_daily_return_volume.png) | daily return and volume by stock |
| ![](docs/eda/bar_headlines_per_month.png) | headlines per month |
| ![](docs/eda/hist_target_return.png) | target return distribution |
| ![](docs/eda/scatter_rv_vs_abs_target.png) | intraday volatility vs size of next-day move |
| ![](docs/eda/bar_missing_features.png) | missing share per feature |

## 6. Spark execution

![Spark DAG](docs/eda/spark_dag.png)

Group-bys and window functions run as shuffled stages across executors; the 28.6M-row news scan is
split over `__` files and read in parallel.
