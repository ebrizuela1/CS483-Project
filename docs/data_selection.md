# Data Selection

Team Profitable, Requirement 1. Pipeline counts from run `fnspid_sip_10_2019_full` (CAT, XOM, WMT, INTC, CVX, KO, COST, MRK, GS, NKE, SPY as context).

## Project Goal

- **Task.** Forecast next session open to close return per stock from data available at the prior close, trade it as long or cash after costs.
- **Research question.** Do SEC reports and FNSPID headlines improve forecasts beyond daily and intraday market data, and does a cost aware policy beat cash, equal weight, and momentum?
- **Motivation.** Stock prediction results are easy to overstate through leakage or ignored costs. A strictly chronological test that may choose cash gives an honest answer.

## Data Sources

| Source | Publisher | Access | License / restrictions | Role |
| --- | --- | --- | --- | --- |
| [FNSPID](https://huggingface.co/datasets/Zihan1004/FNSPID) ([paper](https://arxiv.org/abs/2402.06698), [GitHub](https://github.com/Zdong104/FNSPID_Financial_News_Dataset)) | Dong, Fan, Peng | Hugging Face, pinned revision `bf9189c4`, checksum verified | CC BY NC 4.0, non commercial | headlines (model), full tables (profiling) |
| [Alpaca Market Data](https://docs.alpaca.markets/docs/historical-stock-data-1) | Alpaca Markets | REST, keys in secret scope `tradingcs483`, SIP feed | account terms, no redistribution | 1 minute bars |
| [Yahoo via yfinance](https://github.com/ranaroussi/yfinance) | Yahoo | Python client, no key | personal use, no redistribution | adjusted daily bars, SPY |
| [SEC EDGAR APIs](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) | U.S. SEC | submissions, company facts, filing documents, contact User Agent | public, [fair access](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data) limits | 10-K / 10-Q text and facts |
| [exchange_calendars](https://github.com/gerrymanoim/exchange_calendars) | open source | Python package | Apache 2.0 | NYSE sessions, early closes |

Live news APIs only return recent articles, so a dated archive (FNSPID) is required for a historical test.

## Dataset Description

### Full FNSPID layer, `workspace.profitable`

| Item | Records | Size | Notes |
| --- | --- | --- | --- |
| raw files | 3 | 30 GB CSV / zip | nasdaq 23.2 GB, external 5.7 GB, prices zip 0.6 GB |
| `prices_raw` | 20,153,872 | 0.41 GB Delta | 5,231 tickers, 1962-01-02 to 2023-12-28 |
| `news_raw` | 28,606,813 | 7.09 GB Delta | nasdaq 15.5M, external 13.1M |

Tagged news: 9.0M rows, 8,552 tickers (3,963 with prices), 2.95M distinct URLs, 5.73M ticker and URL pairs.

### Pipeline layer, catalog `dataset`

| Table | Records | Source | Notes |
| --- | --- | --- | --- |
| `..._daily` | 14,740 | Yahoo | 11 symbols x 1,340 sessions, Aug 2018 to Nov 2023 |
| `..._minutes` | 6,593,596 | Alpaca | 649 monthly shards, SPY 1.0M, 506K to 702K per stock |
| `..._news` | 56,594 | FNSPID | kept from a 15.4M record scan, 2,890 (CAT) to 8,915 (INTC) per stock |
| `..._filings` | 280 | SEC | 7 10-K + 21 10-Q per stock (COST 20, CVX + one 10-Q/A), text capped at 200K chars |
| `..._financial_snapshots` | 7,535 | Yahoo | catalog only, not a model input |
| `..._features` | 12,370 | derived | 1 row per stock per session, 29 features + target |

Splits: train 5,040 (2019 to 2020), validation 2,510 (2021), calibration 2,500 (2022), test 2,290 (Jan to Nov 2023), 30 purged.

### Schema

- **Bars.** `symbol`, `date` / `timestamp` (UTC), `open`, `high`, `low`, `close`, `volume`, `retrieved_at`
- **News.** `article_id`, `symbols`, `headline`, `publication_date`, `available_at`, `url`, `content_hash`, `word_count`, `tone`
- **Filings.** `symbol`, `cik`, `form`, `filed_date`, `available_at`, `text`, `tone`, `revenue_growth`, `profit_margin`, `liabilities_to_assets`
- **Features.** `symbol`, `date`, `next_date`, `split`, `target_return`, 14 market + 10 report + 5 news features

### Integration

- All sources aligned to NYSE sessions.
- Minute bars aggregated to daily intraday features.
- Headlines and filings usable from the next session open, no leakage.
- SPY joined on the same session.
- Target: next session `close / open - 1`.

## Analysis of the 5 Vs

### Volume

- 30 GB raw FNSPID, 28.6M news rows, 20.2M price rows, 15.4M record scan, 6.6M minute bars.
- Spark on Databricks serverless reads, dedups, and aggregates in parallel. FNSPID cached and read once.
- Model table is small (12,370 rows). Volume sits in ingestion, profiling, and minute aggregation.

### Velocity

- Minute bars (390 per session), continuous news, quarterly filings.
- Batch ingestion in monthly shards with manifests and checksums, resumable, extendable by end date.
- No real time streaming.

### Variety

- **Structured.** Daily and minute OHLCV.
- **Semi structured.** JSON API responses, SEC company facts.
- **Unstructured.** Headlines, 10-K / 10-Q text.
- **Formats.** CSV, zip, gzip JSON Lines, Delta.

### Veracity

| Issue (measured) | Handling |
| --- | --- |
| 9.8M rows with no ticker (Reuters 8.56M, Bloomberg 0.45M, lenta.ru 0.80M), copied into both files | tagged rows only |
| external file fully contained in nasdaq file | nasdaq file only |
| no tagged news before 2009 | window starts 2019 |
| 99% midnight timestamps, all marked unverified | next session delay |
| 1,376 true duplicate headlines (2.4%), same stock, day, and text | kept, slightly inflates news counts |
| empty months for large caps (AAPL 25, MSFT 27, AMZN 35 from 2020) | news check stops the run, universe limited |
| revenue growth, profit margin, liabilities to assets missing for 11%, 20%, 50% of rows, 157 of 280 filings truncated | training median, missing flags |

Repeated headline text adds 11,082 rows in total. 6,947 are one article tagged to several stocks, which is correct per stock. 4,135 repeat within one stock, mostly recurring titles such as "Guru Fundamental Report for CVX" (64 days) and reposts, and include the 1,376 true duplicates.

Market data clean: 0 nulls, 0 duplicate sessions, 0 OHLC violations, 0 quarantined rows, 99.4% mean minute coverage, 13 of 13,616 sessions under 50%.

### Value

- Tests whether public text adds predictive and economic value on unseen data.
- A negative result still identifies signals that do not survive costs.
- Reusable bronze, silver, gold tables, every number traceable to checksummed raw files.
- Useful to anyone weighing paid news sentiment signals or building a leakage free backtest.
- Judged against predict zero, always up, cash, equal weight, and 5 day momentum on an untouched 2023 test.

## Data Preparation

- **Selection.** nasdaq file, tagged rows, headlines only (article bodies missing for 57%).
- **Timing.** Text usable from next session open, features use data up to the close.
- **Validation.** Positive prices, OHLC consistency, timestamp parsing, quarantine, dedup on symbol and timestamp.
- **Aggregation.** Minute bars to realized volatility, up minute share, last hour volume share, coverage. Sessions under 50% coverage masked.
- **History.** 61 consecutive valid sessions per feature row.
- **Splits.** Chronological, boundary rows purged.
- **Missing, scaling, outliers.** Training median fill, no scaling (trees), outliers kept (real moves).

Main challenges were paced sequential Alpaca downloads, FNSPID coverage gaps, and a multiline quoted CSV that must be parsed record by record.

## Limitations and Risks

- **Selection bias.** News every month required, so only large, heavily covered companies.
- **Survivorship.** Current companies only, no delisting correction.
- **Timestamps.** Unverified, so the next session delay may miss same day signal.
- **Text features.** Short word list, tone 0 for most headlines.
- **Revisions.** Yahoo prices adjusted after the fact, SEC facts revisable.
- **Update frequency.** FNSPID ends Jan 2024, no extension past Nov 2023 without a new news source.
