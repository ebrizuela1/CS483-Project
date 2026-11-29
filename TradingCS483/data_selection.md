> **November 15 update:** News summaries and SEC filing-text collection and time-aware text features are now implemented. See [news/report extension](docs/news_reports.md). This update supersedes earlier statements that text is future work. Historical coverage and live text collection remain unverified.

# Data Selection — TradingCS483

**Team:** Profitable  
**Members:** Edgar Brizuela, Alex Stanson, Khoi Viet Le, Dillon Pathammavong  
**Status:** Checkpoint draft, November 14, 2026. Source documentation and a synthetic software run
have been checked; a four-record AAPL daily API sample was also retrieved. Full real-dataset counts
and shared-team access still need to be measured.

## Project Goal

We want to use available stock-market data to analyze trends, predict returns, and generate signals
that can be evaluated before considering a trading decision. The first prediction task is deliberately
specific: use information available after a trading session closes to estimate each stock's next-session
open-to-close return. Compare a long/cash signal against cash and simple strategies after transaction costs.

This is worth investigating because accurate-looking price predictions can be misleading when the
evaluation leaks future information or ignores execution costs. Our project combines a scalable data
pipeline with a chronological experiment that can also conclude that staying in cash is preferable.

## Data Sources

| Source / publisher | Data and access | Restrictions and role |
| --- | --- | --- |
| [Alpaca historical bars](https://docs.alpaca.markets/us/reference/stockbars), Alpaca Markets | API-key authenticated JSON OHLCV bars; monthly time slices, all pagination tokens followed. | Main intraday source. The config explicitly requests IEX; access depends on account entitlements. IEX is one exchange, not consolidated market volume. Review [market-data access](https://docs.alpaca.markets/us/docs/about-market-data-api) and applicable vendor terms before collecting or sharing. |
| [Yahoo data through yfinance](https://github.com/ranaroussi/yfinance), Yahoo Finance data accessed with a community client | Daily historical adjusted OHLCV via Python, without an API key. | Small development pilot. The client states that Yahoo's finance API is intended for personal use. The software license is not a redistribution license for data. No raw Yahoo data should be published with the code. Historical minute coverage is limited, so this is not our multiyear minute source. |
| [SEC EDGAR company facts](https://www.sec.gov/search-filings/edgar-application-programming-interfaces), U.S. SEC | Public JSON financial concepts and observations, joined to symbols by CIK mapping. | Supplemental company context only. No API key, but identify the client and comply with [SEC fair access](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data). Current snapshots are excluded from historical forecasts until availability-time handling is implemented. |
| [exchange_calendars](https://github.com/gerrymanoim/exchange_calendars), community-maintained calendar library | XNYS sessions, holidays, opens, and closes. | Reference metadata for session alignment and early closes; calendar corrections can affect results. |

The documented Alpaca Basic offering includes IEX data, historical coverage since 2016, rate limits, and
recent-data restrictions. This is a documentation-level finding, not confirmation of our account's full
historical entitlement or every ticker's availability. We will first verify a small real-data request.
See the [feed explanation](https://docs.alpaca.markets/us/docs/market-data-faq).

## Dataset Description

Each normalized market record contains `symbol`, UTC `timestamp`, `open`, `high`, `low`, `close`,
`volume`, `source`, `feed`, `interval`, `adjustment`, and `retrieved_at`.
Prices are consistently adjusted within a source. For minute data, an exchange calendar maps bars to
regular trading sessions. We retain company-facts JSON as a separate dataset; it is not joined into ML features.

| Dataset / scenario | Records | Sizes and format | Evidence status |
| --- | --- | --- | --- |
| Generated software fixture: 4 symbols, 2020–2024 | 5,032 daily bars | 255,109 bytes in the initial raw fixture directory including manifests; gzip JSON Lines and Parquet outputs | Measured locally. Synthetic, not evidence about a vendor or investment returns. |
| Small Yahoo access check: AAPL, January 2–5, 2024 | 4 daily bars | Returned through the actual yfinance client; full storage size not measured | Access/schema check succeeded; not a training experiment. |
| Default Yahoo pilot: 10 symbols, 2018–2025 | Approximately 20,160 daily bars using 252 sessions/year | Actual bytes not yet measured; client data normalized to gzip JSON Lines | Planning estimate; download not executed here. |
| Default minute configuration: 10 symbols, 2020–2025 | At most roughly 5,896,800 regular-session one-minute slots using 252 × 390 × 6 × 10 | Actual vendor row count and compressed bytes not yet measured | Nominal slot estimate. Holidays, early closes, missing trades, and IEX coverage reduce actual rows. |
| Possible expansion: 500 symbols over 5 years | Roughly 245,700,000 regular-session minute slots | If measured storage were 60–120 bytes/bar, one representation would require roughly 14.7–29.5 GB; raw JSON, Parquet, and intermediate tables add separate costs | Scale scenario only. Universe, access, actual bytes/bar, and capacity remain to be verified. |

The ten-symbol configuration includes nine stocks and SPY as market context. It is a development universe,
not a representative or historical index-membership sample. We will document the expanded universe before
claiming market-wide results. `reports/data_profile.json` records measured counts, invalid/duplicate rows,
symbol coverage, and stage file sizes. `profile` updates the storage inventory after later stages finish.

## Analysis of the 5 Vs

### Volume

The daily pilot alone is small and does not establish a Big Data claim. Our main workload is multiyear
minute history across a wider universe, followed by session-level aggregation and cross-symbol analysis.
It creates repeated sorts and shuffles by symbol/time, partition management, deduplication, and intermediate
storage. These costs matter as the universe grows, even though the final ML table contains daily observations.

Spark processes the raw panel and writes Parquet partitioned by year/month. Calendar metadata is a small
broadcast join. Raw bars are not collected into a driver-side pandas table. Final daily portfolio series are
small enough to collect for reporting. We will record elapsed time, rows/second, disk bytes, and partition
counts for progressively larger real subsets before selecting a final scale. A larger row count alone is
not the justification: the challenge is reproducible processing across histories, feeds, symbols, and updates.

### Velocity

Market observations arrive throughout each trading session; filings arrive irregularly. This first version
uses batch historical ingestion and after-session analysis. Downloads are divided into monthly shards with
completion manifests and checksums. Extending the configured end date incorporates later data; overlapping
snapshots are deduplicated using retrieval time. Refreshing shards handles corrections explicitly.

The implemented system is batch, not real-time streaming. It excludes the current NY calendar date during
downloads, avoiding incomplete-session data. Scheduled ingestion, event-time watermarks, and quote-level
streaming are possible future work, not capabilities claimed by this checkpoint.

### Variety

The pipeline handles numerical market bars, JSON API responses and provenance, exchange-calendar tables,
and nested SEC financial-facts JSON. Gzip JSON Lines preserve normalized records, and Parquet supports
distributed analytical reads. SEC identifiers and company concepts add useful context for presentation.

The main integration problems are time zones, interval definitions, corporate actions, ticker-to-CIK
mapping, sparse exchange coverage, and financial-statement revisions. Additional sources are included only
when they contribute to the task. News text is not yet ingested or used by the model.

### Veracity

We validate positive prices and volume, finite values, timestamps, and OHLC consistency; invalid records
are quarantined. Duplicate symbol/timestamp observations are resolved deterministically in favor of the
latest retrieved snapshot. A calendar removes out-of-session minute bars and recognizes early closes.
The minute aggregation reports coverage and requires boundary-minute observations.

We still need to investigate provider-specific gaps, adjustments, ticker changes, halted/delisted securities,
and whether bar-based execution prices are adequate. IEX prices and volumes are not interchangeable with
SIP. Today's selected survivors can bias historical conclusions. Retrospectively adjusted histories are not
a complete point-in-time market archive. Code checks cannot eliminate these data-source limitations.

### Value

The system answers concrete questions: do causal trend, volatility, volume, and intraday features improve
next-session return forecasts over a constant prediction? Do their signals outperform cash, an eligible
equal-weight intraday strategy, and a simple momentum strategy after costs? Does performance persist across
non-overlapping chronological test periods?

We measure return MAE/RMSE, directional accuracy, ROC AUC, Brier score, interval coverage, net return,
drawdown, volatility, trade counts, and zero-cash-rate Sharpe. A negative result is useful: it identifies
signals that do not justify their costs. Students and researchers can use the data and evidence pipeline;
the current code does not establish investment profitability.

## Data Preparation

1. Fetch completed historical sessions, retain provenance, and finish every pagination page.
2. Normalize UTC timestamps and schema; maintain consistent feed and adjustment settings.
3. Validate records, quarantine failures, deduplicate, and write partitioned Parquet.
4. For minute inputs, aggregate regular sessions and derive daily trading-activity features.
5. Build rolling features using past/current sessions only; require a complete 61-session history.
6. Join next-session outcomes by the exchange calendar, never by the next available observation.
7. Split chronologically; purge outcomes crossing a partition boundary. Use validation for policy
   selection, a later calibration period for residual intervals, and the final period for testing.

Raw history can be revised, so model comparisons should share a fixed data snapshot. Ingestion is resumable,
but the current `prepare` step rebuilds derived tables in batch; incremental distributed merges are future work.

## Limitations and Risks

- Real-data downloads, actual scale, API entitlements, and shared-team access are not yet verified here.
- The development ticker set has selection/survivorship bias. No delisting-return correction is implemented.
- API delays, outages, rate limits, and permitted use can constrain collection or redistribution.
- Sparse or missing next-session prices can bias evaluation. Strict mode stops instead of silently dropping
  those outcomes. Relaxing it requires reporting the exclusions and treating results as exploratory.
- Corporate-action adjustments, inaccurate bar boundaries, and calendar revisions can alter features.
- Transaction costs are assumptions. The simulation omits order-book impact, capacity limits, taxes,
  borrow costs (no shorting), and overnight positions; bar fills are only execution proxies.
- Historical association does not establish future performance. RF scores are not calibrated probabilities,
  and dependent market observations do not satisfy standard independent calibration assumptions.
- Current SEC snapshots are context only. Filing-time features and news sentiment require additional work.

**Before submitting:** replace planning estimates with the measured real subset profile, add the repository
URL and chosen universe, record the shared-environment test, and verify all four members' and instructors' access.

## Checkpoint update

Project Goal: compare prices-only predictions against prices plus news/report features using identical
symbols, dates, transaction costs and temporal splits. Predictive improvement remains unproven.

Data Sources: Yahoo Finance through yfinance for recent news summaries and press releases; SEC EDGAR
submissions and primary filing HTML for report text. References:
https://ranaroussi.github.io/yfinance/reference/api/yfinance.Ticker.html
https://www.sec.gov/search-filings/edgar-application-programming-interfaces
https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data

Volume: measure document counts, total text bytes and stored bytes after collection; no real-text
volume has been verified in this update. The market-data scale estimates remain planning estimates.
Velocity: run these batch commands again to accumulate snapshots; no recurring job is configured.
Variety: structured prices, semi-structured news JSON, and unstructured filing text are now supported.
Veracity: preserve timestamps, provenance and content hashes; record partial failures and revisions.
Value: evaluate whether text improves held-out return errors and net trading performance.
Preparation: HTML-to-text extraction, deduplication, timestamp-aware seven-day aggregation, and
Spark joins. SEC text includes tables and boilerplate; section extraction is future work.
Limitations: current-source coverage, publisher rights, API access, revised text, and simplistic tone.
SEC fair-access pacing is single-process; coordinate the team's aggregate request rate.

## Validation scope

The prior 17-test and synthetic-run evidence applies to the earlier prices-only version. This update
was syntax checked and its pure text scoring/deduplication logic was checked locally. New live news,
SEC requests, the updated yfinance dependency, and Spark text joins have not been executed here.
Re-run the full test suite and a text-eligible experiment in the selected shared environment.
