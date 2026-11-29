# News and reports extension — November 15, 2026

The project now implements Yahoo news/press-release title and summary collection, plus SEC 10-K,
10-Q and 8-K primary-document HTML download and text extraction. SEC collection uses the recent
submissions list and a configurable filing limit; it is not a complete historical archive.
Full publisher news articles and analyst research PDFs are not downloaded by this extension.

## Run

```bash
python -m pip install -r requirements-local.txt
python -m tradingcs483 news --config configs/pilot.yaml
export SEC_USER_AGENT='TradingCS483 your-actual-email@example.edu'
python -m tradingcs483 filings --config configs/pilot.yaml
```

Inspect `reports/news_collection.json` and `reports/filing_collection.json` for per-symbol failures,
empty results and collected counts. Empty-or-cached news is not evidence of a complete collection.
Documents are stored under `bronze/text` with text, source IDs, publication and retrieval times,
URLs and content hashes. Identical content is cached; revisions get separate records.

Set `use_text: true` in a copied config, then run `prepare` and `train`. This adds seven-day
news/filing counts, word counts and a simple transparent word-list tone score to the same forests.
The tone score is a baseline, not a validated financial sentiment model. Revised documents may
both enter the seven-day counts, so these count document observations rather than unique events.
Keep `use_text: false` for the prices-only baseline, rebuild features for each configuration,
and use separate run names. Saved models reject incompatible text-feature settings.

Availability is conservatively the first retrieval time. Publication timestamps are retained but
never used to pretend today's retrieved text was available in an earlier backtest. The decision
cutoff remains the session close; later news enters a later session. The training routine requires
some eligible text in every chronological partition, but that check alone does not establish
complete coverage. Recent Yahoo news cannot fill the original 2018–2025 experiment. Collect a
prospective archive and align all four date partitions with it, or implement and audit a licensed
historical source with original-version availability evidence. Do not backdate retrieved snapshots.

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
