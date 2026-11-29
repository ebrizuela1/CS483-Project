# News and reports extension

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
