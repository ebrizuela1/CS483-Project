> **November 15 update:** News summaries and SEC filing-text collection and time-aware text features are now implemented. See [news/report extension](news_reports.md). This update supersedes earlier statements that text is future work. Historical coverage and live text collection remain unverified.

# Validation status

Prepared November 14, 2026 (America/Chicago). Raw machine-readable reports use UTC timestamps.

## Actually executed

- A local Spark 4.0.1 / Python 3.12.14 / Java 21 environment started successfully.
- The environment smoke test wrote/read 10,000 rows of partitioned Parquet; row count and
  ID sum matched the assertions. This is local evidence, not a claim about a team workspace.
- The synthetic pipeline completed: 5,032 generated daily bars, quality checks, Parquet,
  3,594 feature-ready stock observations, two random forests, validation policy selection,
  calibration intervals, a 753-row final test, persisted/reloaded models, signals, and an HTML report.
- In that fixture, validation selected cash after costs. This result is solely a software demonstration.
- An actual Yahoo Finance/yfinance request for AAPL returned four daily records covering
  January 2–5, 2024. This checked access and schema only; it was not a real-market experiment.
- 17 automated tests passed. The checks cover costs, drawdown, chronology, causal feature invariance, missing sessions,
  benchmark gaps, early closes, minute aggregation, pagination, caching, malformed timestamps,
  OHLC integrity, and duplicate resolution. See the final `examples/synthetic_check/test_results.txt`.

## Not executed or established

- Full Yahoo pilot training/backtest on real market data.
- Actual Alpaca downloads or SEC downloads requiring account credentials/contact configuration.
  Alpaca pagination was tested with mocked provider pages.
- A full-scale minute experiment, multi-worker scaling benchmarks, or cost/capacity estimation.
- Browser rendering of the HTML report (local browser launch was blocked); its markup, chart data,
  output files, and relative links were checked.
- Docker image construction, a hosted Colab run, a Databricks workspace deployment, GitHub CI,
  or verification of team/instructor access.
- A profitable strategy, predictive advantage on real data, or future interval coverage.

## Reproduce

```bash
python -m pip install -r requirements-local.txt
python -m pytest -q
python -m tradingcs483 demo --config configs/demo.yaml
```

The bundled example preserves the metrics/configuration and data manifests from the executed run.
Its recorded local root identifies the execution location and is not a path you must use. The
generated raw fixture and saved binary models are omitted from the deliverable; rerun `demo` to create
them. The package contains no API keys and does not include a downloaded vendor market-data archive.

Spark and dependency updates can change floating-point results or calendar revisions. The local
Spark and yfinance versions are pinned in the optional dependency group; the tested versions are also
recorded in `examples/synthetic_check/tested_versions.json`.
