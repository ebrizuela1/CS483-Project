> **November 15 update:** News summaries and SEC filing-text collection and time-aware text features are now implemented. See [news/report extension](docs/news_reports.md). This update supersedes earlier statements that text is future work. Historical coverage and live text collection remain unverified.

# TradingCS483 — market data, prediction, and stock signals

Team: **Profitable** — Edgar Brizuela, Alex Stanson, Khoi Viet Le, Dillon Pathammavong.

This repository implements the checkpoint's data discovery and Spark environment requirements,
then extends them into a research pipeline that estimates stock returns and produces **BUY_NEXT_OPEN**
or **STAY_CASH** signals. It does not submit orders.

The precise task is: after session `t` closes, predict the **next trading session's open-to-close return**.
An indicated position opens next session, closes that same session, and holds no overnight exposure.
This is one concrete, testable starting point for the original stock-analysis goal.

## What is included

- `data_selection.md`: required RQ 1.1 document with the requested sections and 5 Vs.
- `docs/environment_checkpoint.md`: RQ 1.2 text and team/instructor access checklist for Canvas.
- Daily Yahoo Finance pilot and paginated Alpaca minute-data ingestion.
- Optional SEC company-facts download for company context, outside the historical ML feature set.
- Spark validation, deduplication, quarantine, partitioned Parquet, and measured data profiles.
- Causal technical and trend features; minute-derived daily features in the larger configuration.
- Spark random forest return regression and up/down classification.
- Four chronological partitions, cost-aware signal selection, empirical return intervals,
  saved models, and independent expanding-window experiments.
- A self-contained HTML experiment report, CSV signals, baseline comparisons, and automated tests.
- A completed **synthetic** software example in `examples/synthetic_check/`.

Prefer a notebook? Open `notebooks/TradingCS483_Quickstart.ipynb` locally or in Colab.

## Quick start (Linux, macOS, or Windows WSL2)

Use Python 3.10–3.12 and Java 17 or 21. The reproducible local Spark version is 4.0.1.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[local,dev]'

# Initial Spark + Parquet validation; no API keys or network data required.
python -m tradingcs483 smoke --config configs/demo.yaml

# End-to-end synthetic software check, including models and reports.
python -m tradingcs483 demo --config configs/demo.yaml

# Real daily data: download, prepare, train, evaluate, and write signals.
python -m tradingcs483 run --config configs/pilot.yaml
```

If Spark cannot resolve the local hostname, run `export SPARK_LOCAL_IP=127.0.0.1` before the commands.
The first installation downloads Spark and can take several minutes. The daily pilot requires internet access
but no API key; Yahoo throttling or service changes can still interrupt access.

Open `data/pilot/reports/<run_id>/report.html`. The latest run ID is recorded in
`data/pilot/reports/latest.json`. Open `signals.csv` for the corresponding per-stock output.
The supplied pilot ends on **2026-01-01 (exclusive)**, so its signals are historical, not today's recommendations.

## What a signal means

`prediction` is predicted gross next-session return, in decimal units: `0.005` means 0.5%.
`p_up` is the classifier's score for a positive gross return; it is **not** a calibrated probability.
`return_lower` and `return_upper` form an empirical interval estimated from the separate calibration period.

The validation period selects probability and return thresholds by net portfolio growth, including costs.
Cash is a candidate. If no candidate beats cash with enough validation trades, all model signals stay in cash.
For a buy, the backtest allocates a fixed `1 / number_of_stocks` capital slot, including entry costs, and sells
at that session's close. It does not interpret `STAY_CASH` as a recommendation about an existing long-term holding.

## Work in stages

```bash
python -m tradingcs483 ingest  --config configs/pilot.yaml
python -m tradingcs483 prepare --config configs/pilot.yaml
python -m tradingcs483 train   --config configs/pilot.yaml
python -m tradingcs483 signals --config configs/pilot.yaml
python -m tradingcs483 profile --config configs/pilot.yaml
python -m tradingcs483 walk-forward --config configs/pilot.yaml
python -m pytest -q
```

`ingest` skips completed, checksum-matching monthly shards. To incorporate newer sessions, extend `end`
in the config, ingest, prepare, then run `signals` with the saved model. This is still an **as-of-data**
forecast: inspect `date` and `next_date`. The downloader intentionally excludes the current NY calendar date.
Run it before the next session opens if using its forecast prospectively. Retrain using revised chronological
cutoffs when appropriate; the software does not schedule retraining or calibrate for regime changes automatically.

Use `--refresh` with `ingest` or `run` to retrieve provider revisions. Historical results depend on the saved
data snapshot. Do not refresh the dataset halfway through a comparison.

## Larger minute-data setup

Create your own Alpaca account/API credentials and export them in your shell or secret manager:

```bash
export APCA_API_KEY_ID='YOUR_KEY'
export APCA_API_SECRET_KEY='YOUR_SECRET'
python -m tradingcs483 run --config configs/intraday.yaml
```

The minute config starts with ten symbols including SPY, not an automatic full-market download.
It requests `feed=iex` explicitly. IEX is a single exchange; its volumes and coverage differ from consolidated SIP.
Change `feed` only if your account permits it, and use a different `root` for the comparison.
The code never silently substitutes another feed.

For more symbols, create a text file with one symbol per line, include SPY, and set
`symbols_file: universe.txt` in the config (path relative to the config file).
Choose and document the universe; a list of today's surviving companies has survivorship bias.
This downloader intentionally stops on an empty symbol/month so unavailable history is investigated.
It does not yet implement historical index membership or delisting-return corrections.

Spark filters minute bars using the XNYS session calendar, including holidays and early closes, then computes
daily OHLCV, realized volatility, up-minute fraction, last-hour volume share, and coverage.
It requires observations at the first and last regular minute plus the configured coverage fraction.
Sparse IEX data can fail these checks. `strict_outcomes: true` stops evaluation when an otherwise eligible
signal has no valid next-session price. Investigate the missing observations or use better-covered data;
disabling the check makes the result exploratory and can introduce selection bias.

The daily ML table is smaller than the raw minute table. The Big Data work is distributed ingestion output
processing, deduplication, session aggregation, and feature construction. Model training does not pretend that
one daily prediction is an independent label for every input minute.

## SEC company context

```bash
export SEC_USER_AGENT='TradingCS483 contact@your-actual-domain.edu'
python -m tradingcs483 sec --config configs/pilot.yaml
```

This writes raw company-facts JSON plus a symbol/CIK context summary. Supply an actual contact address.
It downloads at most four company requests per second in a single process. Coordinate the team to remain
below the SEC's aggregate limit. These current snapshots are deliberately excluded from model inputs:
using them historically would require careful filing-time and revision handling.
News ingestion/sentiment is a future extension, not part of the tested model.

## Shared environment and the checkpoint

Use a **team Databricks workspace with classic Spark compute** for the shared checkpoint environment;
the Docker/local environment is a development and fallback option. See
[environment instructions](docs/environment_checkpoint.md) and `notebooks/01_checkpoint_databricks.py`.
No workspace has been provisioned by this package. Each person must actually run the smoke test there.

In a cluster, use a shared filesystem path visible to the driver and all workers, such as a Unity Catalog
Volume, and set `spark_master: null` to reuse the active notebook session. The ingestion/cache layer uses
Python filesystem operations; direct `s3://` or `abfss://` roots are **not supported** by this starter.
Use a mounted/shared path. Do not run concurrent writers against the same output root.

For Docker locally:

```bash
cp .env.example .env
# Edit .env and replace JUPYTER_TOKEN.
docker compose up --build
```

Open localhost:8888 and enter the configured token. Docker runs local-mode Spark inside one container;
it is not evidence of a multi-user cluster deployment.

Before submission, commit `data_selection.md` and the source/docs to the team's actual GitHub repository,
fill in the environment and repository URLs, verify every member's access, and put RQ 1.2 on Canvas.
Do not commit API secrets, raw vendor data, or generated model directories.

See [methodology](docs/methodology.md), [data-selection documentation](data_selection.md), and
[validation status](docs/validation_status.md) for assumptions, evidence, and remaining work.
