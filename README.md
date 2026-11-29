# CS483 Project

Team: **Profitable**

| NetID | GitHub |
| --- | --- |
| ebriz2 | `ebrizuela1` |
| astan27 | `asxvi`  |
| kle539 | `KhoiLe01`|
| dillonfp | `dillonpath` |

## Problem and Goal

Predict the next session open to close return of each stock from information available at the previous close, then turn the forecast into a long or cash signal and test it after transaction costs. Universe is CAT, XOM, and WMT with SPY as market context, January 2019 to November 2023. Price claims are easy to overfit, so the design uses chronological splits, an untouched test period, and baselines that a useful model must beat.

### Research Question

Do SEC financial reports and FNSPID news headlines improve forecasts of next session open to close returns beyond daily and intraday market data, and does a cost aware trading policy built on them beat cash, equal weight, and momentum strategies?

## Data Plan

### Necessary Data

- **Text.** FNSPID news headlines and SEC filings
- **Numerical.** FNSPID daily prices, Yahoo Finance daily bars, Alpaca minute bars

### How

Data comes from public datasets or is scraped from relevant websites.

### Where

| Source                                                                                                                                                                                    | Contents                                  | Time Estimate |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------- | ------------- |
| FNSPID ([GitHub](https://github.com/Zdong104/FNSPID_Financial_News_Dataset), [Hugging Face](https://huggingface.co/datasets/Zihan1004/FNSPID), [arXiv](https://arxiv.org/abs/2402.06698)) | daily prices (5,231 tickers, 1962 to 2023), news (tagged from 2009) | Hours         |
| [Alpaca Market Data API](https://docs.alpaca.markets/docs/historical-stock-data-1) | minute bars, needs API keys | Hours |
| [Yahoo Finance via yfinance](https://github.com/ranaroussi/yfinance) | daily bars, no key | Hours |
| [SEC EDGAR APIs](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) | Filings, earnings releases, and footnotes | 1 to 2 days |

## Data Mining Task

### Methods

- Spark ETL into bronze, silver, gold Delta tables: exchange calendar alignment, validation, quarantine, exact dedup
- Minute bars aggregated to daily features (realized volatility, up minute share, last hour volume, coverage)
- Price features: past returns, volatility, RSI, trend slope, SPY context
- Text features: FNSPID headline counts (1 and 7 day), word list tone, negative share, plus SEC report tone, length, age
- `pyspark.ml` random forest regression, three variants (market, + reports, + news), tree settings chosen by validation RMSE
- Evaluation: MAE, RMSE, direction accuracy vs always up, interval coverage, backtest after 5 bps per side vs cash, equal weight, 5 day momentum

## Schedule

| Week              | Milestone                                                                  |
| ----------------- | -------------------------------------------------------------------------- |
| W8 Friday (10/16) | Start                                                                      |
| W10               | Ensure data quality, collect data, test implementation and experimentation |
| W11 Sunday        | Midterm check                                                              |
| W13               | Polish repo, show methodology, ensure implementation quality               |
| W14               | Slides, presentation prep and practice, final polishing                    |
| W15 Sunday        | Final due                                                                  |

## Team Process

- **Model.** Kanban (Agile) with one task board (Backlog, Ready, In progress, In review, Done)
- **Board.** GitHub Projects, linked to this repo
- **Check in.** Once a week
- **Code.** Work on branches and merge to `main` through pull requests

## Project requirements

Each formal requirement and where it lives: [docs/requirements_checklist.md](docs/requirements_checklist.md).

## Repository layout

| Path | Contents |
| --- | --- |
| `notebooks/00_setup.py`, `01_ingest.py`, `02_eda.py`, `ml_smoke_test.py` | FNSPID ingestion, EDA, and serverless ML smoke test on Databricks (`workspace.profitable`) |
| `notebooks/01_checkpoint_databricks.py`, `02_historical_sources.ipynb` … `05_results_and_figures.ipynb` | multisource pipeline notebooks: checkpoint, sources, features, model comparison, results |
| `notebooks/TradingCS483_Quickstart.ipynb` | local / Colab walkthrough of the `tradingcs483` CLI |
| `src/tradingcs483/` | pipeline package: providers, lake (bronze/silver), features, model, backtest, report, CLI |
| `configs/` | pipeline run configurations (`demo`, `pilot`, `intraday`, walk-forward folds) |
| `tests/` | pytest suite (CI: `.github/workflows/tests.yml`) |
| `docs/` | data selection, environment checkpoint, methodology, news/reports, validation status, Databricks setup, run steps |
| `docs/project/`, `Proj-Requirements.pdf` | course proposal and requirements |
| `databricks.yml` | Databricks bundle config for the VS Code extension |
| `examples/synthetic_check/` | outputs of an end-to-end synthetic run |
| `Dockerfile`, `compose.yaml`, `.env.example` | local Jupyter + Spark container |
| `pyproject.toml` / `uv.lock` | project + Databricks extension env (`uv sync`) |
| `requirements-local.txt` | separate local Spark env for the pipeline and tests (`pip install -r`) |

## How to run

### Databricks (team workspace, serverless)

Setup is in [docs/databricks-setup.md](docs/databricks-setup.md). Full run steps (access, notebook order, settings, outputs) are in [docs/run.md](docs/run.md).

- `notebooks/00_setup.py` -> `01_ingest.py` -> `02_eda.py`: FNSPID into `workspace.profitable`, then EDA.
- `notebooks/02_historical_sources.ipynb` -> `03` -> `04` -> `05`: multisource pipeline (sources, features,
  random forest comparison, figures). Needs Alpaca keys in a Databricks secret scope, an SEC contact email,
  and catalog, schema, and volume names set in the settings cell of `02_historical_sources.ipynb`.

### Local tests and synthetic demo

Python 3.12 and Java 17 or 21, in a separate venv from the Databricks extension `.venv`.

```bash
python3.12 -m venv .venv-local && source .venv-local/bin/activate
pip install -r requirements-local.txt
python -m pytest -q
python -m tradingcs483 demo --config configs/demo.yaml
```

The demo uses synthetic data and only checks the software. See [methodology](docs/methodology.md) and
[validation status](docs/validation_status.md).
