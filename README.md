# CS483 Project

Team: **Profitable**

| NetID | GitHub |
| --- | --- |
| ebriz2 | `ebrizuela1` |
| astan27 | `asxvi`  |
| kle539 | `KhoiLe01`|
| dillonfp | `dillonpath` |

## Problem and Goal

Predict the next session open to close return of each stock from information available at the previous close, then turn the forecast into a long or cash signal and test it after transaction costs. Universe is CAT, XOM, WMT, INTC, CVX, KO, COST, MRK, GS, and NKE with SPY as market context, January 2019 to November 2023. Price claims are easy to overfit, so the design uses chronological splits, an untouched test period, and baselines that a useful model must beat.

### Research Question

Do SEC financial reports and FNSPID news headlines improve forecasts of next session open to close returns beyond daily and intraday market data, and does a cost aware trading policy built on them beat cash, equal weight, and momentum strategies?

## Deliverables

Every requirement and where it lives: [docs/requirements_checklist.md](docs/requirements_checklist.md).

| Requirement | Document |
| --- | --- |
| 1. data selection | [docs/data_selection.md](docs/data_selection.md) |
| 2. agile workflow | [docs/agile_workflow.md](docs/agile_workflow.md), [GitHub Projects](https://github.com/users/ebrizuela1/projects/2) |
| 3. EDA and cleaning | [docs/EDA.md](docs/EDA.md), per teammate in [docs/eda/](docs/eda/) |
| 4. machine learning | [docs/ML.md](docs/ML.md) |

## Data Plan

### Necessary Data

- Text: FNSPID news headlines, SEC 10-K and 10-Q filings
- Numerical: Yahoo Finance daily bars, Alpaca minute bars, SEC company facts, FNSPID daily prices (profiling only)

### How

FNSPID from Hugging Face, plus the Alpaca, Yahoo Finance, and SEC EDGAR APIs. Nothing is scraped.

### Where

| Source | Contents |
| --- | --- |
| FNSPID ([GitHub](https://github.com/Zdong104/FNSPID_Financial_News_Dataset), [Hugging Face](https://huggingface.co/datasets/Zihan1004/FNSPID), [arXiv](https://arxiv.org/abs/2402.06698)) | daily prices (5,231 tickers, 1962 to 2023), news (tagged from 2009) |
| [Alpaca Market Data API](https://docs.alpaca.markets/docs/historical-stock-data-1) | minute bars, needs API keys |
| [Yahoo Finance via yfinance](https://github.com/ranaroussi/yfinance) | daily bars, no key |
| [SEC EDGAR APIs](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) | 10-K and 10-Q text, company facts (revenue, income, liabilities) |

## Data Mining Task

### Methods

- Spark ETL into bronze, silver, gold Delta tables: exchange calendar alignment, validation, quarantine, exact dedup
- Minute bars aggregated to daily features (realized volatility, up minute share, last hour volume, coverage)
- Price features: returns over 1, 5, 20 sessions, 20 session volatility, relative volume, daily range, SPY returns
- Text features: FNSPID headline counts (1 and 7 day), word list tone, negative share, plus SEC report tone, length, age, revenue growth, profit margin, liabilities to assets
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
- **Sprint log.** [docs/agile_workflow.md](docs/agile_workflow.md)
- **Check in.** Once a week
- **Code.** Work on branches and merge to `main` through pull requests

## Instructors and graders permissions

No Databricks account is needed to grade. Reports, figures, and Spark DAG screenshots are in [docs/](docs/), and every notebook is in [notebooks/](notebooks/) as source.

Read only access to the team workspace (`dbc-537d718c-4921.cloud.databricks.com`) is available on request(since we do not know grader email). Email any team member the address you sign in to Databricks with.

<!-- The team member then runs these steps, with `<email>` as your address.

1. Add the user. Run `databricks users create --user-name <email>`, or use settings -> identity and access -> users -> add user.
2. Grant read only data access in the SQL editor.

   ```sql
   GRANT USE CATALOG, USE SCHEMA, SELECT, READ VOLUME ON CATALOG dataset TO `<email>`;
   GRANT USE CATALOG ON CATALOG workspace TO `<email>`;
   GRANT USE SCHEMA, SELECT, READ VOLUME ON SCHEMA workspace.profitable TO `<email>`;
   ```

3. Share code and runs with "can view".
   - git folder `/Workspace/Users/astan27@uic.edu/CS483-Project` -> share
   - jobs `MAIN_DAG` (pipeline) and `FNSPID_DAG` (full FNSPID) -> permissions -->

What you can see once inside Databricks:

| What | Where |
| --- | --- |
| tables and schemas | catalog explorer, `dataset` and `workspace.profitable` |
| raw files, configs, results, figures | `/Volumes/dataset/source_data/project_files/TradingCS483_multisource/` |
| notebooks | the git folder above |
| run history and task DAGs | workflows -> jobs -> `MAIN_DAG`, `FNSPID_DAG` |

## How to run

### Databricks (team workspace, serverless)

Setup is in [docs/databricks-setup.md](docs/databricks-setup.md). Full run steps (access, notebook order, settings, outputs) are in [docs/run.md](docs/run.md).

- `notebooks/00_setup.py` -> `01_ingest.py` -> `02_eda_fnspid_full.py`: full FNSPID into `workspace.profitable`, then profiling.
- `notebooks/02_historical_sources.ipynb` -> `03` -> `03b_pipeline_eda.py` -> `04` -> `05`: multisource pipeline (sources, features,
  EDA, random forest comparison, figures). The `notebooks/eda/` notebooks run any time after `03`. Needs Alpaca keys in a Databricks secret scope, an SEC contact email,
  and catalog, schema, and volume names set in the settings cell of `02_historical_sources.ipynb`.

### Local tests and synthetic demo

Python 3.12 and Java 17 or 21, in a separate venv from the Databricks extension `.venv`.

```bash
python3.12 -m venv .venv-local && source .venv-local/bin/activate
pip install -r requirements-local.txt
python -m pytest -q
python -m tradingcs483 demo --config configs/demo.yaml
```

The demo uses synthetic data and only checks the software.

## Repository layout

| Path | Contents |
| --- | --- |
| `notebooks/00_setup.py`, `01_ingest.py`, `02_eda_fnspid_full.py`, `ml_smoke_test.py` | full FNSPID ingestion and profiling, serverless ML smoke test (`workspace.profitable`) |
| `notebooks/01_checkpoint_databricks.py`, `02_historical_sources.ipynb`, `03_multisource_features.ipynb`, `03b_pipeline_eda.py`, `04_model_comparison.ipynb`, `05_results_and_figures.ipynb` | multisource pipeline: checkpoint, sources, features, EDA, model comparison, results (`dataset`) |
| `notebooks/eda/` | per teammate EDA: features, news, filings, minute bars |
| `notebooks/TradingCS483_Quickstart.ipynb` | local / Colab walkthrough of the `tradingcs483` CLI |
| `src/tradingcs483/` | pipeline package: providers, lake (bronze/silver), features, model, backtest, report, CLI |
| `configs/` | pipeline run configurations (`demo`, `pilot`, `intraday`, walk-forward folds) |
| `tests/` | pytest suite (CI: `.github/workflows/tests.yml`) |
| `docs/data_selection.md`, `docs/EDA.md`, `docs/ML.md` | required reports |
| `docs/eda/` | per teammate EDA write ups |
| `docs/figures/` | EDA and ML figures, job and query DAGs |
| `docs/agile_workflow.md` | sprint log, stand-ups, retrospectives, decisions |
| `docs/requirements_checklist.md`, `docs/run.md`, `docs/databricks-setup.md` | requirement map, run steps, CLI setup |
| `docs/project/` | course proposal and requirements (`Proj-Requirements.pdf`) |
| `databricks.yml` | Databricks bundle config for the VS Code extension |
| `examples/synthetic_check/` | outputs of an end-to-end synthetic run |
| `examples/fnspid_sip_*_full/` | result CSVs of the Databricks runs in `docs/ML.md` (model and portfolio comparison, feature importance, daily backtest) |
| `Dockerfile`, `compose.yaml`, `.env.example` | local Jupyter + Spark container |
| `pyproject.toml` / `uv.lock` | project + Databricks extension env (`uv sync`) |
| `requirements-local.txt` | separate local Spark env for the pipeline and tests (`pip install -r`) |
