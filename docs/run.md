# run the pipeline on databricks

end to end steps for the team workspace. cli setup is in [databricks-setup.md](databricks-setup.md).

## 1. access (once)

catalog owner runs in the sql editor, once per user (`<user>` is their workspace login email)

```sql
GRANT ALL PRIVILEGES ON CATALOG dataset TO `<user>`;
```

any workspace admin runs in a terminal, once per user, so notebooks can read the alpaca keys

```sh
databricks secrets put-acl tradingcs483 <user> READ
```

check

```sh
databricks catalogs get dataset
databricks secrets list-secrets tradingcs483
```

## 2. compute

- open each notebook from your git folder on `main`
- compute selector -> serverless, environment -> version 4 or later
- do not `%pip install pyspark`

## 3. where things live

| what | location |
| --- | --- |
| fnspid bronze tables | `workspace.profitable.prices_raw`, `news_raw` |
| pipeline tables | `dataset.source_data` (bronze), `dataset.cleaned_data` (silver), `dataset.features_and_predictions` (gold) |
| raw files, configs, results | `/Volumes/dataset/source_data/project_files/TradingCS483_multisource/<run_tag>_full/` |
| alpaca keys | secret scope `tradingcs483`, keys `alpaca-key-id`, `alpaca-secret-key` |

current run is `fnspid_sip_10_2019_full` (10 stocks), its config is

```python
CONFIG_PATH = '/Volumes/dataset/source_data/project_files/TradingCS483_multisource/fnspid_sip_10_2019_full/config.json'
```

## 4. models and figures only (reuses downloaded data)

1. `03_multisource_features.ipynb` with the `CONFIG_PATH` above -> gold feature table
2. `03b_pipeline_eda.py`, set `RUN` to the run tag plus `_full` -> stats, outliers, integrity checks, `stats.md` and figures in the run `eda/` folder
3. `04_model_comparison.ipynb`, same `CONFIG_PATH`, `RUN_ID = ""` for a new experiment, cost and rf grid in its settings cell -> three random forest variants (market, + reports, + news), test metrics, portfolio vs baselines
4. `05_results_and_figures.ipynb`, same `CONFIG_PATH`, `EXPERIMENT = "latest"` -> csvs, png figures, `results.html`, `presentation_notes.md` in `experiments/<run_id>/presentation/`

## 5. new data collection

only when changing stocks, dates, or sources.

1. in `02_historical_sources.ipynb` settings cell set a new `RUN_TAG`, your own contact email in `SEC_CONTACT_EMAIL`, `FULL_STOCKS`, dates, splits
2. run with `MODE = "sample"` first (aapl, one month), then `MODE = "full"`
3. it downloads fnspid once (23 GB, cached), yahoo daily bars, alpaca minute bars, sec filings, then writes bronze tables. the download is paced python, expect it to take a while
4. copy the printed `CONFIG_PATH` into 03, 04, 05, set `RUN` in 03b, and run section 4

never run two copies of 02 on the same `RUN_TAG`.

## 6. fnspid eda (separate, `workspace.profitable`)

`00_setup.py` -> `01_ingest.py` -> `02_eda_fnspid_full.py`. ingest downloads fnspid into the `raw` volume and writes `prices_raw`, `news_raw`. eda prints profiling stats and saves figures to `/Volumes/workspace/profitable/raw/figures`.

## 7. spark dag screenshots

serverless has no spark ui. under a cell output click see performance -> pick a query -> see query profile -> graph view. past runs are in query history (sidebar). the notebook task graphs are the `MAIN_DAG` and `FNSPID_DAG` jobs in jobs & pipelines (tasks tab), saved in `docs/figures/dag_*_job.png`.
