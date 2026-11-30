# todo (temporary, delete before merge)

baseline is the khoi pipeline. real run done on nov 26: `fnspid_sip_cat_xom_wmt_2019_full`, experiment `rf_20261126T223510_f1dd9b`, outputs in `/Volumes/dataset/source_data/project_files/TradingCS483_multisource/...`

## access

- [x] catalog `dataset` all privileges for astan27
- [x] secret scope `tradingcs483` read for astan27, ebriz2, dillonfp
- [X] khoi grants catalog `dataset` all privileges to ebriz2 and dillonfp

## delete

- [x] `docs/Dillonpath example readme.md`, placeholder
- [x] `docs/news_reports.md`, half duplicates data_selection.md (lines 37 to 64)
- [x] "november 15 update" banner in readme, data_selection, environment_checkpoint, methodology, validation_status

## readme

- [x] cut lines 85 to 247, pasted package readme
- [x] data plan names fnspid as the source, drop unlinked kaggle row
- [x] username mapping table (asxvi, ebrizuela1, dillonpath, KhoiLe01 -> names, netids)
- [x] kanban columns match board (backlog, ready, in progress, in review, done)
- [x] goal and research question state the baseline task (next session open to close return, cat xom wmt, prices vs + reports vs + news, after costs)
- [x] layout table lists databricks.yml, docs/project, plus project requirements table with status

## code

- [x] `notebooks/03b_pipeline_eda.py` (runs after 03, before 04), stats, per stock iqr and z outliers, integrity checks, 5 plots in the run `eda/` folder. ran on databricks, success
- [x] old eda kept as `notebooks/02_eda_fnspid_full.py` (full fnspid profiling, code behind the veracity findings)
- [ ] commit executed copies of `02_historical_sources` to `05_results_and_figures` from the khoi workspace (code cells identical, adds outputs)
- [ ] `02_historical_sources.ipynb` intro cell matches its settings cell

## results (access ready)

- [ ] pull figures and csvs from the run `presentation/` folder (feature_importance, forecast_errors, test_portfolios, model_comparison, portfolio_comparison, data_catalog)ye
- [ ] `ML.md`: research question, splits, three variants, metrics, portfolio vs baselines, figures, spark dag screenshot
- [ ] `EDA.md`: stats and outliers on daily and minute tables, plus fnspid numbers from `02_eda_fnspid_full.py`, spark dag screenshot
- [ ] spark dag screenshot, rerun one cell of `03_multisource_features` or `04_model_comparison`, or khoi run history

## docs/data_selection.md (required deliverable)

- [ ] rewrite around baseline sources with measured counts (minutes 2,703,216, daily 5,360, headlines 18,558 from 15.4M record fnspid scan, filings 84, snapshots 2,161) plus full fnspid tables (20.15M price rows, 28.6M news rows, 30 gb raw)
- [ ] fnspid link and license (cc by-nc 4.0), alpaca, yahoo, sec terms
- [ ] 5 vs with real evidence, veracity covers untagged rows, duplicates, midnight timestamps, no news before 2009
- [ ] fix broken `reports/data_profile.json` link

## other docs

- [ ] `environment_checkpoint.md`: fill `[fill]` placeholders, serverless not classic, member table, drop widget step
- [ ] `methodology.md`: splits match the run (cat, xom, wmt, train 2018 to 2020, val 2021, cal 2022, test jan to nov 2023), cost 5 bps and regressor only per `04_model_comparison`
- [ ] `validation_status.md`: real runs on databricks nov 26 (01_checkpoint env test + daily pilot, multisource 02 to 05), workspace and ci exist, versions pinned in requirements-local.txt
- [ ] `02_historical_sources.ipynb` intro cell matches its settings cell

## presentation

- [ ] catalog screenshot (`workspace.profitable` and `dataset`)
- [ ] slides, every member speaks, 10 min

## cleanup (verified safe)

- [x] delete `notebooks/02_old(ALPACA news not work).ipynb`
- [x] delete `notebooks/config.py`, constants inlined in 00_setup, 01_ingest, 02_eda_fnspid_full, notebooks use the databricks `spark` session
- [x] delete merged remote branches `Khoi-dev`, `dillon-dev`, `fix/SmokeTest`
- [x] close superseded issues #7, #11, #13 to #16. open as reference #12, #19. open and needed #10, #17, #18
- [ ] reword #10, #17, #18 for the baseline
- note: `ml_smoke_test.py` fails as a default serverless job (spark ml not whitelisted), works with databricks connect or environment version 4 or later. same before config.py removal
- [ ] optional: fold `docs/news_reports.md` into methodology.md
- keep: `src/tradingcs483`, `configs/`, `tests/`, ci, `01_checkpoint_databricks.py` (ran on databricks, env test + daily pilot)

## board and merge

- [ ] add baseline tasks to the board (data_selection, eda, ml, slides), assign owners
- [ ] merge pr #27, then this branch
- [ ] delete todo.md

## 10 stock run (decide before final numbers)

- [ ] run `02_historical_sources` to `05_results_and_figures` from own git folder (not khoi workspace copy), `RUN_TAG = "fnspid_sip_10_2019"`, own `SEC_CONTACT_EMAIL`, same dates and splits, run 04 in the ui with environment 4+
- [ ] stocks: CAT, XOM, WMT, INTC, CVX, KO, COST, MRK, GS, NKE (+ SPY benchmark)
- spare tickers if the news gate fails (us 10-k filers, headlines every month 2019 to nov 2023, prices full range): T, AMD, GE, WFC, GILD, V, OXY, ABBV, WBA, CMG, FDX, NEE, ADBE, CMCSA, PEP, VRTX, ORCL, TSCO, UPS, EBAY, EA, EOG, DVN, BIIB, NEM
- avoid: foreign filers BHP, TSM, BIDU, ENB, SU (no 10-k), GLD (etf). fail the gate: AAPL, MSFT, AMZN, GOOGL, JPM, JNJ
- measured timing of the 3 stock run: minute download 9.4 min (2.1 s per chunk, sequential, 0.36 s pause per request), compute about 35 min total. 10 stocks about 1 to 1.3 h. keep cells moving, last run lost about 43 min idle between cells
- [ ] then repoint `RUN` in `03b_pipeline_eda.py` and rerun eda
- fallback: present the 3 stock run if the 10 stock run is not done

## databricks cleanup

- [ ] archive 7 old run folders into `TradingCS483_multisource/_archive/` (v1_sample, fnspid_v2_sample, fnspid_v2_full, fnspid_2020_full, fnspid_2020_04_full, fnspid_sip_2018_full, fnspid_sip_2020_full). sip_2018 and sip_2020 hold the news gate evidence for the 3 stock universe
- [ ] drop 18 sample tables `multisource_v1_sample_*`, `multisource_fnspid_v2_sample_*` in `dataset.source_data`
- [ ] optional: delete one of the two identical 23 gb fnspid nasdaq csv copies

## methods (decide last)

- [x] readme methods list matches code (daily random forest, word list tone), drop tf-idf, minhash, collaborative filtering or mark not done
- [ ] if anyone is 4 credit, add one extra analysis, minhash dedup of headlines is the cheapest
