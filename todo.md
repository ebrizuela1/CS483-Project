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

## results (access ready)

- [ ] pull figures and csvs from the run `presentation/` folder (feature_importance, forecast_errors, test_portfolios, model_comparison, portfolio_comparison, data_catalog)
- [ ] `ML.md`: research question, splits, three variants, metrics, portfolio vs baselines, figures, spark dag screenshot
- [ ] `EDA.md`: stats and outliers on daily and minute tables, plus fnspid numbers from `02_eda.py`, spark dag screenshot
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
- [x] delete `notebooks/config.py`, constants inlined in 00_setup, 01_ingest, 02_eda, notebooks use the databricks `spark` session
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

## optional

- [ ] 10 stock run under a new `RUN_TAG` (448 tickers have headlines every month 2019 to nov 2023), only after cleanup

## methods (decide last)

- [x] readme methods list matches code (daily random forest, word list tone), drop tf-idf, minhash, collaborative filtering or mark not done
- [ ] if anyone is 4 credit, add one extra analysis, minhash dedup of headlines is the cheapest
