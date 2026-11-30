# todo (temporary, delete before merge)

final run `fnspid_sip_10_2019_full`, experiment `rf_20261130T030515_831d4b`, outputs in `/Volumes/dataset/source_data/project_files/TradingCS483_multisource/fnspid_sip_10_2019_full/`. 3 stock run `fnspid_sip_cat_xom_wmt_2019_full` kept as a comparison only.

## repo

- [x] notebook settings match the 10 stock run (02 stocks and tag, 03/04/05 `CONFIG_PATH`, 03b `RUN`), sec email blank
- [x] `docs/ML.md` 10 stock results, 3 vs 10 comparison, figures, job dag
- [x] `docs/data_selection.md` 10 stock counts, duplicate breakdown, value
- [x] figures in `docs/figures/ml/`, `docs/figures/eda/`, job graphs in `docs/figures/dag_*_job.png`
- [ ] `docs/EDA.md` from `eda/stats.md`, figures, fnspid profiling, dags
- [ ] query profile screenshots (03b minute outliers, 03 feature build from query history) -> `docs/figures/eda/dag_query.png`, `docs/figures/ml/dag_query.png`
- [ ] decide: remove package scaffolding (`src/`, `configs/`, `tests/`, ci, `examples/`, docker, quickstart, `ml_smoke_test.py`, `01_checkpoint_databricks.py`)
- [ ] notebook text cleanup: lettered caps headers, dashes and arrows, tutorial wording, 05 presentation script cell, 02 debug cell and "next action" cell
- [ ] optional: one shared helper file instead of the 282 line cell copied in 02 to 05
- [ ] checklist rows: eda code by every member, kanban, missing rows (canvas page, pr reviews, peer reviews)

## databricks

- [ ] discard the uncommitted notebook edits in the databricks git folder, then pull (same settings are now in the repo)
- [ ] archive 7 old run folders into `TradingCS483_multisource/_archive/`
- [ ] drop 18 sample tables `multisource_v1_sample_*`, `multisource_fnspid_v2_sample_*` in `dataset.source_data`
- [ ] optional: delete one of the two identical 23 gb fnspid csv copies

## process

- [ ] kanban: cards for pipeline, eda, ml, slides, with assignees
- [ ] pr for `feat/10-stock-run` with a review, then delete this file
- [ ] stale branches: `fix/repo-cleanup`, `feat-db`, local `Khoi-dev`. decide on `khoi-grad-additional`, `dillon-feat`, `feat/eda-sentiment-macro`
- [ ] 4 credit extra analysis, only if someone is 4 credit
