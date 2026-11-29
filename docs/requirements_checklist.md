# requirements checklist

maps each formal requirement in [Proj-Requirements.pdf](../Proj-Requirements.pdf) to where it lives. the status column is for review before submission. once every row is done, drop it.

status: **done**, **needs fixing** (exists but outdated or incomplete), **missing**

| # | requirement | location | status |
| --- | --- | --- | --- |
| 0 | sprint logs (ICA8.2 template) | not in repo | missing |
| 1a | `data_selection.md` (goal, sources, licensing, counts, 5 Vs, preparation, limitations) | [docs/data_selection.md](data_selection.md) | needs fixing: old pilot sources, no real counts, 5 Vs without evidence |
| 1b | canvas page: platform, collaboration, instructor access | [docs/environment_checkpoint.md](environment_checkpoint.md) | needs fixing: `[fill]` placeholders, says classic compute |
| 1b | initial test script and results | `notebooks/01_checkpoint_databricks.py`, `notebooks/ml_smoke_test.py` | done |
| 2 | kanban board with columns and assignees | [GitHub Projects](https://github.com/users/ebrizuela1/projects/2) | needs fixing: current tasks and owners |
| 2 | feature branches and peer reviewed PRs | GitHub pull requests | done |
| 2 | GitHub username mapping | [README team table](../README.md) | done |
| 2 | peer evaluation | Canvas | individual, end of semester |
| 3 | PySpark EDA and cleaning code, every member | `notebooks/02_eda.py`, `notebooks/03_multisource_features.ipynb` | needs fixing: no stats or outliers for the Yahoo, Alpaca, SEC data |
| 3 | summary stats, plots, outlier checks | `EDA.md` | missing |
| 3 | `EDA.md` with Spark DAGs | `EDA.md` | missing |
| 4 | PySpark ML pipeline, split, metrics | `notebooks/02_historical_sources.ipynb` -> `03_multisource_features` -> `04_model_comparison` -> `05_results_and_figures` | done |
| 4 | `ML.md` with visualizations and Spark DAGs | `ML.md` | missing: figures exist in the run `presentation/` folder on Databricks |
| 4 | extra analysis (4 credit students) | daily pilot in `notebooks/01_checkpoint_databricks.py` | only if required |
| 5 | 10 minute presentation: catalog screenshot, problem, features, algorithm, Spark DAG, evaluation, conclusions | slides | missing |
