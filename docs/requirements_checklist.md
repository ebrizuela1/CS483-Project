# requirements checklist

maps each formal requirement in [Proj-Requirements.pdf](../Proj-Requirements.pdf) to where it lives. the status column is for review before submission. once every row is done, drop it.

status: **done**, **needs fixing** (exists but outdated or incomplete), **missing**

| # | requirement | location | status |
| --- | --- | --- | --- |
| 1a | `data_selection.md` (goal, sources, licensing, counts, 5 Vs, preparation, limitations) | [docs/data_selection.md](data_selection.md) | needs fixing: old pilot sources, no real counts, 5 Vs without evidence |
| 2 | kanban board with columns and assignees | [GitHub Projects](https://github.com/users/ebrizuela1/projects/2) | done |
| 2 | GitHub username mapping | [README team table](../README.md) | done |
| 3 | PySpark EDA and cleaning code, every member | `notebooks/03b_pipeline_eda.py` (pipeline data), `notebooks/02_eda_fnspid_full.py` (full FNSPID), cleaning in `notebooks/03_multisource_features.ipynb` | done (ran on Databricks) |
| 3 | summary stats, plots, outlier checks | `EDA.md` | missing |
| 3 | `EDA.md` with Spark DAGs | `EDA.md` | missing |
| 4 | PySpark ML pipeline, split, metrics | `notebooks/02_historical_sources.ipynb` -> `03_multisource_features` -> `04_model_comparison` -> `05_results_and_figures` | done |
| 4 | `ML.md` with visualizations and Spark DAGs | [ML.md](../ML.md) | needs fixing: 3 stock results until the 10 stock run finishes, figures not yet in `docs/figures/ml/`, DAG screenshot pending |
| 4 | extra analysis (4 credit students) | daily pilot in `notebooks/01_checkpoint_databricks.py` | only if required |
| 5 | 10 minute presentation: catalog screenshot, problem, features, algorithm, Spark DAG, evaluation, conclusions | [slides](https://docs.google.com/presentation/d/1v5hyYOW644yzTqXENOxu_sVrPE7YvJ4yd65lmn_Wq5Q/edit) | in progress |
