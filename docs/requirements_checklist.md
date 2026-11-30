# requirements checklist

lists where project requirements are in the repo

| # | requirement | location |
| --- | --- | --- |
| 1 | data selection (goal, sources, licensing, counts, schema, 5 Vs, preparation, limitations) | [docs/data_selection.md](data_selection.md) |
| 2 | kanban board with columns | [GitHub Projects](https://github.com/users/ebrizuela1/projects/2) |
| 2 | sprint log, stand-ups, retrospectives | [docs/agile_workflow.md](agile_workflow.md) |
| 2 | GitHub username mapping | [README team table](../README.md) |
| 3 | PySpark EDA and cleaning code, every member | [notebooks/eda/](../notebooks/eda/) (one notebook per member), [notebooks/03b_pipeline_eda.py](../notebooks/03b_pipeline_eda.py) (pipeline tables), [notebooks/02_eda_fnspid_full.py](../notebooks/02_eda_fnspid_full.py) (full FNSPID), cleaning in [notebooks/03_multisource_features.ipynb](../notebooks/03_multisource_features.ipynb) |
| 3 | summary statistics, plots, outlier checks | [docs/EDA.md](EDA.md), per member in [docs/eda/](eda/) |
| 3 | EDA report with Spark DAGs | [docs/EDA.md](EDA.md#spark-execution) |
| 4 | PySpark ML pipeline, data split, metrics | [notebooks/02_historical_sources.ipynb](../notebooks/02_historical_sources.ipynb) -> [03_multisource_features](../notebooks/03_multisource_features.ipynb) -> [04_model_comparison](../notebooks/04_model_comparison.ipynb) -> [05_results_and_figures](../notebooks/05_results_and_figures.ipynb) |
| 4 | ML report with visualizations and Spark DAGs | [docs/ML.md](ML.md) |
| 4 | extra analysis (4 credit) | [docs/ML.md, additional question and future work](ML.md#additional-analysis-and-future-work) |
| 5 | 10 minute presentation | [slides](https://docs.google.com/presentation/d/1v5hyYOW644yzTqXENOxu_sVrPE7YvJ4yd65lmn_Wq5Q/edit) |
