# Machine Learning

## Research Question

Do SEC financial reports and FNSPID news headlines improve forecasts of next session open to close returns beyond daily and intraday market data, and does a cost aware long or cash policy built on them beat cash, equal weight, and momentum?

### Additional question (4 credit analysis)

Does adding more data make a better predictive model? An analyst usually narrows a decision to a few relevant signals, so extra inputs may add noise instead of information. The nested variants (market, + reports, + news) and the 3, 10, and 25 stock runs answer this.

## Method

We regress `target_return = close[t+1] / open[t+1] - 1` for each stock and session with a `pyspark.ml` `RandomForestRegressor`, pooled across stocks (ticker is not an input), then turn the forecast into a long or cash signal. Forests handle heavy tailed returns without scaling and give feature importance. Three nested variants (each adds one source to the one before) run on identical rows, so any difference comes from the added source.

| Variant | Features |
| --- | --- |
| market | 14: returns 1, 5, 20 sessions, 20 session volatility, relative volume, session return, daily range, SPY returns 1 and 5, intraday realized volatility, up minute share, last hour volume share, minute coverage, intraday missing flag |
| + reports | + 10: report tone, length, age, revenue growth, profit margin, liabilities to assets, missing flags |
| + news | + 5: headline counts 1 and 7 day, mean tone, negative share, log words |

### Leakage controls

- Features use only data available at the session close.
- Headlines and filings usable from the first session open after their date.
- Chronological splits, rows whose outcome crosses a boundary purged.
- Median imputation fit on training rows only.
- Test period scored once with frozen settings.

### Experimental setup

The main run covers CAT, XOM, WMT, INTC, CVX, KO, COST, MRK, GS, and NKE, with SPY as market context. Each row is one stock on one trading day. The 12,370 rows of the main run are built from 6.6M minute bars, 56.6K headlines (kept from a 15.4M record scan), and 280 filings. The 25 stock run has 30,925 rows from 15.1M minute bars.

| Split | Period | Rows | Use |
| --- | --- | --- | --- |
| train | 2019 to 2020 | 5,040 | fit forests |
| validation | 2021 | 2,510 | pick tree settings (RMSE), pick trade threshold (net growth) |
| calibration | 2022 | 2,500 | 90% empirical residual interval |
| test | Jan to Nov 2023 | 2,290 | final evaluation |

| Setting | Value |
| --- | --- |
| tree grid | `numTrees` 40 / `maxDepth` 4, `numTrees` 80 / `maxDepth` 6 |
| policy | buy at the next open when the forecast beats round trip break even plus 0, 10, or 20 bps, sell at that close, cash always a candidate, at least 30 validation trades |
| portfolio | fixed `1 / N` slots, unused slots in zero interest cash, no shorting, no overnight holding |
| costs | 5 bps per side, assumed |

### Evaluation metrics

| | Metrics | References |
| --- | --- | --- |
| forecast | MAE, RMSE (decimal returns, 0.01 = 100 bps), direction accuracy, interval coverage | predict zero, training mean, always up |
| portfolio | net return, annualized volatility, Sharpe (zero cash rate), max drawdown, trades | cash, equal weight intraday, 5 day momentum (`return_5 > 0`) |

## Results

Run `fnspid_sip_10_2019_full`, experiment `rf_20261130T030515_831d4b`. Result CSVs for every run below are in [examples/](../examples/), one folder per run.

### Forecasts (test, 2,290 rows)

| Model | MAE | RMSE | Direction accuracy | Interval coverage | Policy chosen |
| --- | --- | --- | --- | --- | --- |
| market | 0.00944 | 0.01276 | 0.488 | 0.952 | trade, threshold 0.10% |
| + reports | 0.00944 | 0.01275 | 0.492 | 0.955 | trade, threshold 0.10% |
| + news | 0.00943 | 0.01274 | 0.490 | 0.953 | cash |
| predict zero | 0.00938 | 0.01267 | 0.487 | | |
| training mean | 0.00938 | 0.01267 | 0.513 | | |
| always up | | | 0.513 | | |

![Forecast errors](figures/ml/forecast_errors.png)

### Backtest (test, 229 sessions, after costs)

| Strategy | Gross return | Net return | Sharpe | Max drawdown | Trades |
| --- | --- | --- | --- | --- | --- |
| cash, + news | 0% | 0% | | 0% | 0 |
| + reports | +0.81% | -0.25% | -0.12 | -2.3% | 105 |
| market | +0.33% | -1.01% | -0.55 | -2.7% | 134 |
| 5 day momentum | +0.28% | -11.0% | -2.03 | -13.9% | 1,198 |
| equal weight intraday | +8.69% | -13.6% | -1.45 | -19.4% | 2,290 |

![Test portfolios](figures/ml/test_portfolios.png)

### Feature importance (full model)

The top features are SPY 1 session return, intraday realized volatility, 1 session return, 20 session volatility, and session return. Best report feature is report age (7th), best news feature is log words (14th).

![Feature importance](figures/ml/feature_importance.png)

### 3, 10, and 25 stocks, and a second test year

Same code, splits, grid, and costs. Only the stock list or the dates change.

| | 3 stocks | 10 stocks | 25 stocks | 10 stocks, test 2022 |
| --- | --- | --- | --- | --- |
| run | `fnspid_sip_cat_xom_wmt_2019_full` | `fnspid_sip_10_2019_full` | `fnspid_sip_25_2019b_full` | `fnspid_sip_10_2022test_full` |
| test period | Jan to Nov 2023 | Jan to Nov 2023 | Jan to Nov 2023 | 2022 |
| test rows | 687 | 2,290 | 5,725 | 2,500 |
| direction accuracy, market / + reports / + news | 0.483 / 0.515 / 0.498 | 0.488 / 0.492 / 0.490 | 0.497 / 0.500 / 0.495 | 0.508 / 0.498 / 0.501 |
| always up | 0.495 | 0.513 | 0.513 | 0.519 |
| direction accuracy standard error | 0.019 | 0.010 | 0.007 | 0.010 |
| net return, market / + reports / + news | 0% / +2.44% / 0% | -1.01% / -0.25% / 0% | +1.10% / -0.48% / +1.02% | +1.49% / -2.93% / +2.97% |
| equal weight / momentum net | -17.4% / -14.3% | -13.6% / -11.0% | -12.0% / -8.0% | -12.6% / +2.3% |

The 3 stocks are CAT, XOM, and WMT. The 25 stocks are the 10 above plus T, AMD, WFC, GILD, V, OXY, ABBV, PEP, ORCL, UPS, NEE, CMCSA, ADBE, NEM, FDX. The 2022 run trains on 2019, validates on 2020, and calibrates on 2021.

Only the 3 stock run has a model above always up (+ reports, 0.515, on 687 rows). It does not repeat with more stocks or in 2022. The 25 stock profits come from 31 (market) and 47 (+ news) trades in the year.

![Forecast errors, 3 stocks](figures/ml/forecast_errors_3.png)

![Test portfolios, 3 stocks](figures/ml/test_portfolios_3.png)

## Findings

- No model forecasts better than predicting zero or beats always up on direction (0.492 at best vs 0.513, about 2 standard errors below).
- News and filings add no reliable signal over market data.
- Market features (SPY return, minute bar volatility, recent returns) carry the most information.
- The 3 stock reports result does not repeat with 10 or 25 stocks or in 2022.
- The cost aware policy trades rarely or stays in cash, losing at most 1.0% while equal weight and momentum lose 11 to 14%.
- Costs decide the outcome. Equal weight earns +8.7% gross and -13.6% net.

## Spark Execution

- Features, imputation, forest training, and backtest run as Spark jobs on Databricks serverless.
- Pipeline as a Databricks job (`MAIN_DAG`), one serverless notebook task per stage.

![Pipeline job DAG](figures/dag/dag_pipeline_job.png)

- Spark execution DAG from `04_model_comparison` (query profile, serverless has no Spark UI). It scans the feature table and the + news test predictions, unions them, shuffles on symbol and date, aggregates, and filters, which checks that every test prediction lines up with its feature row.

![Spark query profile](figures/dag/spark_process.png)

- Spark execution DAG over the full FNSPID news table: three parallel scans of all 28.61M rows, grouping aggregates, shuffles that move rows between workers by key, and two joins. The scans take 89.5% of the time.

![Spark query profile, full news scan](figures/dag/dag_news_scan.png)

## Limitations

- At most 25 stocks and two test years, no formal significance test.
- Word list tone scores are 0 for most headlines.
- Assumed costs, bar based fills, uncalibrated intervals for dependent returns.
- Universe limited by FNSPID coverage, biased toward large companies.

## Reproduce

Run steps in [run.md](run.md). Notebooks `02_historical_sources` -> `03_multisource_features` -> `04_model_comparison` -> `05_results_and_figures`.

## Additional analysis and future work

More data did not help. Adding reports and news left forecast error unchanged, and the 3 stock gain did not repeat at 10 or 25 stocks. The main untested option is a finance trained language model (FinBERT) in place of the word list.
