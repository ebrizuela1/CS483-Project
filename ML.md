# Machine Learning

Team Profitable, Requirement 4. Results below are from run `fnspid_sip_cat_xom_wmt_2019_full`, experiment `rf_20261126T223510_f1dd9b` (CAT, XOM, WMT). The 10 stock run `fnspid_sip_10_2019_full` replaces them when complete.

## Research Question

Do SEC financial reports and FNSPID news headlines improve forecasts of next session open to close returns beyond daily and intraday market data, and does a cost aware long or cash policy built on them beat cash, equal weight, and momentum?

## Method

- **Task.** Regression of `target_return = close[t+1] / open[t+1] - 1` per stock per session, then a long or cash signal.
- **Model.** `pyspark.ml` `RandomForestRegressor`, pooled across stocks, ticker not an input.
- **Why random forests.** Nonlinear, robust to outliers and heavy tails, no scaling needed, feature importance for interpretation.
- **Ablation.** Three variants on identical rows, isolating each source.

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

| Split | Period | Rows | Use |
| --- | --- | --- | --- |
| train | 2019 to 2020 | 1,512 | fit forests |
| validation | 2021 | 753 | pick tree settings (RMSE), pick trade threshold (net growth) |
| calibration | 2022 | 750 | 90% empirical residual interval |
| test | Jan to Nov 2023 | 687 | final evaluation |

- **Tree grid.** `numTrees` 40 / `maxDepth` 4, and `numTrees` 80 / `maxDepth` 6.
- **Policy.** Buy a stock at the next open when predicted return exceeds the round trip break even plus a buffer (0, 10, or 20 bps), sell at that close. Cash is always a candidate. At least 30 validation trades required.
- **Portfolio.** Fixed `1 / N` capital slots, unused slots in zero interest cash, no shorting, no overnight holding.
- **Costs.** 5 bps per side, assumed.

### Evaluation metrics

- **Forecast.** MAE, RMSE (decimal returns, 0.01 = 100 bps), direction accuracy, test interval coverage.
- **References.** Predict zero, training mean, always up.
- **Portfolio.** Net return, annualized volatility, Sharpe (zero cash rate), max drawdown, trades.
- **Portfolio references.** Cash, equal weight intraday, 5 day momentum (`return_5 > 0`).

## Results

### Forecasts (test, 687 rows)

| Model | MAE | RMSE | Direction accuracy | Interval coverage | Policy chosen |
| --- | --- | --- | --- | --- | --- |
| market | 0.00921 | 0.01219 | 0.483 | 0.962 | cash |
| + reports | 0.00919 | 0.01213 | 0.515 | 0.962 | trade, threshold 0.10% |
| + reports + news | 0.00922 | 0.01225 | 0.498 | 0.964 | cash |
| always up | | | 0.495 | | |

Predict zero and training mean score the same MAE and RMSE as all three models.

![Forecast errors](docs/figures/ml/forecast_errors.png)

### Backtest (test, 229 sessions, after costs)

| Strategy | Net return | Sharpe | Max drawdown | Trades |
| --- | --- | --- | --- | --- |
| + reports | +2.44% | 0.71 | -2.5% | 54 |
| market, + news | 0% (cash) | | 0% | 0 |
| equal weight intraday | -17.4% | -1.47 | -20.2% | 687 |
| 5 day momentum | -14.3% | | -16.3% | |

![Test portfolios](docs/figures/ml/test_portfolios.png)

### Feature importance (full model)

Top features: intraday realized volatility, SPY 1 session return, session return, 20 session volatility, 1 day headline count. No report feature in the top 12.

![Feature importance](docs/figures/ml/feature_importance.png)

## Findings

- No model forecasts better than predicting zero. Direction accuracy differences sit within one standard error (about 0.019).
- News and filings add no reliable signal over market data.
- Minute bar volatility carries the most information.
- The cost aware policy mostly stays in cash and avoids the losses of simple strategies. The reports model gain rests on 54 trades, so it is suggestive only.

## Spark Execution

- Features, imputation, forest training, and backtest run as Spark jobs on Databricks serverless.
- DAG screenshot: [pending, query profile of `03_multisource_features` and `04_model_comparison`]

## Limitations

- 3 stocks, 687 test rows, one test period, no significance test.
- Word list tone scores are 0 for most headlines.
- Assumed costs, bar based fills, uncalibrated intervals for dependent returns.
- Universe limited by FNSPID coverage, biased toward large companies.

## Reproduce

Run steps in [docs/run.md](docs/run.md). Notebooks `02_historical_sources` -> `03_multisource_features` -> `04_model_comparison` -> `05_results_and_figures`.
