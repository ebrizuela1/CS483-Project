# Machine Learning

Team Profitable, Requirement 4. Universe CAT, XOM, WMT, INTC, CVX, KO, COST, MRK, GS, NKE, with SPY as market context.

## Research Question

Do SEC financial reports and FNSPID news headlines improve forecasts of next session open to close returns beyond daily and intraday market data, and does a cost aware long or cash policy built on them beat cash, equal weight, and momentum?

**Additional question:** Does introducing more data result in a better predictive model? This question is crucial because basing off how human think of analyzing financial data, we only need to focus at some specific, relevant information to make decision.

## Method

- **Task.** Regression of `target_return = close[t+1] / open[t+1] - 1` per stock per session, then a long or cash signal.
- **Model.** `pyspark.ml` `RandomForestRegressor`, pooled across stocks, ticker not an input.
- **Why random forests.** Nonlinear, robust to outliers and heavy tails, no scaling needed, feature importance for interpretation.
- **Ablation.** Three variants on identical rows, isolating each source.

| Variant   | Features                                                                                                                                                                                                                               |
| --------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| market    | 14: returns 1, 5, 20 sessions, 20 session volatility, relative volume, session return, daily range, SPY returns 1 and 5, intraday realized volatility, up minute share, last hour volume share, minute coverage, intraday missing flag |
| + reports | + 10: report tone, length, age, revenue growth, profit margin, liabilities to assets, missing flags                                                                                                                                    |
| + news    | + 5: headline counts 1 and 7 day, mean tone, negative share, log words                                                                                                                                                                 |

### Leakage controls

- Features use only data available at the session close.
- Headlines and filings usable from the first session open after their date.
- Chronological splits, rows whose outcome crosses a boundary purged.
- Median imputation fit on training rows only.
- Test period scored once with frozen settings.

### Experimental setup

| Split       | Period          | Rows  | Use                                                          |
| ----------- | --------------- | ----- | ------------------------------------------------------------ |
| train       | 2019 to 2020    | 5,040 | fit forests                                                  |
| validation  | 2021            | 2,510 | pick tree settings (RMSE), pick trade threshold (net growth) |
| calibration | 2022            | 2,500 | 90% empirical residual interval                              |
| test        | Jan to Nov 2023 | 2,290 | final evaluation                                             |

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

Run `fnspid_sip_10_2019_full`, experiment `rf_20261130T030515_831d4b` for 10 stocks.

### Forecasts (test, 2,290 rows)

| Model            | MAE     | RMSE    | Direction accuracy | Interval coverage | Policy chosen          |
| ---------------- | ------- | ------- | ------------------ | ----------------- | ---------------------- |
| market           | 0.00944 | 0.01276 | 0.488              | 0.952             | trade, threshold 0.10% |
| + reports        | 0.00944 | 0.01275 | 0.492              | 0.955             | trade, threshold 0.10% |
| + reports + news | 0.00943 | 0.01274 | 0.490              | 0.953             | cash                   |
| predict zero     | 0.00938 | 0.01267 | 0.487              |                   |                        |
| training mean    | 0.00938 | 0.01267 | 0.513              |                   |                        |
| always up        |         |         | 0.513              |                   |                        |

![Forecast errors](figures/ml/forecast_errors.png)

### Backtest (test, 229 sessions, after costs)

| Strategy              | Gross return | Net return | Sharpe | Max drawdown | Trades |
| --------------------- | ------------ | ---------- | ------ | ------------ | ------ |
| cash, + news          | 0%           | 0%         |        | 0%           | 0      |
| + reports             | +0.81%       | -0.25%     | -0.12  | -2.3%        | 105    |
| market                | +0.33%       | -1.01%     | -0.55  | -2.7%        | 134    |
| 5 day momentum        | +0.28%       | -11.0%     | -2.03  | -13.9%       | 1,198  |
| equal weight intraday | +8.69%       | -13.6%     | -1.45  | -19.4%       | 2,290  |

![Test portfolios](figures/ml/test_portfolios.png)

### Feature importance (full model)

Top features: SPY 1 session return, intraday realized volatility, 1 session return, 20 session volatility, session return. Best report feature is report age (7th), best news feature is log words (14th).

![Feature importance](figures/ml/feature_importance.png)

Run `fnspid_sip_cat_xom_wmt_2019_full`, experiment `rf_20261126T223510_f1dd9b` for 3 stocks.

### Forecasts (test, 687 rows)

![Forecast errors 3 stocks](figures/ml/forecast_errors_3.png)

![Test portfolios 3 stocks](figures/ml/test_portfolios_3.png)

### 3 stocks vs 10 stocks

Same code, dates, splits, grid, and costs. The 3 stock run is `fnspid_sip_cat_xom_wmt_2019_full` (CAT, XOM, WMT), experiment `rf_20261126T223510_f1dd9b`.

|                                                 | 3 stocks                        | 10 stocks             |
| ----------------------------------------------- | ------------------------------- | --------------------- |
| feature rows                                    | 3,711                           | 12,370                |
| test rows                                       | 687                             | 2,290                 |
| direction accuracy, market / + reports / + news | 0.483 / 0.515 / 0.498           | 0.488 / 0.492 / 0.490 |
| always up                                       | 0.495                           | 0.513                 |
| direction accuracy standard error               | 0.019                           | 0.010                 |
| + reports net return                            | +2.44% (54 trades, Sharpe 0.71) | -0.25% (105 trades)   |
| best strategy                                   | + reports, +2.44%               | cash, 0%              |
| equal weight / momentum net                     | -17.4% / -14.3%                 | -13.6% / -11.0%       |

The + reports gain on 3 stocks did not survive a test set 3.3 times larger.

## Findings

- No model forecasts better than predicting zero or beats always up on direction (0.492 at best vs 0.513, about 2 standard errors below).
- News and filings add no reliable signal over market data.
- Market features carry the most information: SPY return, minute bar volatility, recent returns.
- The 3 stock reports result was small sample noise.
- The cost aware policy trades rarely or stays in cash, losing at most 1.0% while equal weight and momentum lose 11 to 14%.
- Costs decide the outcome. Equal weight earns +8.7% gross and -13.6% net.

## Spark Execution

- Features, imputation, forest training, and backtest run as Spark jobs on Databricks serverless.
- DAG screenshot: [pending, query profile of `03_multisource_features` and `04_model_comparison`]

## Limitations

- 10 stocks, 2,290 test rows, one test period, no formal significance test.
- Word list tone scores are 0 for most headlines.
- Assumed costs, bar based fills, uncalibrated intervals for dependent returns.
- Universe limited by FNSPID coverage, biased toward large companies.

## Reproduce

Run steps in [run.md](run.md). Notebooks `02_historical_sources` -> `03_multisource_features` -> `04_model_comparison` -> `05_results_and_figures`.

## **Additional finding/analysis and future work:**

Introducing additional modality/data to a model might be detrimental as unrelated information might confuse the model. Additional work might be on how to determine which stock tickers should be trained together and how should we filter relevant information to feed into the model.

This will require more advanced techniques.

1. We need to come up with a model that mapped all collected information into a vector space in d-dimensional space.
2. Then, we need to use attention to query which piece of information is relevant to the training.
3. Another factor to consider is the order of feeding data into the model. We need to think carefully on the order data. We can try chronological order.
4. A more advanced model need to me implemented, maybe using Transformers or fine-tuning on it similar to how FinBERT was trained.

Given the proposed pipeline, we might need GPU/distributed computing to accomplish this. Google Colab offer free GPU computation for student, so it is a good start.
