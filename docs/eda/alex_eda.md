# Feature Table EDA (model inputs and target)

Code is [notebooks/eda/eda_features.py](../../notebooks/eda/eda_features.py), run on the gold table `fnspid_sip_10_2019_full_features` (12,340 rows after dropping the 30 purged boundary rows). Main takeaway: the target is close to pure noise. It barely persists from day to day, the strongest single correlation with it is -0.14, and the share of up days drifts between splits, which is why the always up baseline is hard to beat in 2023.

## 1. Target by split

| Split | Rows | Mean | Std | Up share |
| --- | --- | --- | --- | --- |
| train (2019 to 2020) | 5,040 | 0.015% | 1.54% | 49.6% |
| validation (2021) | 2,510 | 0.012% | 1.18% | 50.8% |
| calibration (2022) | 2,500 | 0.052% | 1.59% | 51.9% |
| test (Jan to Nov 2023) | 2,290 | 0.039% | 1.27% | 51.3% |

The average move is tiny next to its spread (mean about 0.03%, std about 1.3%). Train has slightly more down days than up days, and test has more up days, so a model fit on 2019 to 2020 starts with a small headwind against "always up" (51.3%).

![target return by split](../figures/eda/features_target_by_split.png)

## 2. Up share by stock in the test year

| Symbol | Up share | Mean return |
| --- | --- | --- |
| INTC | 58.5% | 0.30% |
| COST | 55.5% | 0.11% |
| NKE | 54.6% | 0.03% |
| GS | 52.4% | 0.05% |
| WMT | 51.1% | 0.01% |
| CVX | 49.3% | -0.08% |
| MRK | 49.3% | -0.02% |
| XOM | 48.9% | 0.03% |
| CAT | 48.5% | 0.02% |
| KO | 45.0% | -0.07% |

The 2023 test year is uneven across stocks. INTC went up on almost 6 of 10 sessions and KO on fewer than half, so pooled accuracy hides a lot of per stock variation.

## 3. Distribution shift between splits

| Split | volatility_20 | intraday_rv | relative_volume_20 | news_count_1d | report_age_days |
| --- | --- | --- | --- | --- | --- |
| train | 0.0141 | 0.0113 | 0.913 | 3 | 45.3 |
| validation | 0.0142 | 0.0113 | 0.921 | 3 | 45.3 |
| calibration | 0.0179 | 0.0150 | 0.929 | 4 | 45.3 |
| test | 0.0131 | 0.0113 | 0.921 | 5 | 45.2 |

Medians. 2022 (calibration) is the most volatile split, about 27% above train, so the 90% intervals fit on it come out wide, which matches the 95% coverage we saw in test. Median news volume rises from 3 to 5 headlines a day between train and test, so the news features drift upward over time. Report age stays flat because filings are quarterly.

## 4. Does the target persist?

| Symbol | Lag 1 autocorrelation |
| --- | --- |
| CVX | -0.134 |
| GS | -0.073 |
| XOM | -0.069 |
| INTC | -0.063 |
| MRK | -0.027 |
| KO | -0.009 |
| NKE | 0.001 |
| COST | 0.013 |
| WMT | 0.028 |
| CAT | 0.041 |

1,233 pairs per stock. Most values are near 0, so one session move says little about the next. The energy names (CVX, XOM) show a mild reversal, which fits the model leaning on recent return features.

## 5. Feature correlations (train)

| Feature A | Feature B | Corr |
| --- | --- | --- |
| daily_range | intraday_rv | 0.89 |
| news_count_7d | news_log_words | 0.82 |
| return_1 | session_return | 0.75 |
| volatility_20 | intraday_rv | 0.74 |
| news_count_1d | news_count_7d | 0.71 |
| return_1 | benchmark_return_1 | 0.70 |

| Feature | Corr with target |
| --- | --- |
| benchmark_return_1 | -0.144 |
| return_1 | -0.133 |
| session_return | -0.112 |
| intraday_rv | 0.074 |
| return_5 | -0.067 |
| return_20 | -0.067 |

Inside each group the features overlap a lot (range vs minute volatility, 1 day vs 7 day headline counts), so a random forest splits importance between near copies. Across groups the correlations are close to 0, meaning reports and news carry different information from prices, just not information that predicts the target. The strongest signals with the target are all negative recent returns, a small one day reversal, and none of them explain more than about 2% of the variance.

![feature correlation heatmap](../figures/eda/features_corr_heatmap.png)
