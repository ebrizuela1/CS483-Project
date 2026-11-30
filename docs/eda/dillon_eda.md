# Minute Bar EDA (Alpaca)

Code is [notebooks/eda/eda_minutes.py](../../notebooks/eda/eda_minutes.py), run on the minutes table of `fnspid_sip_10_2019_full` (6.6M bars, 10 stocks plus SPY, regular session 9:30 to 16:00 only). Main takeaway: trading is U shaped, with the most volume and the biggest moves at the open and close, and volatility clusters in time (March 2020 is far above everything else). This is what the intraday features (`intraday_rv`, `last_hour_volume_share`) summarize for the model.

## 1. Intraday profile

| Part of session | Share of volume | Mean absolute 1 minute return |
| --- | --- | --- |
| first 30 min | 15.1% | 9.7 bps |
| middle 330 min | 67.1% | 4.0 bps |
| last 30 min | 18.4% | 4.6 bps |

The first and last half hour are 15% of the session but carry a third of the volume. One minute moves at the open are more than twice the midday size, because overnight news gets priced in during the first minutes. The model target starts at the open, so this noisy first stretch is part of every return we try to predict.

![intraday volume and return profile](../figures/eda/minutes_intraday_profile.png)

## 2. Daily realized volatility by stock

| Symbol | Median | Mean | Max |
| --- | --- | --- | --- |
| INTC | 1.48% | 1.62% | 9.84% |
| XOM | 1.37% | 1.53% | 8.40% |
| CAT | 1.32% | 1.47% | 7.62% |
| CVX | 1.27% | 1.45% | 9.63% |
| GS | 1.25% | 1.40% | 8.01% |
| NKE | 1.20% | 1.37% | 8.23% |
| MRK | 1.06% | 1.18% | 8.70% |
| COST | 0.96% | 1.10% | 6.36% |
| WMT | 0.93% | 1.07% | 7.16% |
| KO | 0.87% | 1.01% | 7.19% |
| SPY | 0.66% | 0.80% | 5.42% |

Realized volatility is the square root of the summed squared 1 minute log returns in a session, the same quantity as the `intraday_rv` feature. Single stocks run 1.3 to 2.2 times as volatile as SPY. Mean is above median for every stock, so the distribution has a long right tail of very volatile days.

## 3. Volatility over time

| Month | Mean daily realized volatility |
| --- | --- |
| Mar 2020 | 4.62% |
| Apr 2020 | 2.32% |
| May 2022 | 1.84% |
| Jun 2022 | 1.62% |
| Oct 2022 | 1.61% |

The COVID crash month is twice as volatile as the next highest month. The other top months are all in 2022, the calibration year, which is why the calibration intervals come out wide.

![monthly realized volatility](../figures/eda/minutes_monthly_rv.png)
