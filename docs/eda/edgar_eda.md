# News EDA (FNSPID headlines)

Code is [notebooks/eda/eda_news.py](../../notebooks/eda/eda_news.py), run on the news and features tables of `fnspid_sip_10_2019_full`.

We looked at 56,594 headlines across our 10 stocks. Main takeaway: the number of headlines seems to matter (more news
before a session means a bigger move), but the word list tone is almost always 0 so it doesn't tell us much. Neither
one helps with predicting up vs down.

## 1. When news comes out

| Weekday | Headlines | Share |
|---|---|---|
| Mon | 9,952 | 17.6% |
| Tue | 10,924 | 19.3% |
| Wed | 10,676 | 18.9% |
| Thu | 10,906 | 19.3% |
| Fri | 10,138 | 17.9% |
| Sat | 1,793 | 3.2% |
| Sun | 2,205 | 3.9% |

Most headlines (93%) come out on weekdays, pretty evenly. About 7% are on weekends, and since there's no trading
then they get pushed to Monday's open. So Monday's news features can include up to 3 days of headlines, something
to keep in mind.

![headlines by weekday](../figures/eda/news_weekday.png)

## 2. Headlines per stock

| Symbol | Headlines | Days with news | Headlines per news day | Median words |
|---|---|---|---|---|
| INTC | 8,915 | 1,572 | 5.7 | 9 |
| WMT | 8,540 | 1,646 | 5.2 | 9 |
| XOM | 7,128 | 1,422 | 5.0 | 10 |
| CVX | 6,474 | 1,464 | 4.4 | 10 |
| GS | 6,149 | 1,384 | 4.4 | 10 |
| MRK | 4,553 | 1,349 | 3.4 | 10 |
| KO | 4,391 | 1,412 | 3.1 | 9 |
| NKE | 3,802 | 1,341 | 2.8 | 9 |
| COST | 3,752 | 1,339 | 2.8 | 9 |
| CAT | 2,890 | 1,060 | 2.7 | 9 |

- Coverage isn't even. INTC has about 3x as many headlines as CAT, so comparing raw counts between stocks
  isn't really fair. Normalizing per stock could help.
- Every stock still has news on 1,000+ days, so none of them are missing news.
- Headlines are short, around 9-10 words.

## 3. Tone

| Symbol | Nonzero tone | Mean tone | Negative | Negative (of nonzero) |
|---|---|---|---|---|
| CAT | 7.2% | 0.0056 | 1.2% | 17% |
| COST | 7.1% | 0.0057 | 1.0% | 14% |
| CVX | 5.7% | 0.0038 | 1.1% | 19% |
| GS | 6.7% | 0.0036 | 1.6% | 24% |
| INTC | 5.0% | 0.0030 | 1.2% | 23% |
| KO | 5.8% | 0.0051 | 0.6% | 10% |
| MRK | 5.1% | 0.0025 | 1.5% | 29% |
| NKE | 6.5% | 0.0051 | 1.2% | 18% |
| WMT | 6.5% | 0.0045 | 1.2% | 19% |
| XOM | 6.6% | 0.0041 | 1.3% | 20% |

- 93-95% of headlines don't have any word from our list, so they just get a tone of 0. So really most of the tone
  column is "no info" and not "neutral".
- When a headline does get scored it's usually positive, which is why the mean tone is slightly positive for
  every stock.
- GS and MRK had the most negative headlines, KO the least.
- With headlines this short the word list doesn't pick up much. Something like FinBERT on the headline text would
  probably work better.

![headline tone histogram](../figures/eda/news_tone_hist.png)

## 4. Does more news mean bigger moves?

We grouped stock-sessions by how many headlines came out the day before (`news_count_1d`, which is already lagged
so no lookahead) and dropped the purged boundary rows. 12,340 rows total.

| Headlines day before | Rows | Mean abs return next session | Up share |
|---|---|---|---|
| 0 | 1,049 | 0.94% | 53.6% |
| 1-2 | 3,432 | 0.97% | 51.2% |
| 3-5 | 4,258 | 1.03% | 50.3% |
| 6-10 | 2,688 | 1.09% | 49.4% |
| 11+ | 913 | 1.16% | 49.9% |

- The average move goes up with the number of headlines, 0.94% with no news vs 1.16% with 11+ (about 24% bigger).
- Up share stays around 50% no matter the bucket, so news count tells us how much a stock might move but not which
  direction.
- Only about 8.5% of sessions had zero headlines the day before.
- We didn't control for stock or year here, so part of this could just be busier stocks or volatile periods like
  2020. Splitting it by stock or year would be a good next check.
- This makes news count seem more useful for predicting volatility than for predicting direction.

![absolute return by headline count](../figures/eda/news_count_vs_abs_return.png)
