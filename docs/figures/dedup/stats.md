# headline dedup (minhash lsh), run `fnspid_sip_10_2019_full`
- headlines: 56,594, used: 56,588, skipped (< 3 tokens): 6
- minhash lsh: 5 tables, 1,066,853 candidate pairs at distance <= 0.7, 181.0 s
- brute force would compare 1,601,072,578 pairs

### pairs by threshold

| max_distance | pairs | headlines_in_a_pair | share_of_headlines |
| --- | --- | --- | --- |
| 0.3 | 52109 | 21020 | 0.3715 |
| 0.5 | 280289 | 28773 | 0.5085 |
| 0.7 | 1066853 | 37919 | 0.6701 |

- recall check on CAT: 2,890 headlines, 4,174,605 brute force pairs

### recall vs brute force (CAT)

| tables | max_distance | true_pairs | found | recall | seconds |
| --- | --- | --- | --- | --- | --- |
| 1 | 0.3 | 1914 | 1874 | 0.9791 | 5.115 |
| 1 | 0.5 | 3791 | 3394 | 0.8953 | 5.115 |
| 1 | 0.7 | 12181 | 7561 | 0.6207 | 5.115 |
| 2 | 0.3 | 1914 | 1904 | 0.9948 | 5.515 |
| 2 | 0.5 | 3791 | 3628 | 0.957 | 5.515 |
| 2 | 0.7 | 12181 | 8488 | 0.6968 | 5.515 |
| 5 | 0.3 | 1914 | 1914 | 1 | 6.297 |
| 5 | 0.5 | 3791 | 3778 | 0.9966 | 6.297 |
| 5 | 0.7 | 12181 | 9577 | 0.7862 | 6.297 |
| 10 | 0.3 | 1914 | 1914 | 1 | 7.646 |
| 10 | 0.5 | 3791 | 3791 | 1 | 7.646 |
| 10 | 0.7 | 12181 | 9971 | 0.8186 | 7.646 |

- wrote 105 pairs to labeling_sample.csv for hand labeling
- graph: 56,588 nodes, 280,289 edges at distance <= 0.5; connected components converged in 25 rounds, 45.5 s
- distance <= 0.5: 6,797 clusters with 2+ headlines, largest 1747

### most connected headlines (degree centrality)

| degree | publication_date | headline |
| --- | --- | --- |
| 448 | 2023-03-14 | Guru Fundamental Report for XOM |
| 448 | 2023-03-16 | Guru Fundamental Report for XOM |
| 448 | 2023-03-21 | Guru Fundamental Report for XOM |
| 448 | 2023-03-24 | Guru Fundamental Report for XOM |
| 448 | 2023-04-11 | Guru Fundamental Report for XOM |
| 448 | 2023-04-13 | Guru Fundamental Report for XOM |
| 448 | 2023-05-04 | Guru Fundamental Report for XOM |
| 448 | 2023-05-08 | Guru Fundamental Report for XOM |
| 448 | 2023-05-12 | Guru Fundamental Report for XOM |
| 448 | 2023-05-16 | Guru Fundamental Report for XOM |


### largest clusters (representative headline)

| count | publication_date | headline |
| --- | --- | --- |
| 1747 | 2018-12-24 | 3 Driverless Car Stocks to Watch in January |
| 1111 | 2018-12-24 | Dow Movers: NKE, WMT |
| 607 | 2023-01-11 | Validea Daily Guru Fundamental Report for NKE - 1/11/2023 |
| 364 | 2018-12-27 | Intel (INTC) Gains But Lags Market: What You Should Know |
| 358 | 2018-12-26 | Energy Sector Update for 12/26/2018: XOM, RDS.A, CVX, COP, SLB, OXY |
| 287 | 2019-01-25 | Better Buy: Costco vs. Amazon.com |
| 274 | 2018-12-26 | Stock Market News For Dec 26, 2018 |
| 260 | 2018-12-24 | Consumer Sector Update for 12/24/2018: TSLA, HRL, YGYI, WMT, MCD, DIS, CVS, KO |
| 222 | 2023-06-13 | INTC Quantitative Stock Analysis - Benjamin Graham |
| 209 | 2019-02-03 | Is Intel A Long Term Buy? |


### duplicates per ticker

| symbol | headlines | after_exact | after_near | exact_dup_share | near_dup_share |
| --- | --- | --- | --- | --- | --- |
| CAT | 2890 | 2561 | 1946 | 0.1138 | 0.3266 |
| COST | 3751 | 3322 | 2508 | 0.1144 | 0.3314 |
| CVX | 6474 | 5747 | 4285 | 0.1123 | 0.3381 |
| GS | 6149 | 5568 | 4624 | 0.09449 | 0.248 |
| INTC | 8910 | 8164 | 6713 | 0.08373 | 0.2466 |
| KO | 4391 | 3923 | 3039 | 0.1066 | 0.3079 |
| MRK | 4553 | 4153 | 3335 | 0.08785 | 0.2675 |
| NKE | 3802 | 3409 | 2544 | 0.1034 | 0.3309 |
| WMT | 8540 | 7792 | 6360 | 0.08759 | 0.2553 |
| XOM | 7128 | 6345 | 5112 | 0.1098 | 0.2828 |


### daily headline count per ticker, before vs after

| ticker_days_with_news | mean_before | mean_after | max_before | max_after | share_of_days_changed | corr_before_after |
| --- | --- | --- | --- | --- | --- | --- |
| 13989 | 4.045 | 3.838 | 58 | 54 | 0.14 | 0.9903 |

