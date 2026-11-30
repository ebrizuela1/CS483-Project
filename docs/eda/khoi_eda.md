# Filings EDA (SEC 10-K and 10-Q)

Code is [notebooks/eda/eda_filings.py](../../notebooks/eda/eda_filings.py), run on the filings and features tables of `fnspid_sip_10_2019_full` (280 filings, 10 stocks). Main takeaway: filings arrive on a predictable schedule, most 10-K text is cut off at the 200K character cap, and which financial facts are missing depends on the company, not on time. Moves right after a filing are no bigger than on other days.

## 1. Days from period end to filing

| Form | Filings | Median days | Min | Max |
| --- | --- | --- | --- | --- |
| 10-K | 63 | 53 | 27 | 59 |
| 10-Q | 186 | 33 | 24 | 40 |

Annual reports come out about 7 to 8 weeks after the fiscal year ends, quarterly reports about 5 weeks after the quarter. The 31 filings without a reported period end are left out of this table.

![filing delay by form](../figures/eda/filings_lag_box.png)

## 2. Text and tone by form

| Form | Filings | Median words | Truncated | Mean tone |
| --- | --- | --- | --- | --- |
| 10-K | 70 | 26,359 | 98.6% | -0.0001 |
| 10-Q | 210 | 18,910 | 41.9% | -0.0032 |

Almost every 10-K hits the 200K character cap, so report tone and length only describe the first part of the document. Tone is close to 0 for both forms.

## 3. Missing financial facts by stock

| Symbol | Filings | No revenue growth | No profit margin | No liabilities to assets |
| --- | --- | --- | --- | --- |
| CAT | 28 | 0 | 28 | 0 |
| COST | 27 | 0 | 0 | 0 |
| CVX | 29 | 3 | 0 | 0 |
| GS | 28 | 28 | 28 | 0 |
| INTC | 28 | 0 | 0 | 28 |
| KO | 28 | 0 | 0 | 28 |
| MRK | 28 | 0 | 0 | 28 |
| NKE | 28 | 2 | 0 | 28 |
| WMT | 28 | 0 | 0 | 28 |
| XOM | 28 | 3 | 3 | 0 |

Gaps are all or nothing per company, which points to how each company tags its financial facts rather than to missing filings (GS, a bank, has neither revenue growth nor profit margin). This is why liabilities to assets is missing for half of the feature rows. The model fills these with the training median and adds a missing flag.

## 4. Next session move by report age

| Days since filing | Rows | Mean absolute return |
| --- | --- | --- |
| 0 to 1 | 197 | 1.05% |
| 1 to 5 | 501 | 1.05% |
| 5 to 30 | 3,477 | 1.01% |
| 30+ | 8,165 | 1.04% |

The session right after a filing becomes usable moves about as much as any other session, so filing timing alone carries little signal for next day returns.

![absolute return by report age](../figures/eda/filings_age_vs_abs_return.png)
