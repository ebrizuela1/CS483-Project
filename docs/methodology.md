> **November 15 update:** News summaries and SEC filing-text collection and time-aware text features are now implemented. See [news/report extension](news_reports.md). This update supersedes earlier statements that text is future work. Historical coverage and live text collection remain unverified.

# Prediction and evaluation methodology

## Timing and target

For stock `s` and completed session `t`, features `x[s,t]` use only observations at or before that
session's close. Let `next(t)` be the next XNYS trading session. The regression target is

```text
y[s,t] = close[s,next(t)] / open[s,next(t)] - 1
```

The classification label is `1` if this gross return is positive, otherwise `0`.
The signal is produced after `t` closes; simulated execution is at the next session's opening price,
with liquidation at its closing price. There is time between the signal and entry. No position is
assumed to trade at the close that was just used to construct its features.

Next-session outcomes are joined by calendar date. A missing tomorrow is not replaced by a later
observed day. Default strict mode aborts an experiment if an eligible row has a missing outcome.
Invalid current-session features receive no position; unavailable future outcomes are not interpreted
as zero investment returns. If strict mode is disabled, exclusions remain a material selection-bias risk.

For daily Yahoo bars, adjusted daily OHLC provide the execution proxy. For Alpaca minutes, the first
regular-minute open and last regular-minute close are proxies. IEX does not reproduce primary-exchange
opening/closing auction prices. These are research assumptions, not a broker fill simulation.

## Features and models

- Past 1/5/20/60-session returns and price-to-moving-average gaps.
- Rolling 20-session return volatility, relative volume, daily range, and same-session return.
- Simple rolling-average RSI over 14 observations; this is not Wilder-smoothed RSI.
- A 20-session least-squares log-price slope and its R², giving a causal linear trend descriptor.
  This is not an error-bounded piecewise-linear approximation or the earlier PLA optimization method.
- SPY returns/volatility aligned on the same completed session as market context.
- With minute input: within-session realized volatility, positive-minute fraction, last-hour volume
  share, and observed/expected minute coverage.

The Spark models pool stock rows and use scale-free features; ticker identity is not an input.
A random forest regressor estimates return, and a random forest classifier estimates an up-class vote
score. Tree ensembles need no fitted scaling. Missing/nonfinite model inputs are excluded and counted.
Exactly the feature columns in `features.py` enter the assembler: target prices, future returns,
future timestamps, and labels never enter it.

We require the lag-60 observation to be exactly 60 calendar sessions earlier. Because sessions are
unique and ordered, this implies 61 consecutive valid sessions for a feature row. The benchmark must
also supply the required features. Sparse histories reduce opportunities and must be reported.

## Chronological partitions

| Partition | Daily pilot signal dates | Purpose |
| --- | --- | --- |
| Training | 2018 through 2022, after warm-up | Fit both forests and constant-mean baseline. |
| Validation | 2023 | Select signal thresholds using returns after costs. |
| Calibration | 2024 | Estimate an absolute-residual interval radius for the fixed regressor. |
| Test | 2025 | Report held-out forecast and portfolio results. |

All split endpoints are exclusive. Rows whose next-session outcomes cross their partition's end are
purged. Models are **not refitted** after using validation or calibration, which keeps the test evaluation
consistent with the model that produced those predictions. Do not tune hyperparameters after seeing test
results and continue calling the same test period untouched.

`walk-forward` repeats this procedure with the explicit expanding cutoffs in `configs/walk_forward.json`.
Each fold gets separate model, policy, calibration, and report files; test periods must not overlap.
This is repeated historical evaluation, not a rolling online retraining service.

## Policy and transaction costs

Each non-benchmark symbol has a fixed portfolio slot of `1/N`, where `N` is the configured stock count.
The policy buys a slot if both its classifier score and predicted gross return exceed selected thresholds.
Unselected or feature-ineligible slots remain cash. There is no leverage or short selling.

With `c = cost_bps_per_side / 10000`, a purchased slot earns

```text
r_net = (1 + y) * (1 - c) / (1 + c) - 1
```

This models buying fewer shares because of entry cost and charging exit cost on the sale value.
Cost combines assumed spread, slippage, and commissions; default `c=0.001` is 10 bps per side,
not an empirical estimate for every stock. Portfolio daily return is the sum of slot returns divided by N.
Cash earns zero. Every selected slot incurs entry and exit costs every day, even if the next day also buys.

Validation searches a small predeclared threshold grid. It chooses the highest net compounded growth
among candidates with enough trades and positive growth. If none qualify, it chooses cash.
Because every candidate uses fixed slots, a missing eligible stock does not redistribute its capital.

The test comparisons are cash, equal-weight intraday holdings among feature-eligible stocks, and the
same fixed-slot strategy buying stocks with positive trailing five-session returns. These are matched
holding-period baselines. They are **not** an overnight buy-and-hold benchmark.

## Intervals and metrics

Calibration uses the corrected empirical quantile of `abs(actual_return - predicted_return)` to form
`prediction ± radius`. The radius is pooled across stocks. The finite-sample rank correction alone
does not give valid coverage for dependent, nonstationary financial observations; report measured test
coverage and interpret the interval as descriptive. The RF score also lacks probability calibration.

Return errors are in decimal return units. Report MAE, RMSE, a training-mean baseline, zero-return
baseline, sign accuracy, classifier accuracy, ROC AUC when both classes are present, and Brier score.
Report total and annualized return, volatility, zero-cash-rate Sharpe, maximum drawdown, trades, and
capital exposure. Annualization uses 252 sessions/year; short periods make these estimates unstable.
Drawdown includes starting wealth of one, so an initial loss is counted correctly.

## Provenance and repeatability

Raw shards have retrieval timestamps, byte counts, and SHA-256 checksums. API pagination responses
are retained for Alpaca; Yahoo records are normalized from the client response and are not a copy of
Yahoo's original HTTP payload. Configurations, features, split sizes, model versions, and selected
thresholds are written with each experiment. Seed 483 controls the synthetic generator and forests;
distributed reduction order can still introduce small floating-point differences.

Price-adjustment histories and SEC documents can be revised. Use a fixed snapshot for comparisons.
SEC snapshots and their current facts never enter the historical model. Retrospective adjustments and
the selected universe still limit any claim of full point-in-time unbiased evaluation.

## Intended next experiments

1. Collect a small real IEX/SIP-entitled sample; inspect missing endpoints and compare coverage.
2. Measure a progressively larger universe's ETL time, bytes, shuffle, and partition sizes.
3. Compare daily-only and minute-enriched features on matched symbols, feeds, and dates.
4. Predeclare cost sensitivity and hyperparameter experiments; reserve a fresh final test period.
5. Add point-in-time filings/news only after testing publication/availability timestamps and revisions.

Do not infer a promising strategy from the bundled synthetic run; it tests the implementation only.
