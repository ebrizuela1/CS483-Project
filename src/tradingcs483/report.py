from __future__ import annotations

import csv
import html
import json
from pathlib import Path


def equity_svg(rows):
    keys = {"strategy": "#22d3ee", "eligible_equal_weight_intraday": "#a78bfa", "momentum_intraday": "#fbbf24"}
    values = [[1.0] + [float(r[k + "_equity"]) for r in rows] for k in keys]
    low, high = min(map(min, values)), max(map(max, values))
    padding = max((high - low) * .12, .02)
    low, high = low - padding, high + padding
    def xy(i, value, length):
        return 64 + 840 * i / max(1, length - 1), 270 - 220 * (value - low) / (high - low)
    elements = []
    for step in range(5):
        val = low + (high - low) * step / 4
        _, y = xy(0, val, 1)
        elements.append(f'<path d="M64 {y:.1f}H904" stroke="#27354b"/><text x="8" y="{y+4:.1f}" fill="#9badc5">{val:.2f}</text>')
    for (key, color), seq in zip(keys.items(), values):
        points = " ".join(f"{x:.1f},{y:.1f}" for x, y in (xy(i, v, len(seq)) for i, v in enumerate(seq)))
        elements.append(f'<polyline points="{points}" fill="none" stroke="{color}" stroke-width="2.5"/>')
    if rows:
        elements.append(f'<text x="64" y="303" fill="#9badc5">{html.escape(rows[0]["next_date"])}</text>')
        elements.append(f'<text x="904" y="303" text-anchor="end" fill="#9badc5">{html.escape(rows[-1]["next_date"])}</text>')
    return '<svg viewBox="0 0 930 320" role="img" aria-label="Out-of-sample portfolio equity">' + ''.join(elements) + '</svg>'


def render_report(directory):
    directory = Path(directory)
    metrics = json.loads((directory / "metrics.json").read_text())
    rows = list(csv.DictReader((directory / "daily_backtest.csv").open()))
    def esc(value):
        return html.escape(str(value))
    def percent(value):
        return "n/a" if value is None else f"{value:.2%}"
    synthetic = metrics["synthetic"]
    banner = ("SYNTHETIC SOFTWARE CHECK — not market performance" if synthetic else
              "Historical simulation — no live orders or future-return guarantee")
    portfolio = []
    for name, row in metrics["portfolio_metrics"].items():
        sharpe = "n/a" if row["sharpe_zero_cash_rate"] is None else f'{row["sharpe_zero_cash_rate"]:.2f}'
        portfolio.append(f'<tr><td>{esc(name)}</td><td>{percent(row["total_return"])}</td>'
                         f'<td>{percent(row["annualized_return"])}</td><td>{sharpe}</td><td>{percent(row["max_drawdown"])}</td></tr>')
    test = metrics["predictive_metrics"]["test"]
    partitions = ''.join(f'<tr><td>{esc(k)}</td><td>{v["rows"]:,}</td><td>{esc(v["first_signal_date"])}</td>'
                         f'<td>{esc(v["last_outcome_date"])}</td><td>{v["missing_outcomes"]}</td></tr>'
                         for k, v in metrics["partitions"].items())
    page = f'''<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>TradingCS483 experiment</title><style>
*{{box-sizing:border-box}}body{{margin:0;background:#0b1220;color:#e6eefb;font:15px/1.6 system-ui,sans-serif}}
main{{max-width:1100px;margin:auto;padding:42px 24px}}h1{{font-size:38px;line-height:1.15;margin:8px 0}}h2{{margin-top:32px;font-size:21px}}
p{{color:#b7c6da}}.tag{{color:#22d3ee;text-transform:uppercase;letter-spacing:.14em;font-size:12px}}
.notice{{padding:12px 16px;border:1px solid #b38a41;background:#352b1c;color:#fbd68a;border-radius:8px;margin:22px 0}}
.cards{{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:14px}}.card{{background:#142136;padding:18px;border-radius:10px}}
.card b{{display:block;font-size:26px}}.card span{{color:#9badc5}}.panel{{background:#111d30;padding:20px;border-radius:10px;overflow:auto}}
table{{border-collapse:collapse;width:100%;font-size:13px}}th,td{{padding:10px;text-align:left;border-bottom:1px solid #2a3b53}}th{{color:#9badc5}}
code{{background:#23324a;padding:2px 5px;border-radius:4px}}a{{color:#67e8f9}}.legend{{display:flex;gap:24px;flex-wrap:wrap;font-size:13px}}
</style><main><div class="tag">Profitable / CS483 / Experiment evidence</div><h1>Market data to a testable signal</h1>
<p>Run {esc(metrics["run_id"])} · {esc(metrics["data_kind"])} · Next-session open-to-close target</p><div class="notice">{banner}</div>
<div class="cards"><div class="card"><span>Held-out rows</span><b>{test["rows"]:,}</b></div>
<div class="card"><span>Return MAE</span><b>{percent(test["mae"])}</b></div>
<div class="card"><span>Direction accuracy</span><b>{percent(test["return_direction_accuracy"])}</b></div>
<div class="card"><span>Test trades</span><b>{metrics["test_trades"]:,}</b></div></div>
<h2>Held-out equity after costs</h2><div class="panel">{equity_svg(rows)}<div class="legend"><span style="color:#22d3ee">Model policy</span>
<span style="color:#a78bfa">Eligible equal-weight intraday</span><span style="color:#fbbf24">Positive 5-day momentum</span></div></div>
<p>Each stock receives a fixed capital slot. Unused slots remain cash. Every position opens and closes during the next session.
Costs: {metrics["config"]["cost_bps_per_side"]} basis points per side. Baselines have the same holding period and costs.</p>
<div class="panel"><table><tr><th>Policy</th><th>Total return</th><th>Annualized</th><th>Sharpe</th><th>Max drawdown</th></tr>{''.join(portfolio)}</table></div>
<h2>Chronological experiment</h2><div class="panel"><table><tr><th>Partition</th><th>Rows</th><th>First signal</th><th>Last outcome</th><th>Missing outcomes</th></tr>{partitions}</table></div>
<p>RF thresholds are selected on validation only. Residual intervals use calibration only. Final test labels do not select models, thresholds, or intervals.</p>
<h2>Selected policy</h2><p>{esc(metrics["policy"]["reason"])} Probability score threshold:
{metrics["policy"]["probability_threshold"]:.2f}; predicted gross-return threshold: {percent(metrics["policy"]["return_threshold"])}.</p>
<p>Empirical test interval coverage: {percent(test["empirical_interval_coverage"])}; nominal target: {1-metrics["interval"]["alpha"]:.0%}.
Intervals are descriptive under market dependence and regime shifts. RF vote scores are not calibrated probabilities.</p>
<h2>Inspect the evidence</h2><p><a href="metrics.json">Metrics and configuration</a> · <a href="daily_backtest.csv">Daily backtest</a> ·
<a href="signals.csv">As-of signals</a> · <a href="feature_importance.csv">Feature importance</a></p>
<p>Limits: selected-ticker survivorship bias, retrospective price adjustments, feed-specific coverage, and assumed bar-price execution.
This simulation does not establish a profitable trading strategy. No broker connection is present.</p></main></html>'''
    (directory / "report.html").write_text(page)

