"""Long/cash, fixed slots, open-to-close positions closed every session."""
from __future__ import annotations

import math

import numpy as np
from pyspark.sql import functions as F


def net_return(gross_return, cost_bps_per_side):
    """Both entries and exits pay a cost on their execution notional."""
    c = cost_bps_per_side / 10000.0
    return (1.0 + gross_return) * (1.0 - c) / (1.0 + c) - 1.0


def performance(returns):
    r = np.asarray(returns, dtype=float)
    if len(r) == 0 or not np.isfinite(r).all():
        raise ValueError("Returns must be a nonempty finite daily series.")
    if np.any(r <= -1):
        raise ValueError("Portfolio return <= -100%; check prices and execution assumptions.")
    equity = np.cumprod(1 + r)
    # Include initial wealth=1, including when the first trading day is a loss.
    peak = np.maximum.accumulate(np.r_[1.0, equity])[1:]
    std = r.std(ddof=1) if len(r) > 1 else 0.0
    return {"sessions": len(r), "total_return": float(equity[-1] - 1),
            "annualized_return": float(equity[-1] ** (252.0 / len(r)) - 1),
            "annualized_volatility": float(std * math.sqrt(252)),
            "sharpe_zero_cash_rate": float(math.sqrt(252) * r.mean() / std) if std > 0 else None,
            "max_drawdown": float(np.min(equity / peak - 1)),
            "positive_session_fraction": float(np.mean(r > 0))}


def policy_condition(policy):
    if not policy["enabled"]:
        return F.lit(False)
    return ((F.col("p_up") >= policy["probability_threshold"]) &
            (F.col("prediction") >= policy["return_threshold"]))


def select_policy(predictions, cfg):
    """Validation only; cash is a real candidate. No test or calibration labels used."""
    spark = predictions.sparkSession
    candidates = [(float(p), float(r)) for p in cfg["probability_thresholds"] for r in cfg["return_thresholds"]]
    grid = spark.createDataFrame(candidates, "probability_threshold double, return_threshold double")
    expanded = predictions.crossJoin(F.broadcast(grid))
    buy = ((F.col("p_up") >= F.col("probability_threshold")) &
           (F.col("prediction") >= F.col("return_threshold")))
    slots = len(cfg["symbols"]) - 1
    daily = expanded.groupBy("probability_threshold", "return_threshold", "next_date").agg(
        (F.sum(F.when(buy, net_return(F.col("target_return"), cfg["cost_bps_per_side"])).otherwise(0.0)) / slots)
         .alias("return"), F.sum(buy.cast("long")).alias("trades"))
    scores = daily.groupBy("probability_threshold", "return_threshold").agg(
        F.sum(F.log1p("return")).alias("log_growth"), F.sum("trades").alias("trades")).collect()
    table = [r.asDict() for r in scores]
    usable = [r for r in table if r["trades"] >= cfg["min_validation_trades"] and r["log_growth"] > 0]
    if not usable:
        policy = {"enabled": False, "probability_threshold": 1.0, "return_threshold": 1.0,
                  "reason": "No validation candidate exceeded cash with the minimum trade count."}
    else:
        best = sorted(usable, key=lambda r: (-r["log_growth"], -r["probability_threshold"], -r["return_threshold"]))[0]
        policy = {"enabled": True, "probability_threshold": best["probability_threshold"],
                  "return_threshold": best["return_threshold"],
                  "reason": "Highest validation net growth among candidates satisfying the minimum trade count."}
    return policy, table


def daily_portfolio(predictions, sessions, cfg, policy):
    slots = len(cfg["symbols"]) - 1
    buy = policy_condition(policy)
    after_cost = net_return(F.col("target_return"), cfg["cost_bps_per_side"])
    # Fixed slots prevent future data availability from changing investment weights.
    daily = predictions.groupBy("next_date").agg(
        (F.sum(F.when(buy, after_cost).otherwise(0.0)) / slots).alias("strategy"),
        (F.sum(after_cost) / slots).alias("eligible_equal_weight_intraday"),
        (F.sum(F.when(F.col("ret_5") > 0, after_cost).otherwise(0.0)) / slots).alias("momentum_intraday"),
        (F.sum(buy.cast("double")) / slots).alias("exposure"),
        F.sum(buy.cast("long")).alias("trades"), F.count("*").alias("eligible_stocks"))
    return (sessions.select(F.col("date").alias("next_date")).distinct().join(daily, "next_date", "left")
            .fillna(0).orderBy("next_date"))
