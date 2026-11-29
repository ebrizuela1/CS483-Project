from __future__ import annotations

import copy
import os
import re
from datetime import date
from pathlib import Path

import yaml

DEFAULTS = {
    "name": "pilot", "root": "data/pilot", "provider": "yfinance",
    "interval": "1Day", "feed": "yahoo", "adjustment": "all",
    "symbols": ["AAPL", "MSFT", "AMZN", "GOOGL", "JPM", "XOM", "JNJ", "WMT", "CAT", "SPY"],
    "symbols_file": None, "start": "2018-01-01", "end": "2026-01-01",
    "train_end": "2023-01-01", "validation_end": "2024-01-01",
    "calibration_end": "2025-01-01", "benchmark": "SPY",
    "spark_master": "local[2]", "shuffle_partitions": 8,
    "trees": 80, "max_depth": 5, "min_instances_per_node": 30, "seed": 483,
    "probability_thresholds": [0.50, 0.55, 0.60, 0.65],
    "return_thresholds": [0.0, 0.001, 0.002], "cost_bps_per_side": 10.0,
    "min_validation_trades": 30, "interval_alpha": 0.10,
    "min_partition_rows": 100, "min_minute_coverage": 0.50,
    "strict_outcomes": True, "use_text": False, "news_count": 30, "filing_limit": 5,
}


def validate(cfg: dict) -> dict:
    cfg = copy.deepcopy(cfg)
    for key in ("start", "end", "train_end", "validation_end", "calibration_end"):
        cfg[key] = str(cfg[key])
        date.fromisoformat(cfg[key])
    dates = [cfg[k] for k in ("start", "train_end", "validation_end", "calibration_end", "end")]
    if dates != sorted(set(dates)):
        raise ValueError("Require start < train_end < validation_end < calibration_end < end.")
    if cfg["provider"] not in {"yfinance", "alpaca", "synthetic"}:
        raise ValueError("provider must be yfinance, alpaca, or synthetic")
    if cfg["interval"] not in {"1Day", "1Min"}:
        raise ValueError("This project accepts 1Day or 1Min input and predicts next-session returns.")
    if cfg["provider"] == "yfinance" and (cfg["interval"] != "1Day" or cfg["feed"] != "yahoo"):
        raise ValueError("Use yfinance for daily pilot data only; use Alpaca for historical minutes.")
    if cfg["provider"] == "alpaca" and cfg["feed"] not in {"iex", "sip"}:
        raise ValueError("Explicit Alpaca feed must be iex or sip; account entitlements apply.")
    if cfg["adjustment"] != "all":
        raise ValueError("Use consistently adjusted OHLC (adjustment=all). See methodology limitations.")
    cfg["symbols"] = list(dict.fromkeys(str(s).strip().upper() for s in cfg["symbols"]))
    if not cfg["symbols"] or any(not re.fullmatch(r"[A-Z0-9.^_-]{1,20}", s) for s in cfg["symbols"]):
        raise ValueError("Supply a nonempty list of valid ticker strings.")
    if cfg["benchmark"] not in cfg["symbols"]:
        raise ValueError("The benchmark must also be in symbols.")
    if len(cfg["symbols"]) < 2:
        raise ValueError("Include at least one stock plus the benchmark.")
    if not 0 < cfg["interval_alpha"] < 1 or not 0 < cfg["min_minute_coverage"] <= 1:
        raise ValueError("Invalid interval alpha or coverage.")
    if not 0 <= cfg["cost_bps_per_side"] < 1000:
        raise ValueError("Cost must be nonnegative and below 1000 basis points per side.")
    if not cfg["probability_thresholds"] or any(not 0 <= p <= 1 for p in cfg["probability_thresholds"]):
        raise ValueError("Invalid probability threshold grid.")
    if not cfg["return_thresholds"] or any(r < 0 for r in cfg["return_thresholds"]):
        raise ValueError("Return thresholds must be nonnegative.")
    for k in ("trees", "max_depth", "min_instances_per_node", "min_partition_rows", "shuffle_partitions"):
        if int(cfg[k]) < 1:
            raise ValueError(f"{k} must be positive")
    return cfg


def load_config(path: str | Path, root: str | None = None) -> dict:
    path = Path(path)
    overrides = yaml.safe_load(path.read_text()) or {}
    unknown = set(overrides) - set(DEFAULTS)
    if unknown:
        raise ValueError(f"Unknown config keys: {sorted(unknown)}")
    cfg = {**copy.deepcopy(DEFAULTS), **overrides}
    if cfg["symbols_file"]:
        symbols_path = Path(cfg["symbols_file"])
        if not symbols_path.is_absolute():
            symbols_path = path.parent / symbols_path
        cfg["symbols"] = [s.strip() for s in symbols_path.read_text().splitlines()
                          if s.strip() and not s.lstrip().startswith("#")]
    cfg["root"] = str(Path(root or os.getenv("TRADING_DATA_ROOT") or cfg["root"]).resolve())
    return validate(cfg)
