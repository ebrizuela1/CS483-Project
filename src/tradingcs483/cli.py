from __future__ import annotations

import argparse
import json
from pathlib import Path

from .config import load_config, validate


def main(argv=None):
    parser = argparse.ArgumentParser(description="TradingCS483 research pipeline; no real orders.")
    parser.add_argument("command", choices=["news", "filings", "smoke", "ingest", "sec", "prepare", "train", "signals", "run", "demo", "profile", "walk-forward"])
    parser.add_argument("--config", default="configs/pilot.yaml")
    parser.add_argument("--root", help="Override data/output root; on a cluster use a shared POSIX path/UC Volume.")
    parser.add_argument("--refresh", action="store_true", help="Refresh cached download shards.")
    parser.add_argument("--run-name", help="Unique output run name (train/run/demo).")
    parser.add_argument("--folds", default="configs/walk_forward.json")
    args = parser.parse_args(argv)
    cfg = load_config(args.config, args.root)
    if args.run_name and (not args.run_name.replace("-", "").replace("_", "").isalnum()):
        parser.error("--run-name must contain only letters, numbers, hyphens, underscores.")
    if args.command in {"news", "filings"}:
        from .textdata import collect_news, collect_filings
        result = collect_news(cfg) if args.command == "news" else collect_filings(cfg)
        print(json.dumps(result, indent=2)); return
    if args.command in {"ingest", "sec", "profile"}:
        from .providers import ingest, ingest_sec
        from .storage import inventory, save_json
        if args.command == "ingest":
            result = ingest(cfg, args.refresh)
        elif args.command == "sec":
            result = ingest_sec(cfg)
        else:
            result = inventory(cfg["root"])
            save_json(Path(cfg["root"]) / "reports" / "storage_inventory.json", result)
        print(json.dumps(result, default=str, indent=2)); return
    from .spark import session
    spark = session(cfg)
    from .demo import make_demo, smoke
    from .features import build_gold
    from .lake import build_silver
    from .model import generate_signals, run_experiment
    if args.command == "smoke":
        result = smoke(spark, cfg["root"])
    elif args.command == "signals":
        result = generate_signals(spark, cfg)
    elif args.command == "train":
        result = run_experiment(spark, cfg, args.run_name)
    elif args.command == "walk-forward":
        # Same gold snapshot, multiple explicit expanding chronological evaluations.
        # Each fold persists its own models, thresholds, calibration, and test evidence.
        folds = json.loads(Path(args.folds).read_text())
        result = []
        previous_end = None
        for fold in folds:
            name = fold.pop("name")
            if previous_end and fold["calibration_end"] < previous_end:
                raise ValueError("Walk-forward test periods must not overlap.")
            if fold["end"] > cfg["end"]:
                raise ValueError("Fold end exceeds the downloaded/prepared data window.")
            evidence = run_experiment(spark, validate({**cfg, **fold}), name)
            previous_end = fold["end"]
            result.append({"run_id": name, "test": evidence["portfolio_metrics"]["strategy"],
                           "predictive_metrics": evidence["predictive_metrics"]["test"]})
        from .storage import save_json
        save_json(Path(cfg["root"]) / "reports" / "walk_forward_summary.json", result)
    else:
        if args.command == "demo":
            make_demo(cfg)
            smoke(spark, cfg["root"])
        elif args.command == "run":
            from .providers import ingest
            ingest(cfg, args.refresh)
        build_silver(spark, cfg)
        result = build_gold(spark, cfg)
        if args.command in {"demo", "run"}:
            result = run_experiment(spark, cfg, args.run_name)
    print(json.dumps(result, default=str, indent=2))


if __name__ == "__main__":
    main()
