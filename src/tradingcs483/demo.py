from __future__ import annotations

from pathlib import Path

import exchange_calendars as ec
import numpy as np

from .providers import canonical
from .storage import raw_root, save_json, sha256_file, utcnow, write_gzip_jsonl


def make_demo(cfg):
    if cfg["provider"] != "synthetic" or cfg["interval"] != "1Day":
        raise ValueError("Synthetic demo requires provider=synthetic and interval=1Day.")
    rng = np.random.default_rng(cfg["seed"])
    days = ec.get_calendar("XNYS", start=cfg["start"], end=cfg["end"]).sessions
    days = days[days < cfg["end"]]
    common = rng.normal(0, .005, len(days))
    retrieved = utcnow()
    for symbol in cfg["symbols"]:
        price, prev_return = 100.0, 0.0
        records = []
        for i, day in enumerate(days):
            opening = price * np.exp(rng.normal(0, .002))
            ret = .12 * prev_return + common[i] + rng.normal(.0001, .008)
            close = opening * np.exp(ret)
            high = max(opening, close) * (1 + rng.uniform(.001, .009))
            low = min(opening, close) * (1 - rng.uniform(.001, .009))
            stamp = day.tz_localize("America/New_York").tz_convert("UTC").isoformat()
            records.append(canonical(cfg, symbol, stamp, {"open": opening, "high": high, "low": low,
                           "close": close, "volume": float(rng.integers(1_000_000, 9_000_000))}, retrieved))
            price, prev_return = close, ret
        dest = raw_root(cfg) / symbol / "fixture" / "bars.jsonl.gz"
        count = write_gzip_jsonl(dest, records)
        save_json(dest.parent / "manifest.json", {"synthetic": True, "complete": True,
                  "rows": count, "bytes": dest.stat().st_size, "sha256": sha256_file(dest)})
    save_json(Path(cfg["root"]) / "reports" / "fixture_notice.json",
              {"synthetic": True, "seed": cfg["seed"], "purpose": "Software validation only; no real market evidence."})


def smoke(spark, root):
    import platform
    from pyspark.sql import functions as F
    root = Path(root)
    destination = root / "smoke" / "parquet_roundtrip"
    source = spark.range(10000).withColumn("bucket", F.col("id") % 4)
    source.write.mode("overwrite").partitionBy("bucket").parquet(str(destination))
    readback = spark.read.parquet(str(destination))
    count, total = readback.agg(F.count("*"), F.sum("id")).first()
    assert count == 10000 and total == 49_995_000
    report = {"status": "PASS", "input_rows": 10000, "output_rows": count, "sum_id": total,
              "expected_sum_id": 49_995_000, "spark_version": spark.version,
              "python_version": platform.python_version(),
              "run_at_utc": utcnow(), "checks": ["Spark started", "parallel range", "partitioned Parquet write",
                                                  "Parquet read", "row count and sum assertions"],
              "scope": "This one environment only; does not verify other team members or instructor access."}
    save_json(root / "reports" / "environment_validation.json", report)
    return report
