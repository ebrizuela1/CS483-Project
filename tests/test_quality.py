import json
from datetime import datetime, timezone

import pytest
from pyspark.sql import functions as F

from tradingcs483.config import DEFAULTS
from tradingcs483.lake import quality_filter, read_bronze, deduplicate
from tradingcs483.storage import raw_root, write_gzip_jsonl

pytestmark = pytest.mark.spark


def test_bad_timestamp_survives_to_quarantine(spark, tmp_path):
    cfg = {**DEFAULTS, "root": str(tmp_path), "symbols": ["AAA", "SPY"]}
    row = {"symbol": "AAA", "timestamp": "not-a-date", "open": 100.0, "high": 102.0,
           "low": 99.0, "close": 101.0, "volume": 1000.0, "retrieved_at": "2026-01-01T00:00:00Z"}
    write_gzip_jsonl(raw_root(cfg) / "AAA" / "fixture" / "bars.jsonl.gz", [row])
    marked = quality_filter(read_bronze(spark, cfg)).collect()
    assert len(marked) == 1 and marked[0].valid is False


def test_ohlc_integrity_and_latest_valid_duplicate(spark):
    stamp = datetime(2024, 1, 2, 5, tzinfo=timezone.utc)
    rows = [("AAA", stamp, 100.0, 102.0, 99.0, 101.0, 1000.0, stamp),
            ("AAA", stamp, 100.0, 103.0, 99.0, 102.0, 1000.0, datetime(2024, 1, 3, tzinfo=timezone.utc)),
            ("BBB", stamp, 100.0, 90.0, 99.0, 101.0, 1000.0, stamp)]
    frame = spark.createDataFrame(rows, "symbol string, timestamp timestamp, open double, high double, low double, close double, volume double, retrieved_at timestamp")
    marked = quality_filter(frame)
    assert marked.filter(~F.col("valid")).count() == 1
    result = deduplicate(marked.filter("valid")).collect()
    assert len(result) == 1 and result[0].close == 102.0
