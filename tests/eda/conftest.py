import os
import sys
from pathlib import Path

import pytest

# notebooks/ holds the Databricks-importable modules (config, eda_lib, sentiment_macro)
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "notebooks"))


@pytest.fixture(scope="session")
def spark():
    """Local Spark, deliberately not in UTC. Skips when only the Databricks Connect client is installed."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    try:
        from pyspark.sql import SparkSession

        s = (
            SparkSession.builder.master("local[2]")
            .appName("TradingCS483_EDA_tests")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "America/Chicago")
            .getOrCreate()
        )
        s.range(1).count()
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"local Spark unavailable: {e}")
    yield s
