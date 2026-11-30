"""settings for the signal pipeline, an extension of the team baseline (notebooks 02 to 05)"""
import os

# the baseline run to extend. for the 10 stock run set DATASET_ID to its dataset id, for example
# "fnspid_sip_10_2019_full", and BASELINE_RUN_ID to the run id its 04_model_comparison printed
CATALOG = os.environ.get("PROFITABLE_CATALOG", "dataset")
BRONZE = os.environ.get("PROFITABLE_BRONZE", "source_data")
GOLD = os.environ.get("PROFITABLE_GOLD", "features_and_predictions")
DATASET_ID = os.environ.get("PROFITABLE_DATASET_ID", "fnspid_sip_cat_xom_wmt_2019_full")
BASELINE_RUN_ID = os.environ.get("PROFITABLE_BASELINE_RUN_ID", "rf_20261126T223510_f1dd9b")


def bronze(name):
    return f"{CATALOG}.{BRONZE}.{DATASET_ID}_{name}"


def gold(name):
    return f"{CATALOG}.{GOLD}.{DATASET_ID}_{name}"


# trading rules copied from the baseline 04_model_comparison so both pipelines are scored the same way
COST_BPS_PER_SIDE = 5.0
MIN_TRADES = 30  # a validation threshold needs this many trades to beat the cash option
EMB_DIM = 8  # small, the training split has under 2000 rows

# feature groups, the first three are the baseline's exactly
MARKET_FEATURES = [
    "return_1", "return_5", "return_20", "volatility_20", "relative_volume_20", "session_return", "daily_range",
    "benchmark_return_1", "benchmark_return_5", "intraday_rv", "intraday_up_fraction", "last_hour_volume_share",
    "minute_coverage", "intraday_missing",
]
REPORT_FEATURES = [
    "report_age_days", "report_tone", "report_log_words", "revenue_growth", "profit_margin", "liabilities_to_assets",
    "report_missing", "revenue_growth_missing", "profit_margin_missing", "liabilities_to_assets_missing",
]
NEWS_FEATURES = ["news_count_1d", "news_count_7d", "news_mean_tone", "news_negative_fraction", "news_log_words"]
EMBEDDING_FEATURES = [f"news_emb_{i}" for i in range(EMB_DIM)] + [f"report_emb_{i}" for i in range(EMB_DIM)]
FEATURE_SETS = {
    "market": MARKET_FEATURES,
    "market_reports_news": MARKET_FEATURES + REPORT_FEATURES + NEWS_FEATURES,
    "plus_embeddings": MARKET_FEATURES + REPORT_FEATURES + NEWS_FEATURES + EMBEDDING_FEATURES,
}


def get_spark():
    if os.environ.get("PROFITABLE_LOCAL"):
        from pyspark.sql import SparkSession

        return SparkSession.builder.remote("local[*]").getOrCreate()
    from databricks.connect import DatabricksSession

    return DatabricksSession.builder.getOrCreate()

