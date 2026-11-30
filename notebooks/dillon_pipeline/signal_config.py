import os

CATALOG = "workspace"
SCHEMA = "profitable"
VOLUME = "raw"
# env overrides let the notebooks run against a local spark connect server for tests
DB = os.environ.get("PROFITABLE_DB", f"{CATALOG}.{SCHEMA}")
RAW_DIR = os.environ.get("PROFITABLE_RAW_DIR", f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}")
FIG_DIR = f"{RAW_DIR}/figures"

# train on weeks up to TRAIN_END, tune on VAL, report on TEST, all calendar years
START_YEAR = 2010  # first full year of news, see 02_eda
TRAIN_END = 2018
VAL_END = 2020
TEST_END = 2023
COST_BPS = 10  # per side

# SEC asks every client to send a contact in the user agent, requests without one get 403
SEC_UA = os.environ.get("SEC_UA", "Profitable CS483 dillonfp@uic.edu")


def get_spark():
    if os.environ.get("PROFITABLE_LOCAL"):
        from pyspark.sql import SparkSession

        return SparkSession.builder.remote("local[*]").getOrCreate()
    from databricks.connect import DatabricksSession

    return DatabricksSession.builder.getOrCreate()

# daily signal pipeline on the team's CAT/XOM/WMT tables, see docs/ML.md
SOURCE_DB = os.environ.get("PROFITABLE_SOURCE_DB", "dataset.source_data")
CLEANED_DB = os.environ.get("PROFITABLE_CLEANED_DB", "dataset.cleaned_data")
OUT_DB = os.environ.get("PROFITABLE_OUT_DB", "dataset.features_and_predictions")
PREFIX = "fnspid_sip_cat_xom_wmt_2019_full"
TICKERS = ["CAT", "WMT", "XOM"]
BENCHMARK = "SPY"
# train through 2021, tune on 2022, test on 2023
SPLIT_TRAIN_END = "2022-01-01"
SPLIT_VAL_END = "2023-01-01"
EMB_DIM = 8  # about 2500 training rows, so the text embedding stays small
MARKET_FEATURES = [
    "return_1", "return_5", "return_20", "volatility_20", "relative_volume_20", "session_return", "daily_range",
    "benchmark_return_1", "benchmark_return_5", "intraday_rv", "intraday_up_fraction", "last_hour_volume_share",
    "intraday_missing", "is_CAT", "is_WMT", "is_XOM",
]
NEWS_FEATURES = [
    "news_count_7d", "news_count_1d", "news_mean_tone", "news_negative_fraction", "news_log_words",
    *[f"news_emb_{i}" for i in range(EMB_DIM)],
]
FILING_FEATURES = [
    "days_since_filing", "filing_recent", "filing_tone", "revenue_growth", "profit_margin", "liabilities_to_assets",
    "n_8k_30d", *[f"filing_emb_{i}" for i in range(EMB_DIM)],
]
