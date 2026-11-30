# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "xgboost",
# ]
# ///
# random forest and XGBoost daily buy signals for CAT, WMT, XOM: train through 2021, tune on 2022, test on 2023

# COMMAND ----------

# MAGIC %pip install xgboost

# COMMAND ----------

import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import Window
from pyspark.sql import functions as F

from signal_config import (
    CLEANED_DB, COST_BPS, FILING_FEATURES, MARKET_FEATURES, NEWS_FEATURES, OUT_DB, PREFIX,
    SPLIT_TRAIN_END, SPLIT_VAL_END, TICKERS, get_spark,
)

spark = get_spark()
FIG_DIR = os.environ.get("PROFITABLE_FIG_DIR", "figures")  # next to the notebooks in the git folder
os.makedirs(FIG_DIR, exist_ok=True)
LABEL = "label"
FEATURE_SETS = {"all": MARKET_FEATURES + NEWS_FEATURES + FILING_FEATURES, "market_only": MARKET_FEATURES}
RF_DEFAULT = dict(numTrees=300, maxDepth=5, minInstancesPerNode=20, subsamplingRate=0.8, featureSubsetStrategy="sqrt", seed=42)
XGB_DEFAULT = dict(max_depth=3, n_estimators=200, learning_rate=0.03, subsample=0.8, colsample_bytree=0.8, min_child_weight=5)
RF_GRID = [dict(maxDepth=d) for d in (3, 5, 8)]
XGB_GRID = [dict(max_depth=d) for d in (2, 3, 4)]
THRESHOLDS = np.round(np.arange(0.40, 0.62, 0.02), 2)

# a row belongs to a split only if its target is known before the split ends, so no label reaches across a boundary
data = spark.table(f"{OUT_DB}.signal_features_daily")
known = F.col("target_available_at")
t1, t2 = F.lit(SPLIT_TRAIN_END).cast("timestamp"), F.lit(SPLIT_VAL_END).cast("timestamp")
split = {
    "train": data.filter(known < t1),
    "val": data.filter((F.col("date") >= F.lit(SPLIT_TRAIN_END).cast("date")) & (known < t2)),
    "test": data.filter(F.col("date") >= F.lit(SPLIT_VAL_END).cast("date")),
    "trainval": data.filter(known < t2),
}
for k in ["train", "val", "test"]:
    print(k, split[k].count(), "rows", split[k].agg(F.min("date"), F.max("date")).first())

# COMMAND ----------


def to_spark(pdf):
    # pandas 3 keeps large string columns as chunked arrow arrays, which createDataFrame rejects
    pdf = pdf.copy()
    for c in pdf.columns:
        if pd.api.types.is_string_dtype(pdf[c]) and pdf[c].dtype != object:
            pdf[c] = pdf[c].astype(object)
    return spark.createDataFrame(pdf)


class RF:
    name = "random_forest"

    def __init__(self, cols, **params):
        self.cols, self.params = cols, {**RF_DEFAULT, **params}

    def fit(self, df):
        self.asm = VectorAssembler(inputCols=self.cols, outputCol="features")
        self.model = RandomForestClassifier(labelCol=LABEL, featuresCol="features", **self.params).fit(self.asm.transform(df))
        return self

    def predict(self, df):
        return self.model.transform(self.asm.transform(df)).withColumn("prob", vector_to_array("probability")[1])

    def importances(self):
        return dict(zip(self.cols, self.model.featureImportances.toArray()))


class XGB:
    """distributed xgboost.spark when the cluster allows it, single node xgboost on the driver otherwise"""

    name = "xgboost"
    spark_ok = True  # flips off after the first failure so later fits skip straight to the driver

    def __init__(self, cols, **params):
        self.cols, self.params = cols, {**XGB_DEFAULT, **params}

    def fit(self, df):
        if XGB.spark_ok:
            try:
                from xgboost.spark import SparkXGBClassifier

                est = SparkXGBClassifier(features_col=self.cols, label_col=LABEL, seed=42, **self.params)
                self.model, self.mode = est.fit(df), "spark"
                return self
            except Exception as e:  # serverless blocks spark.task.cpus, which xgboost.spark needs
                print(f"xgboost.spark unavailable ({type(e).__name__}: {str(e)[:120]}), training on the driver from now on")
                XGB.spark_ok = False
        import xgboost

        pdf = df.select(*self.cols, LABEL).toPandas()
        self.model = xgboost.XGBClassifier(random_state=42, **self.params)
        self.model.fit(pdf[self.cols].astype("float32"), pdf[LABEL])
        self.mode = "driver"
        return self

    def predict(self, df):
        if self.mode == "spark":
            return self.model.transform(df).withColumn("prob", vector_to_array("probability")[1])
        keep = ["symbol", "date", LABEL, "target_return"]
        pdf = df.select(*keep, *self.cols).toPandas()
        # spark evaluators reject float32, so cast the probabilities to double
        pdf["prob"] = self.model.predict_proba(pdf[self.cols].astype("float32"))[:, 1].astype("float64")
        pdf["prediction"] = (pdf["prob"] > 0.5).astype(float)
        return to_spark(pdf[keep + ["prob", "prediction"]])

    def importances(self):
        booster = self.model.get_booster()
        gain = booster.get_score(importance_type="gain")
        names = booster.feature_names or self.cols
        total = sum(gain.values()) or 1
        return {c: gain.get(c, gain.get(f"f{i}", 0)) / total for i, c in enumerate(names)}


auc_eval = BinaryClassificationEvaluator(labelCol=LABEL, rawPredictionCol="prob", metricName="areaUnderROC")


def classification_metrics(pred, threshold):
    pred = pred.withColumn("prediction", (F.col("prob") > threshold).cast("double"))
    m = {"auc": auc_eval.evaluate(pred)}
    for metric in ["accuracy", "f1"]:
        m[metric] = MulticlassClassificationEvaluator(labelCol=LABEL, predictionCol="prediction", metricName=metric).evaluate(pred)
    return m


def collect(pred):
    pdf = pred.select("symbol", "date", LABEL, "target_return", "prob").toPandas()
    pdf["date"] = pd.to_datetime(pdf["date"])
    return pdf


# COMMAND ----------


def backtest(pdf, threshold):
    """hold a stock while prob > threshold, pay COST_BPS each time the position opens or closes, equal weight the three"""
    pdf = pdf.sort_values(["symbol", "date"]).copy()
    pdf["pos"] = (pdf["prob"] > threshold).astype(float)
    pdf["trade"] = pdf.groupby("symbol")["pos"].diff().abs().fillna(pdf["pos"])
    pdf["strat"] = pdf["pos"] * pdf["target_return"] - pdf["trade"] * COST_BPS / 1e4
    daily = pdf.groupby("date").agg(strategy=("strat", "mean"), buy_hold=("target_return", "mean"), exposure=("pos", "mean"),
                                     trades=("trade", "sum"))
    return daily


def perf(r):
    r = r.dropna()
    if len(r) < 2:  # a missing benchmark should not crash the run
        return dict(ann_return=np.nan, ann_vol=np.nan, sharpe=np.nan, max_drawdown=np.nan)
    curve = (1 + r).cumprod()
    return {
        "ann_return": float(curve.iloc[-1] ** (252 / len(r)) - 1),
        "ann_vol": float(r.std() * np.sqrt(252)),
        "sharpe": float(r.mean() / r.std() * np.sqrt(252)) if r.std() > 0 else 0.0,
        "max_drawdown": float((curve / curve.cummax() - 1).min()),
    }


def pick_threshold(pdf):
    # chosen on the validation year only, the test year never sees this search
    scores = {t: perf(backtest(pdf, t)["strategy"])["sharpe"] for t in THRESHOLDS}
    return max(scores, key=scores.get)


def tune(cls, cols, grid):
    scores = []
    for params in grid:
        auc = auc_eval.evaluate(cls(cols, **params).fit(split["train"]).predict(split["val"]))
        print(f"  {cls.name} {params} val auc {auc:.4f}")
        scores.append((auc, params))
    return max(scores, key=lambda s: s[0])[1]


# SPY's return over the same day as each target is benchmark_return_1 on the next trading row.
# market_features carries SPY only as columns on the stock rows, so read it from one ticker with a window lead
spy = (
    spark.table(f"{CLEANED_DB}.{PREFIX}_market_features")
    .filter(F.col("symbol") == TICKERS[0])
    .withColumn("spy_return", F.lead("benchmark_return_1").over(Window.orderBy("date")))
    .filter(F.col("date") >= F.lit(SPLIT_VAL_END).cast("date"))
    .select("date", "spy_return")
    .toPandas()
)
spy["date"] = pd.to_datetime(spy["date"])
spy = spy.set_index("date")["spy_return"].sort_index()
print("SPY test days:", spy.notna().sum(), "2023 return:", round(float((1 + spy.fillna(0)).prod() - 1), 4))

# COMMAND ----------

results, preds, models, chosen = [], {}, {}, {}
for set_name, cols in FEATURE_SETS.items():
    for cls, grid in [(RF, RF_GRID), (XGB, XGB_GRID)]:
        # the market-only ablation reuses the full model's depth and threshold so only the features change
        if set_name == "all":
            best = tune(cls, cols, grid)
            thr = pick_threshold(collect(cls(cols, **best).fit(split["train"]).predict(split["val"])))
            chosen[cls.name] = (best, thr)
        best, thr = chosen[cls.name]
        model = cls(cols, **best).fit(split["trainval"])
        pred = model.predict(split["test"])
        pdf = collect(pred)
        bt = backtest(pdf, thr)
        row = {"model": cls.name, "features": set_name, "params": str(best), "threshold": float(thr),
               **classification_metrics(pred, thr)}
        row.update({f"test_{k}": v for k, v in perf(bt["strategy"]).items()})
        row["exposure"] = float(bt["exposure"].mean())
        row["trades"] = float(bt["trades"].sum())
        results.append(row)
        preds[(cls.name, set_name)] = (pdf, bt)
        models[(cls.name, set_name)] = model
        print(row)

res = pd.DataFrame(results)
bench = {"buy_hold_equal_weight": perf(bt["buy_hold"]), "spy_buy_hold": perf(spy.reindex(bt.index))}
print(res.to_string(index=False))
print(pd.DataFrame(bench).T.to_string())
to_spark(res).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{OUT_DB}.signal_model_results")

# COMMAND ----------

# test-year signals, one row per ticker per day
rf_p, xgb_p = preds[("random_forest", "all")][0], preds[("xgboost", "all")][0]
sig = rf_p.rename(columns={"prob": "prob_rf"}).merge(
    xgb_p[["symbol", "date", "prob"]].rename(columns={"prob": "prob_xgb"}), on=["symbol", "date"]
)
sig["buy_rf"] = (sig["prob_rf"] > chosen["random_forest"][1]).astype(int)
sig["buy_xgb"] = (sig["prob_xgb"] > chosen["xgboost"][1]).astype(int)
sig["date"] = sig["date"].dt.date
to_spark(sig).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{OUT_DB}.signals_test_daily")

# COMMAND ----------

from sklearn.metrics import confusion_matrix, roc_curve

fig, ax = plt.subplots(figsize=(6, 5))
for (name, fs), (pdf, _) in preds.items():
    fpr, tpr, _ = roc_curve(pdf[LABEL], pdf["prob"])
    auc = res.query("model == @name and features == @fs")["auc"].iloc[0]
    ax.plot(fpr, tpr, label=f"{name} {fs} (AUC {auc:.3f})", ls="-" if fs == "all" else ":")
ax.plot([0, 1], [0, 1], "k--", lw=1)
ax.set(xlabel="false positive rate", ylabel="true positive rate", title="ROC, test 2023")
ax.legend(fontsize=8)
fig.tight_layout()
fig.savefig(f"{FIG_DIR}/roc_test.png", dpi=150)

fig, axes = plt.subplots(1, 2, figsize=(9, 4))
for ax, name in zip(axes, ["random_forest", "xgboost"]):
    pdf = preds[(name, "all")][0]
    cm = confusion_matrix(pdf[LABEL], (pdf["prob"] > chosen[name][1]).astype(int), labels=[0, 1])
    ax.imshow(cm, cmap="Blues")
    for (i, j), v in np.ndenumerate(cm):
        ax.text(j, i, f"{v:,}", ha="center", va="center")
    ax.set(xticks=[0, 1], yticks=[0, 1], xticklabels=["no buy", "buy"], yticklabels=["down", "up"],
           xlabel="predicted", ylabel="actual", title=f"{name}, threshold {chosen[name][1]}")
fig.tight_layout()
fig.savefig(f"{FIG_DIR}/confusion_test.png", dpi=150)

fig, axes = plt.subplots(1, 2, figsize=(11, 6))
for ax, name in zip(axes, ["random_forest", "xgboost"]):
    imp = pd.Series(models[(name, "all")].importances()).sort_values().tail(20)
    color = ["tab:blue" if c in MARKET_FEATURES else "tab:orange" if c in NEWS_FEATURES else "tab:green" for c in imp.index]
    ax.barh(imp.index, imp.values, color=color)
    ax.set(title=f"{name} top 20 (blue market, orange news, green filings)", xlabel="importance")
    ax.title.set_fontsize(9)
fig.tight_layout()
fig.savefig(f"{FIG_DIR}/feature_importance.png", dpi=150)

fig, ax = plt.subplots(figsize=(10, 5))
for (name, fs), (_, bt) in preds.items():
    ax.plot((1 + bt["strategy"]).cumprod(), label=f"{name} {fs}", ls="-" if fs == "all" else ":")
ax.plot((1 + bt["buy_hold"]).cumprod(), label="buy and hold CAT, WMT, XOM", color="gray")
ax.plot((1 + spy.reindex(bt.index).fillna(0)).cumprod(), label="SPY buy and hold", color="black")
ax.set(ylabel="growth of $1", title=f"daily buy signal after {COST_BPS} bps per trade, test 2023")
ax.legend(fontsize=8)
fig.tight_layout()
fig.savefig(f"{FIG_DIR}/backtest_test.png", dpi=150)
print("figures in", os.path.abspath(FIG_DIR))