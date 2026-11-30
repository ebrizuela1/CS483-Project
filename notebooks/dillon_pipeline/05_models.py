# Databricks notebook source
# random forest and XGBoost classifiers on the baseline's rows, splits, and trading rules, with and without text embeddings,
# compared against the baseline random forest regressor from 04_model_comparison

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
from pyspark.sql import functions as F

from signal_config import (
    BASELINE_RUN_ID, COST_BPS_PER_SIDE, FEATURE_SETS, MARKET_FEATURES, MIN_TRADES, NEWS_FEATURES,
    REPORT_FEATURES, get_spark, gold,
)

spark = get_spark()
FIG_DIR = os.environ.get("PROFITABLE_FIG_DIR", "figures")  # next to the notebooks in the git folder
os.makedirs(FIG_DIR, exist_ok=True)
LABEL = "label"
RF_DEFAULT = dict(numTrees=300, maxDepth=5, minInstancesPerNode=20, subsamplingRate=0.8, featureSubsetStrategy="sqrt", seed=483)
XGB_DEFAULT = dict(max_depth=3, n_estimators=200, learning_rate=0.03, subsample=0.8, colsample_bytree=0.8, min_child_weight=5)
RF_GRID = [dict(maxDepth=d) for d in (3, 5, 8)]
XGB_GRID = [dict(max_depth=d) for d in (2, 3, 4)]
THRESHOLDS = np.round(np.arange(0.40, 0.62, 0.02), 2)
ALL_FEATURES = list(dict.fromkeys(c for cols in FEATURE_SETS.values() for c in cols))

# same splits as the baseline: fit on train, choose depth and threshold on validation, report test once, no refit.
# calibration (the baseline's interval year) and purged boundary rows are not used here
data = spark.table(gold("signal_features"))
tickers = [r["symbol"] for r in data.select("symbol").distinct().orderBy("symbol").collect()]
N_STOCKS = len(tickers)

# median imputation fitted on train only, like the baseline
train_raw = data.filter(F.col("split") == "train")
med = train_raw.agg(*[F.percentile_approx(c, 0.5).alias(c) for c in ALL_FEATURES]).first().asDict()
fill = {c: float(v) if v is not None else 0.0 for c, v in med.items()}
split = {k: data.filter(F.col("split") == k).fillna(fill) for k in ["train", "validation", "test"]}
for k, v in split.items():
    print(k, v.count(), "rows", v.agg(F.min("date"), F.max("date")).first())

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

                est = SparkXGBClassifier(features_col=self.cols, label_col=LABEL, seed=483, **self.params)
                self.model, self.mode = est.fit(df), "spark"
                return self
            except Exception as e:  # serverless blocks spark.task.cpus, which xgboost.spark needs
                print(f"xgboost.spark unavailable ({type(e).__name__}: {str(e)[:120]}), training on the driver from now on")
                XGB.spark_ok = False
        import xgboost

        pdf = df.select(*self.cols, LABEL).toPandas()
        self.model = xgboost.XGBClassifier(random_state=483, **self.params)
        self.model.fit(pdf[self.cols].astype("float32"), pdf[LABEL])
        self.mode = "driver"
        return self

    def predict(self, df):
        if self.mode == "spark":
            return self.model.transform(df).withColumn("prob", vector_to_array("probability")[1])
        keep = ["symbol", "date", "next_date", LABEL, "target_return", "return_5"]
        pdf = df.select(*keep, *[c for c in self.cols if c not in keep]).toPandas()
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


def classification_metrics(pred):
    pred = pred.withColumn("prediction", (F.col("prob") > 0.5).cast("double"))
    m = {"auc": auc_eval.evaluate(pred)}
    for metric in ["accuracy", "f1"]:
        m[metric] = MulticlassClassificationEvaluator(labelCol=LABEL, predictionCol="prediction", metricName=metric).evaluate(pred)
    return m


def collect(pred):
    pdf = pred.select("symbol", "date", "next_date", LABEL, "target_return", "return_5", "prob").toPandas()
    pdf["date"], pdf["next_date"] = pd.to_datetime(pdf["date"]), pd.to_datetime(pdf["next_date"])
    return pdf


# COMMAND ----------

# trading rules match the baseline: target_return is the NEXT session's open to close return, so every buy is a
# round trip that day, each stock gets a fixed 1/N slot, unused slots sit in cash, cost is charged on both sides
C = COST_BPS_PER_SIDE / 1e4


def net(r):
    return (1 + r) * (1 - C) / (1 + C) - 1


def backtest(pdf, threshold):
    """threshold None means stay in cash"""
    d = pdf.copy()
    d["buy"] = False if threshold is None else d["prob"] > threshold
    d["net"] = net(d["target_return"])
    slot = lambda m: (d["net"] * m).groupby(d["next_date"]).sum() / N_STOCKS  # noqa: E731
    return pd.DataFrame({
        "strategy": slot(d["buy"]),
        "equal_weight_intraday": slot(True),
        "momentum_5d": slot(d["return_5"] > 0),
        "cash": 0.0,
        "trades": d["buy"].astype(int).groupby(d["next_date"]).sum(),
    }).sort_index()


def perf(r):
    r = r.dropna()
    if len(r) < 2:
        return dict(total_return=np.nan, ann_return=np.nan, ann_vol=np.nan, sharpe=np.nan, max_drawdown=np.nan)
    curve = (1 + r).cumprod()
    return {
        "total_return": float(curve.iloc[-1] - 1),
        "ann_return": float(curve.iloc[-1] ** (252 / len(r)) - 1),
        "ann_vol": float(r.std() * np.sqrt(252)),
        "sharpe": float(r.mean() / r.std() * np.sqrt(252)) if r.std() > 0 else 0.0,
        "max_drawdown": float(min(0.0, (curve / curve.cummax() - 1).min())),
    }


def pick_threshold(pdf):
    # same rule as the baseline: highest validation log growth, cash is a candidate, a threshold needs MIN_TRADES trades
    best, best_growth = None, 0.0
    for t in THRESHOLDS:
        bt = backtest(pdf, t)
        growth = float(np.log1p(bt["strategy"]).sum())
        if bt["trades"].sum() >= MIN_TRADES and growth > best_growth:
            best, best_growth = float(t), growth
    return best


# COMMAND ----------

results, preds, models, chosen = [], {}, {}, {}
for set_name, cols in FEATURE_SETS.items():
    for cls, grid in [(RF, RF_GRID), (XGB, XGB_GRID)]:
        # each variant is tuned on validation by AUC, then its threshold by validation growth, like the baseline
        fits = []
        for params in grid:
            m = cls(cols, **params).fit(split["train"])
            fits.append((auc_eval.evaluate(m.predict(split["validation"])), params, m))
        val_auc, best, model = max(fits, key=lambda x: x[0])
        thr = pick_threshold(collect(model.predict(split["validation"])))
        print(f"{cls.name} {set_name}: depth {best}, val auc {val_auc:.4f}, policy", "cash" if thr is None else f"prob > {thr}")
        pred = model.predict(split["test"])
        pdf = collect(pred)
        bt = backtest(pdf, thr)
        row = {"source": "this pipeline", "model": cls.name, "features": set_name, "params": str(best), "val_auc": val_auc,
               "policy": "cash" if thr is None else f"prob > {thr}", **classification_metrics(pred),
               "always_up_accuracy": float(pdf[LABEL].mean())}
        row.update({f"test_{k}": v for k, v in perf(bt["strategy"]).items()})
        row["trades"] = int(bt["trades"].sum())
        results.append(row)
        preds[(cls.name, set_name)] = (pdf, bt)
        models[(cls.name, set_name)] = model
        chosen[(cls.name, set_name)] = thr

res = pd.DataFrame(results)
bench = {k: perf(bt[k]) for k in ["cash", "equal_weight_intraday", "momentum_5d"]}

# COMMAND ----------

# the baseline random forest regressor's test results, read from the tables its 04_model_comparison wrote
baseline_daily = None
try:
    bd = spark.table(gold(f"{BASELINE_RUN_ID}_daily_portfolio")).toPandas()
    bd["date"] = pd.to_datetime(bd["date"])
    baseline_daily = bd.pivot_table(index="date", columns="strategy", values="net_return").sort_index()
    for name in baseline_daily.columns:
        r = perf(baseline_daily[name])
        trades = int(bd.loc[bd["strategy"] == name, "trades"].sum())
        if name in bench:  # same baseline computed twice, the totals should match if rows and rules line up
            print(f"check {name}: baseline {r['total_return']:.4f} vs this pipeline {bench[name]['total_return']:.4f}")
            continue
        results.append({"source": "baseline 04", "model": "random_forest_regressor", "features": name,
                        **{f"test_{k}": v for k, v in r.items()}, "trades": trades})
    try:  # the baseline's AUC, scoring its predicted return as the ranking
        bp = spark.table(gold(f"{BASELINE_RUN_ID}_predictions")).withColumn(LABEL, (F.col("target_return") > 0).cast("double"))
        vcol = "variant" if "variant" in bp.columns else "strategy"
        for v in [r[vcol] for r in bp.select(vcol).distinct().collect()]:
            auc = BinaryClassificationEvaluator(labelCol=LABEL, rawPredictionCol="prediction").evaluate(bp.filter(F.col(vcol) == v))
            for row in results:
                if row["source"] == "baseline 04" and row["features"] == v:
                    row["auc"] = auc
    except Exception as e:
        print("baseline predictions not read:", type(e).__name__, str(e)[:100])
except Exception as e:
    print("baseline tables not found, set BASELINE_RUN_ID in signal_config.py:", type(e).__name__, str(e)[:100])

res = pd.DataFrame(results)
pd.set_option("display.width", 250)
print(res.drop(columns=["params"], errors="ignore").to_string(index=False))
print(pd.DataFrame(bench).T.to_string())
res_out = res.copy()
for c in ["source", "model", "features", "params", "policy"]:
    res_out[c] = res_out[c].fillna("").astype(str)
to_spark(res_out).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(gold("signal_model_results"))

# test predictions for every variant, one row per ticker per day
out = []
for (name, fs), (pdf, _) in preds.items():
    thr = chosen[(name, fs)]
    out.append(pdf.assign(model=name, features=fs, buy=0 if thr is None else (pdf["prob"] > thr).astype(int)))
out = pd.concat(out)
out["date"], out["next_date"] = out["date"].dt.date, out["next_date"].dt.date
to_spark(out).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(gold("signal_test_predictions"))

# COMMAND ----------

from sklearn.metrics import confusion_matrix, roc_curve

style = {"market": ":", "market_reports_news": "--", "plus_embeddings": "-"}
color = {"random_forest": "tab:blue", "xgboost": "tab:orange"}

fig, ax = plt.subplots(figsize=(6.5, 5.5))
for (name, fs), (pdf, _) in preds.items():
    fpr, tpr, _ = roc_curve(pdf[LABEL], pdf["prob"])
    auc = res.query("model == @name and features == @fs")["auc"].iloc[0]
    ax.plot(fpr, tpr, ls=style[fs], color=color[name], label=f"{name} {fs} ({auc:.3f})")
ax.plot([0, 1], [0, 1], "k-", lw=0.8)
ax.set(xlabel="false positive rate", ylabel="true positive rate", title="ROC, test Jan to Nov 2023")
ax.legend(fontsize=7)
fig.tight_layout()
fig.savefig(f"{FIG_DIR}/roc_test.png", dpi=150)

fig, axes = plt.subplots(1, 2, figsize=(9, 4))
for ax, name in zip(axes, ["random_forest", "xgboost"]):
    pdf, thr = preds[(name, "plus_embeddings")][0], chosen[(name, "plus_embeddings")]
    cm = confusion_matrix(pdf[LABEL], (pdf["prob"] > (thr if thr is not None else 1.0)).astype(int), labels=[0, 1])
    ax.imshow(cm, cmap="Blues")
    for (i, j), v in np.ndenumerate(cm):
        ax.text(j, i, f"{v:,}", ha="center", va="center")
    ax.set(xticks=[0, 1], yticks=[0, 1], xticklabels=["no buy", "buy"], yticklabels=["down", "up"], xlabel="predicted",
           ylabel="actual", title=f"{name} plus_embeddings, " + ("cash" if thr is None else f"prob > {thr}"))
    ax.title.set_fontsize(9)
fig.tight_layout()
fig.savefig(f"{FIG_DIR}/confusion_test.png", dpi=150)

group_color = lambda c: ("tab:blue" if c in MARKET_FEATURES else "tab:green" if c in REPORT_FEATURES  # noqa: E731
                         else "tab:orange" if c in NEWS_FEATURES else "tab:purple")
fig, axes = plt.subplots(1, 2, figsize=(11, 6))
for ax, name in zip(axes, ["random_forest", "xgboost"]):
    imp = pd.Series(models[(name, "plus_embeddings")].importances()).sort_values().tail(20)
    ax.barh(imp.index, imp.values, color=[group_color(c) for c in imp.index])
    ax.set(title=f"{name} top 20 (blue market, green reports, orange news, purple embeddings)", xlabel="importance")
    ax.title.set_fontsize(8)
fig.tight_layout()
fig.savefig(f"{FIG_DIR}/feature_importance.png", dpi=150)

fig, ax = plt.subplots(figsize=(11, 5.5))
for (name, fs), (_, bt) in preds.items():
    ax.plot((1 + bt["strategy"]).cumprod(), ls=style[fs], color=color[name], label=f"{name} {fs}")
if baseline_daily is not None:
    for v, c in zip([x for x in baseline_daily.columns if x not in bench], ["#2ca02c", "#98df8a", "#006400"]):
        ax.plot((1 + baseline_daily[v].reindex(bt.index).fillna(0)).cumprod(), color=c, lw=1.2, label=f"baseline RF regressor {v}")
ax.plot((1 + bt["equal_weight_intraday"]).cumprod(), color="gray", label="buy every stock daily, open to close")
ax.plot((1 + bt["momentum_5d"]).cumprod(), color="tab:brown", ls="-.", label="5 day momentum")
ax.axhline(1.0, color="black", lw=1, label="cash")
ax.set(ylabel="growth of $1", title=f"test Jan to Nov 2023, next session open to close, {COST_BPS_PER_SIDE:g} bps per side")
ax.legend(fontsize=7, ncol=2)
fig.tight_layout()
fig.savefig(f"{FIG_DIR}/backtest_test.png", dpi=150)
print("figures in", os.path.abspath(FIG_DIR))