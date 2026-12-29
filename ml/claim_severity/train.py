"""Train the claim severity model, track it in MLflow and register it in Unity Catalog.

The target is log(1 + claim amount) because amounts are right-skewed. Quality is measured with
5-fold cross-validation and compared with a baseline that always predicts the mean. The new model
version gets the alias `champion` when it beats the baseline, or when no champion exists yet.
"""

import argparse
import os
import sys

import mlflow
import numpy as np
from mlflow.models import infer_signature
from mlflow.tracking import MlflowClient
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from sklearn.compose import ColumnTransformer
from sklearn.dummy import DummyRegressor
from sklearn.ensemble import GradientBoostingRegressor
from sklearn.metrics import mean_absolute_error
from sklearn.model_selection import KFold, cross_val_predict
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder

parser = argparse.ArgumentParser()
parser.add_argument("--catalog", required=True)
parser.add_argument("--code-dir", default=os.getcwd(), help="folder that holds features.py")
args = parser.parse_args()
sys.path.insert(0, args.code_dir)
from features import CATEGORICAL, FEATURE_COLUMNS, NUMERIC, TARGET, feature_sql  # noqa: E402

catalog = args.catalog
model_name = f"{catalog}.ml.claim_severity"

spark = SparkSession.builder.getOrCreate()
df = spark.sql(feature_sql(catalog)).toPandas()
X, y_raw = df[FEATURE_COLUMNS], df[TARGET].to_numpy()
y = np.log1p(y_raw)
print(f"training rows: {len(df)}")


def pipeline(estimator):
    prep = ColumnTransformer(
        [
            ("cat", OneHotEncoder(handle_unknown="ignore"), CATEGORICAL),
            ("num", "passthrough", NUMERIC),
        ]
    )
    return Pipeline([("prep", prep), ("model", estimator)])


candidates = {
    "baseline_mean": pipeline(DummyRegressor(strategy="mean")),
    "gradient_boosting": pipeline(
        GradientBoostingRegressor(n_estimators=150, max_depth=2, learning_rate=0.05, random_state=7)
    ),
}

mlflow.set_registry_uri("databricks-uc")
mlflow.set_experiment("/Shared/insurance-lakehouse-claim-severity")
cv = KFold(n_splits=5, shuffle=True, random_state=7)

scores = {}
for name, est in candidates.items():
    pred = np.expm1(cross_val_predict(est, X, y, cv=cv))
    scores[name] = {
        "cv_mae": float(mean_absolute_error(y_raw, pred)),
        "cv_median_abs_error": float(np.median(np.abs(y_raw - pred))),
    }
    print(name, scores[name])

improvement = scores["baseline_mean"]["cv_mae"] - scores["gradient_boosting"]["cv_mae"]

with mlflow.start_run(run_name="gradient_boosting") as run:
    mlflow.log_params({"n_estimators": 150, "max_depth": 2, "learning_rate": 0.05, "rows": len(df)})
    for name, m in scores.items():
        mlflow.log_metrics({f"{name}_{k}": v for k, v in m.items()})
    mlflow.log_metric("cv_mae_improvement_vs_baseline", improvement)
    final = candidates["gradient_boosting"].fit(X, y)
    signature = infer_signature(X, final.predict(X))
    info = mlflow.sklearn.log_model(
        final, "model", signature=signature, input_example=X.head(5),
        registered_model_name=model_name,
    )

client = MlflowClient()
version = info.registered_model_version
has_champion = True
try:
    client.get_model_version_by_alias(model_name, "champion")
except Exception:
    has_champion = False
if improvement > 0 or not has_champion:
    client.set_registered_model_alias(model_name, "champion", version)
    print(f"alias champion -> version {version}")
else:
    print(f"version {version} not promoted: it does not beat the baseline")

# Keep the evaluation next to the model so the dashboard can show it.
metrics_row = [
    (
        str(version),
        len(df),
        scores["baseline_mean"]["cv_mae"],
        scores["gradient_boosting"]["cv_mae"],
        100.0 * improvement / scores["baseline_mean"]["cv_mae"],
    )
]
(
    spark.createDataFrame(
        metrics_row,
        "model_version string, training_rows int, baseline_cv_mae double, "
        "model_cv_mae double, improvement_pct double",
    )
    .withColumn("trained_at", F.current_timestamp())
    .write.mode("append")
    .saveAsTable(f"{catalog}.ml.claim_severity_metrics")
)
