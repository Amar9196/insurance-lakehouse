"""Train the claim severity model, track it in MLflow and register it in Unity Catalog.

The target is log(1 + claim amount) because amounts are right-skewed. Quality is measured with
5-fold cross-validation and compared with a baseline that predicts the geometric mean (the mean on
the log scale). The current champion's recipe is re-scored on the same folds and data, and the new
model version gets the alias `champion` when no champion exists yet, or when its cross-validated
MAE is strictly lower than that re-scored value (and the baseline's). With an identical recipe the
two tie, so the version is promoted to refresh the model on newer data. The metrics row, with its
`promoted` flag, is written before the alias moves.
"""

import argparse
import os
import sys

import mlflow
import numpy as np
from mlflow.exceptions import MlflowException
from mlflow.models import infer_signature
from mlflow.tracking import MlflowClient
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from sklearn.model_selection import KFold

parser = argparse.ArgumentParser()
parser.add_argument("--catalog", required=True)
parser.add_argument("--code-dir", default=os.getcwd(), help="folder that holds features.py")
args = parser.parse_args()
sys.path.insert(0, args.code_dir)
from features import FEATURE_COLUMNS, TARGET, feature_sql  # noqa: E402
from modeling import (  # noqa: E402
    build_candidates,
    champion_estimator,
    cv_scores,
    logged_params,
    metrics_row,
    require_training_rows,
    same_recipe,
)
from promotion import is_alias_not_found, should_promote  # noqa: E402

catalog = args.catalog
model_name = f"{catalog}.ml.claim_severity"
N_SPLITS = 5

spark = SparkSession.builder.getOrCreate()
df = spark.sql(feature_sql(catalog)).toPandas()
require_training_rows(len(df), N_SPLITS)
X, y_raw = df[FEATURE_COLUMNS], df[TARGET].to_numpy()
y = np.log1p(y_raw)
print(f"training rows: {len(df)}")


candidates = build_candidates()

mlflow.set_registry_uri("databricks-uc")
mlflow.set_experiment("/Shared/insurance-lakehouse-claim-severity")
cv = KFold(n_splits=N_SPLITS, shuffle=True, random_state=7)

scores = cv_scores(candidates, X, y, y_raw, cv)
improvement = scores["baseline_mean"]["cv_mae"] - scores["gradient_boosting"]["cv_mae"]
client = MlflowClient()
champion_cv_mae = None
champion_same_recipe = False
try:
    champion_mv = client.get_model_version_by_alias(model_name, "champion")
    has_champion = True
except MlflowException as exc:
    if not is_alias_not_found(exc):
        raise
    has_champion = False
if has_champion:
    # Re-score the champion's recipe on today's data with the same folds as the candidate.
    champion_params = client.get_run(champion_mv.run_id).data.params
    champion_same_recipe = same_recipe(champion_params)
    champion_cv_mae = cv_scores(
        {"champion": champion_estimator(champion_params)}, X, y, y_raw, cv
    )["champion"]["cv_mae"]
    print(f"champion version {champion_mv.version} re-scored cv_mae {champion_cv_mae}")
new_cv_mae = scores["gradient_boosting"]["cv_mae"]
promote = should_promote(
    new_cv_mae, champion_cv_mae, has_champion, scores["baseline_mean"]["cv_mae"],
    same_recipe=champion_same_recipe,
)
with mlflow.start_run(run_name="gradient_boosting") as run:
    # Log the recipe that was fitted: champion_estimator rebuilds it from these params.
    mlflow.log_params(logged_params(len(df)))
    for name, m in scores.items():
        mlflow.log_metrics({f"{name}_{k}": v for k, v in m.items()})
    mlflow.log_metric("cv_mae_improvement_vs_baseline", improvement)
    if has_champion:
        mlflow.log_metric("champion_rescored_cv_mae", champion_cv_mae)
    final = candidates["gradient_boosting"].fit(X, y)
    signature = infer_signature(X, final.predict(X))
    info = mlflow.sklearn.log_model(
        final, "model", signature=signature, input_example=X.head(5),
        registered_model_name=model_name,
    )
version = info.registered_model_version
# Record the evaluation before the alias moves: a failure after this write leaves a recorded
# version and no lock-out. The dashboard reads the latest promoted row.
(
    spark.createDataFrame(
        [metrics_row(version, len(df), scores, promote)],
        "model_version string, training_rows int, baseline_cv_mae double, "
        "model_cv_mae double, improvement_pct double, promoted boolean",
    )
    .withColumn("trained_at", F.current_timestamp())
    .write.mode("append")
    .option("mergeSchema", "true")
    .saveAsTable(f"{catalog}.ml.claim_severity_metrics")
)
if promote:
    client.set_registered_model_alias(model_name, "champion", version)
    print(f"alias champion -> version {version}")
else:
    print(f"version {version} not promoted: it does not beat the champion and the baseline")
