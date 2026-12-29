"""Score every claim with the champion model and write gold.claim_severity_predictions."""

import argparse
import os
import sys

import mlflow
import numpy as np
import pandas as pd
from mlflow.tracking import MlflowClient
from pyspark.sql import SparkSession

parser = argparse.ArgumentParser()
parser.add_argument("--catalog", required=True)
parser.add_argument("--code-dir", default=os.getcwd(), help="folder that holds features.py")
args = parser.parse_args()
sys.path.insert(0, args.code_dir)
from features import FEATURE_COLUMNS, feature_sql  # noqa: E402

catalog = args.catalog
model_name = f"{catalog}.ml.claim_severity"

spark = SparkSession.builder.getOrCreate()
mlflow.set_registry_uri("databricks-uc")
version = MlflowClient().get_model_version_by_alias(model_name, "champion").version
model = mlflow.pyfunc.load_model(f"models:/{model_name}@champion")

df = spark.sql(feature_sql(catalog)).toPandas()
pred = np.expm1(model.predict(df[FEATURE_COLUMNS]))
out = pd.DataFrame(
    {
        "claim_id": df["claim_id"],
        "claim_type": df["claim_type"],
        "status": df["status"],
        "actual_amount": df["claim_amount"],
        "predicted_amount": np.round(pred, 2),
        "model_version": str(version),
    }
)
out["abs_error"] = (out["actual_amount"] - out["predicted_amount"]).abs().round(2)
out["scored_at"] = pd.Timestamp.now(tz="UTC").tz_localize(None)

(
    spark.createDataFrame(out)
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{catalog}.gold.claim_severity_predictions")
)
print(f"scored {len(out)} claims with {model_name} version {version}")
