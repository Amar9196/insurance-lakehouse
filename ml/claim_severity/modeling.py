"""Pure modeling helpers shared by train.py and score.py. No MLflow or Spark imports."""
from __future__ import annotations

import numpy as np
import pandas as pd
from features import CATEGORICAL, NUMERIC
from sklearn.compose import ColumnTransformer
from sklearn.dummy import DummyRegressor
from sklearn.ensemble import GradientBoostingRegressor
from sklearn.metrics import mean_absolute_error
from sklearn.model_selection import cross_val_predict
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder

GB_PARAMS = {"n_estimators": 150, "max_depth": 2, "learning_rate": 0.05, "random_state": 7}


def require_training_rows(n_rows: int, n_splits: int) -> None:
    """Fail with a clear message when there are too few claims to cross-validate."""
    if n_rows < n_splits:
        raise ValueError(
            f"{n_rows} training rows is fewer than the {n_splits} cross-validation folds. "
            "Run the batch job first so gold.fact_claim has claims that join to their policy, "
            "vehicle, agent and customer."
        )


def build_pipeline(estimator):
    prep = ColumnTransformer(
        [
            ("cat", OneHotEncoder(handle_unknown="ignore"), CATEGORICAL),
            ("num", "passthrough", NUMERIC),
        ]
    )
    return Pipeline([("prep", prep), ("model", estimator)])


def build_candidates() -> dict:
    return {
        "baseline_mean": build_pipeline(DummyRegressor(strategy="mean")),
        "gradient_boosting": build_pipeline(GradientBoostingRegressor(**GB_PARAMS)),
    }


def cv_scores(candidates: dict, X, y, y_raw, cv) -> dict:
    """Cross-validated MAE and median absolute error on the original amount scale."""
    scores = {}
    for name, est in candidates.items():
        pred = np.expm1(cross_val_predict(est, X, y, cv=cv))
        scores[name] = {
            "cv_mae": float(mean_absolute_error(y_raw, pred)),
            "cv_median_abs_error": float(np.median(np.abs(y_raw - pred))),
        }
        print(name, scores[name])
    return scores


_PARAM_TYPES = {"n_estimators": int, "max_depth": int, "learning_rate": float}


def _recipe(run_params: dict) -> dict:
    """GB_PARAMS overlaid with the hyperparameters logged on an MLflow run (strings cast back)."""
    unknown = set(run_params) - set(_PARAM_TYPES) - {"rows"}
    if unknown:
        raise ValueError(f"unknown champion run params: {sorted(unknown)}")
    params = dict(GB_PARAMS)
    for key, cast in _PARAM_TYPES.items():
        if key in run_params:
            params[key] = cast(run_params[key])
    return params


def champion_estimator(run_params: dict):
    """Untrained pipeline with the champion's recipe, built from its logged MLflow run params."""
    return build_pipeline(GradientBoostingRegressor(**_recipe(run_params)))


def logged_params(rows: int) -> dict:
    """Hyperparameters logged on the MLflow run. `_recipe` reads exactly these keys back."""
    return {**{key: GB_PARAMS[key] for key in _PARAM_TYPES}, "rows": rows}


def same_recipe(run_params: dict) -> bool:
    """True when the champion's logged hyperparameters equal the current GB_PARAMS."""
    return _recipe(run_params) == GB_PARAMS


def metrics_row(version, rows: int, scores: dict, promoted: bool) -> tuple:
    """The row appended to <catalog>.ml.claim_severity_metrics."""
    baseline = scores["baseline_mean"]["cv_mae"]
    model = scores["gradient_boosting"]["cv_mae"]
    return (str(version), rows, baseline, model, 100.0 * (baseline - model) / baseline, promoted)


def predictions_frame(df: pd.DataFrame, pred, version) -> pd.DataFrame:
    """Output of score.py without the scored_at column. `pred` is on the amount scale."""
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
    return out
