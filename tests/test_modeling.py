import pytest

pd = pytest.importorskip("pandas")
np = pytest.importorskip("numpy")
pytest.importorskip("sklearn")

from features import CATEGORICAL, FEATURE_COLUMNS, NUMERIC  # noqa: E402
from modeling import (  # noqa: E402
    GB_PARAMS,
    build_candidates,
    build_pipeline,
    champion_estimator,
    cv_scores,
    logged_params,
    metrics_row,
    predictions_frame,
    require_training_rows,
    same_recipe,
)
from sklearn.dummy import DummyRegressor  # noqa: E402
from sklearn.model_selection import KFold  # noqa: E402


def frame(n=40, seed=0):
    rng = np.random.default_rng(seed)
    df = pd.DataFrame(
        {
            "claim_type": rng.choice(["COLLISION", "THEFT"], n),
            "coverage_code": rng.choice(["FULL", "COLL"], n),
            "region": rng.choice(["W", "E"], n),
            "risk_tier": rng.choice(["LOW", "HIGH"], n),
            "marital_status": rng.choice(["M", "S"], n),
            "vehicle_make": rng.choice(["A", "B"], n),
            "vehicle_value": rng.uniform(5000, 40000, n),
            "vehicle_year": rng.integers(2005, 2024, n).astype(float),
            "annual_premium": rng.uniform(500, 2500, n),
        }
    )
    df["claim_amount"] = 500 + df["vehicle_value"] * 0.1 + rng.uniform(0, 300, n)
    return df


def test_build_pipeline_fits_and_ignores_unseen_category():
    df = frame()
    pipe = build_pipeline(DummyRegressor(strategy="mean"))
    pipe.fit(df[FEATURE_COLUMNS], np.log1p(df.claim_amount))
    new = df[FEATURE_COLUMNS].head(2).copy()
    new["claim_type"] = "NEVER_SEEN"
    assert len(pipe.predict(new)) == 2
    prep = pipe.named_steps["prep"]
    assert [t[2] for t in prep.transformers] == [CATEGORICAL, NUMERIC]


def test_build_candidates_names_and_hyperparameters():
    cands = build_candidates()
    assert list(cands) == ["baseline_mean", "gradient_boosting"]
    assert cands["baseline_mean"].named_steps["model"].strategy == "mean"
    gb = cands["gradient_boosting"].named_steps["model"]
    assert (gb.n_estimators, gb.max_depth, gb.learning_rate, gb.random_state) == (150, 2, 0.05, 7)


def test_cv_scores_returns_float_metrics(capsys):
    df = frame()
    y_raw = df.claim_amount.to_numpy()
    scores = cv_scores(
        build_candidates(), df[FEATURE_COLUMNS], np.log1p(y_raw), y_raw,
        KFold(n_splits=3, shuffle=True, random_state=7),
    )
    assert set(scores) == {"baseline_mean", "gradient_boosting"}
    for m in scores.values():
        assert set(m) == {"cv_mae", "cv_median_abs_error"}
        assert all(isinstance(v, float) and v >= 0 for v in m.values())
    assert "baseline_mean" in capsys.readouterr().out


def test_metrics_row_computes_improvement_pct():
    scores = {"baseline_mean": {"cv_mae": 200.0}, "gradient_boosting": {"cv_mae": 150.0}}
    assert metrics_row(7, 123, scores, True) == ("7", 123, 200.0, 150.0, 25.0, True)


def test_metrics_row_negative_improvement_when_model_is_worse():
    scores = {"baseline_mean": {"cv_mae": 100.0}, "gradient_boosting": {"cv_mae": 110.0}}
    assert metrics_row("1", 5, scores, False)[-2] == pytest.approx(-10.0)


def test_metrics_row_carries_promoted_flag_last():
    scores = {"baseline_mean": {"cv_mae": 100.0}, "gradient_boosting": {"cv_mae": 90.0}}
    assert metrics_row(1, 5, scores, False)[-1] is False


def test_champion_estimator_casts_logged_string_params():
    logged = {"n_estimators": "200", "max_depth": "3", "learning_rate": "0.1", "rows": "10"}
    est = champion_estimator(logged)
    model = est.named_steps["model"]
    assert (model.n_estimators, model.max_depth, model.learning_rate) == (200, 3, 0.1)
    assert model.random_state == GB_PARAMS["random_state"]


def test_champion_estimator_defaults_missing_keys_and_rejects_unknown():
    assert champion_estimator({}).named_steps["model"].n_estimators == GB_PARAMS["n_estimators"]
    with pytest.raises(ValueError):
        champion_estimator({"subsample": "0.5"})


def test_same_recipe_true_for_current_params_and_false_when_changed():
    logged = {"n_estimators": "150", "max_depth": "2", "learning_rate": "0.05", "rows": "99"}
    assert same_recipe(logged) is True
    assert same_recipe({}) is True
    assert same_recipe({**logged, "max_depth": "3"}) is False


def test_predictions_frame_columns_rounding_and_abs_error():
    df = pd.DataFrame(
        {"claim_id": ["C1", "C2"], "claim_type": ["THEFT", "COLLISION"], "status": ["OPEN", "PAID"],
         "claim_amount": [1000.0, 250.5]}
    )
    out = predictions_frame(df, np.array([1000.123, 300.0]), 3)
    assert list(out.columns) == [
        "claim_id", "claim_type", "status", "actual_amount", "predicted_amount",
        "model_version", "abs_error",
    ]
    assert out["predicted_amount"].tolist() == [1000.12, 300.0]
    assert out["abs_error"].tolist() == [0.12, 49.5]
    assert set(out["model_version"]) == {"3"}


def test_require_training_rows_rejects_fewer_rows_than_folds():
    with pytest.raises(ValueError, match="3 training rows is fewer than the 5"):
        require_training_rows(3, 5)
    with pytest.raises(ValueError):
        require_training_rows(0, 5)
    require_training_rows(5, 5)  # exactly one row per fold is accepted


def test_logged_params_round_trip_to_the_same_recipe():
    logged = logged_params(42)
    assert logged["rows"] == 42
    assert "random_state" not in logged  # champion_estimator rejects keys it does not know
    # MLflow stores params as strings, so check the round trip the way train.py reads them back.
    as_mlflow = {k: str(v) for k, v in logged.items()}
    assert same_recipe(as_mlflow) is True
    est = champion_estimator(as_mlflow).named_steps["model"]
    assert (est.n_estimators, est.max_depth, est.learning_rate, est.random_state) == (
        150, 2, 0.05, 7
    )


def test_score_loads_the_version_it_resolved_not_the_alias_again():
    # score.py needs a live workspace, so check its source: resolving the alias a second time
    # for load_model would let a promotion between the two calls mislabel model_version.
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "ml/claim_severity/score.py").read_text()
    assert source.count("get_model_version_by_alias") == 1
    assert "@champion" not in source
    assert 'load_model(f"models:/{model_name}/{version}")' in source
