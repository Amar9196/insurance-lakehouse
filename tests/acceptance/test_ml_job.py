"""The ML job trains a model, records metrics and rewrites the predictions table."""
import math

import pytest
from features import feature_sql

from acceptance.helpers import count, run_result, run_sql, scalar, task_states


def test_train_and_score_tasks_succeed(ml_run):
    run = ml_run["run"]
    assert run_result(run) == "SUCCESS", run.state
    assert task_states(run) == {"train": "SUCCESS", "score": "SUCCESS"}


def test_metrics_table_gets_one_new_row(w, warehouse_id, catalog, ml_ok):
    if not ml_ok["fresh"]:
        pytest.skip("ACCEPTANCE_SKIP_RUN=1: no new run to compare against")
    now = count(w, warehouse_id, f"{catalog}.ml.claim_severity_metrics")
    assert now == ml_ok["before"]["metrics_count"] + 1


def test_latest_metrics_row_is_sane(w, warehouse_id, catalog, ml_ok):
    row = run_sql(
        w, warehouse_id,
        f"SELECT * FROM {catalog}.ml.claim_severity_metrics ORDER BY trained_at DESC LIMIT 1",
    )[0]
    assert float(row["model_cv_mae"]) > 0
    assert float(row["baseline_cv_mae"]) > 0
    assert math.isfinite(float(row["improvement_pct"]))
    assert row["promoted"] in ("true", "false", True, False)
    assert int(row["training_rows"]) > 0


def test_predictions_are_newer_than_before_the_run(w, warehouse_id, catalog, ml_ok):
    if not ml_ok["fresh"]:
        pytest.skip("ACCEPTANCE_SKIP_RUN=1: no new run to compare against")
    before = ml_ok["before"]["max_scored_at"]
    table = f"{catalog}.gold.claim_severity_predictions"
    assert scalar(w, warehouse_id, f"SELECT max(scored_at) FROM {table}") is not None
    if before is not None:
        newer = scalar(
            w, warehouse_id,
            f"SELECT max(scored_at) > CAST('{before}' AS TIMESTAMP) FROM {table}",
        )
        assert newer == "true"


def test_every_claim_is_scored_once(w, warehouse_id, catalog, ml_ok):
    table = f"{catalog}.gold.claim_severity_predictions"
    total = count(w, warehouse_id, table)
    assert total == count(w, warehouse_id, f"({feature_sql(catalog)})")
    assert int(scalar(w, warehouse_id, f"SELECT count(DISTINCT claim_id) FROM {table}")) == total


def test_champion_alias_is_a_recorded_model_version(w, warehouse_id, catalog, ml_ok):
    # The alias may stay on an older version when promotion rejects the new one, but the champion
    # must be a version this pipeline evaluated and recorded in the metrics table.
    version = w.model_versions.get_by_alias(f"{catalog}.ml.claim_severity", "champion").version
    recorded = count(w, warehouse_id, f"{catalog}.ml.claim_severity_metrics",
                     f"model_version = '{version}'")
    assert recorded >= 1


def test_newest_promoted_row_is_the_champion(w, warehouse_id, catalog, ml_ok):
    latest = run_sql(
        w, warehouse_id,
        f"SELECT model_version, promoted FROM {catalog}.ml.claim_severity_metrics "
        "ORDER BY trained_at DESC LIMIT 1",
    )[0]
    if str(latest["promoted"]).lower() != "true":
        pytest.skip("latest run was not promoted")
    champion = w.model_versions.get_by_alias(f"{catalog}.ml.claim_severity", "champion").version
    newest = run_sql(
        w, warehouse_id,
        f"SELECT model_version FROM {catalog}.ml.claim_severity_metrics "
        "WHERE promoted IS NOT FALSE ORDER BY trained_at DESC LIMIT 1",
    )[0]
    assert str(newest["model_version"]) == str(champion)
