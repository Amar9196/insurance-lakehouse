"""Every dataset query of dashboards/insurance_kpis.lvdash.json runs on the live warehouse."""
import pytest

from acceptance.helpers import dashboard_datasets, is_missing_table, probe_sql, run_sql

DATASETS = dashboard_datasets()
BATCH = {"ds_loss", "ds_freq", "ds_sev", "ds_dq"}
ML = {"ds_pred", "ds_metrics"}
MONITORING = {"ds_health", "ds_jobruns"}  # need monitoring/01_health_views.sql
STREAMING = {"ds_rt", "ds_fraud", "ds_quar"}  # need the stream pipeline, out of scope here


def test_dataset_names_are_all_classified():
    assert set(DATASETS) == BATCH | ML | MONITORING | STREAMING


@pytest.mark.parametrize("name", sorted(DATASETS))
def test_dataset_query(name, request, w, warehouse_id, catalog):
    request.getfixturevalue("ml_run" if name in ML else "batch_run")
    try:
        # catalog and schema match dataset_catalog / dataset_schema in resources/dashboard.yml
        rows = run_sql(w, warehouse_id, probe_sql(DATASETS[name]), catalog=catalog, schema="gold")
    except RuntimeError as exc:
        if name in STREAMING and is_missing_table(exc):
            pytest.skip(f"{name}: streaming table not deployed (stream pipeline is out of scope)")
        if name in MONITORING and is_missing_table(exc):
            pytest.skip(f"{name}: apply monitoring/01_health_views.sql first")
        raise
    if name in BATCH | ML:
        assert len(rows) >= 1
