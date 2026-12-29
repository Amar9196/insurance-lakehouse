from features import CATEGORICAL, FEATURE_COLUMNS, NUMERIC, TARGET, feature_sql


def test_feature_columns_are_categorical_then_numeric():
    assert FEATURE_COLUMNS == CATEGORICAL + NUMERIC
    assert not set(CATEGORICAL) & set(NUMERIC)


def test_feature_sql_uses_catalog_in_every_table_reference():
    sql = feature_sql("insurance_x")
    for table in ("fact_claim", "dim_policy", "dim_vehicle", "dim_agent", "dim_customer"):
        assert f"insurance_x.gold.{table}" in sql
    assert "insurance_dev" not in sql


def test_feature_sql_selects_every_feature_and_target():
    sql = feature_sql("c")
    for col in [*FEATURE_COLUMNS, TARGET, "claim_id", "status"]:
        assert f"AS {col}" in sql or f" {col}," in sql or f".{col}" in sql, col


def test_feature_sql_joins_current_customer_version_only():
    assert "cu.is_current" in feature_sql("c")
