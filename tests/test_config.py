import pytest

from insurance_lakehouse.config import Settings


def test_table_name():
    assert Settings().table("silver", "claims") == "insurance_dev.silver.claims"


def test_unknown_layer_raises():
    with pytest.raises(ValueError):
        Settings().table("platinum", "claims")


def test_landing_path():
    assert Settings().landing_path("claims") == "/Volumes/insurance_dev/bronze/landing_vol/claims"
