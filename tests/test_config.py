import pytest

from insurance_lakehouse.config import Settings


def test_table_name():
    assert Settings().table("silver", "claims") == "insurance_dev.silver.claims"


def test_unknown_layer_raises():
    with pytest.raises(ValueError):
        Settings().table("platinum", "claims")


def test_landing_path():
    assert Settings().landing_path("claims") == "/Volumes/insurance_dev/bronze/landing_vol/claims"


def test_table_for_every_layer():
    from insurance_lakehouse.config import LAYERS

    for layer in LAYERS:
        assert Settings(catalog="c").table(layer, "t") == f"c.{layer}.t"


def test_landing_path_follows_catalog_and_volume():
    s = Settings(catalog="insurance_prod", landing_volume="raw.vol")
    assert s.landing_path("claims") == "/Volumes/insurance_prod/raw/vol/claims"


def test_settings_is_frozen():
    import dataclasses

    with pytest.raises(dataclasses.FrozenInstanceError):
        Settings().catalog = "other"
