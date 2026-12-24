"""Central naming for Unity Catalog objects and cloud resources."""

from dataclasses import dataclass

LAYERS = ("bronze", "silver", "gold", "ops", "ref")


@dataclass(frozen=True)
class Settings:
    catalog: str = "insurance_dev"
    landing_volume: str = "bronze.landing_vol"
    claim_stream: str = "claim-events"
    telematics_stream: str = "telematics-events"
    watermark: str = "10 minutes"

    def table(self, layer: str, name: str) -> str:
        """Return the fully qualified table name, for example insurance_dev.silver.claims."""
        if layer not in LAYERS:
            raise ValueError(f"Unknown layer '{layer}'. Expected one of {LAYERS}.")
        return f"{self.catalog}.{layer}.{name}"

    def landing_path(self, entity: str) -> str:
        """Return the Unity Catalog volume path for a batch entity."""
        vol_schema, vol_name = self.landing_volume.split(".")
        return f"/Volumes/{self.catalog}/{vol_schema}/{vol_name}/{entity}"
