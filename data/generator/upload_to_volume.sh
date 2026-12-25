#!/usr/bin/env bash
# Upload generated files to the Unity Catalog landing volume with the Databricks CLI.
# Usage: data/generator/upload_to_volume.sh [local_dir] [catalog]
set -euo pipefail

LOCAL_DIR="${1:-data/generated}"
CATALOG="${2:-insurance_dev}"
TARGET="dbfs:/Volumes/${CATALOG}/bronze/landing_vol"

databricks fs cp --recursive --overwrite "${LOCAL_DIR}" "${TARGET}"
echo "Uploaded ${LOCAL_DIR} to ${TARGET}"
