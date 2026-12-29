#!/usr/bin/env bash
# Upload generated batch files to the Unity Catalog landing volume with the Databricks CLI.
# Only the batch entity folders are uploaded; `events/` (producer file output) is left out.
# Usage: data/generator/upload_to_volume.sh [local_dir] [catalog]
set -euo pipefail

LOCAL_DIR="${1:-data/generated}"
CATALOG="${2:-insurance_dev}"
TARGET="dbfs:/Volumes/${CATALOG}/bronze/landing_vol"
ENTITIES=(agents coverages customers vehicles policies claims claim_payments)

for entity in "${ENTITIES[@]}"; do
  if [ -d "${LOCAL_DIR}/${entity}" ]; then
    databricks fs cp --recursive --overwrite "${LOCAL_DIR}/${entity}" "${TARGET}/${entity}"
  fi
done
echo "Uploaded ${ENTITIES[*]} from ${LOCAL_DIR} to ${TARGET}"
