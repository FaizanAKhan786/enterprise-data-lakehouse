#!/usr/bin/env bash
set -euo pipefail

RESOURCE_GROUP="${1:?Usage: $0 <resource_group> <factory_name> [env]}"
FACTORY_NAME="${2:?Usage: $0 <resource_group> <factory_name> [env]}"
ENVIRONMENT="${3:-dev}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "Deploying Azure Data Factory artifacts to ${FACTORY_NAME} (${ENVIRONMENT})..."

for f in "${SCRIPT_DIR}"/linked_services/*.json; do
  name="$(basename "${f}" .json)"
  az datafactory linked-service create --resource-group "${RESOURCE_GROUP}" --factory-name "${FACTORY_NAME}" --linked-service-name "${name}" --properties "@${f}" >/dev/null
done

for f in "${SCRIPT_DIR}"/datasets/*.json; do
  name="$(basename "${f}" .json)"
  az datafactory dataset create --resource-group "${RESOURCE_GROUP}" --factory-name "${FACTORY_NAME}" --dataset-name "${name}" --properties "@${f}" >/dev/null
done

for f in "${SCRIPT_DIR}"/pipelines/*.json; do
  name="$(basename "${f}" .json)"
  az datafactory pipeline create --resource-group "${RESOURCE_GROUP}" --factory-name "${FACTORY_NAME}" --pipeline-name "${name}" --properties "@${f}" >/dev/null
done

for f in "${SCRIPT_DIR}"/triggers/*.json; do
  name="$(basename "${f}" .json)"
  az datafactory trigger create --resource-group "${RESOURCE_GROUP}" --factory-name "${FACTORY_NAME}" --trigger-name "${name}" --properties "@${f}" >/dev/null
done

echo "ADF deployment complete."
