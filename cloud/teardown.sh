#!/usr/bin/env bash
# teardown.sh — tears down all cloud resources created for this demo:
#   - ECS Fargate cluster running Polaris + Caddy
#   - Security group
#   - Clears CATALOG_URI from .env.cloud
# IAM roles and Snowflake objects are listed at the end but not deleted
# automatically (IAM roles may have been pre-created by your org; Snowflake
# objects require running SQL in Snowsight or via the CLI).
#
# Usage:
#   ./cloud/teardown.sh

set -euo pipefail

log() { echo "[$(date '+%H:%M:%S')] $*"; }

ENV_FILE="$(dirname "$0")/../.env.cloud"
if [[ ! -f "$ENV_FILE" ]]; then
  echo "Error: .env.cloud not found."
  exit 1
fi

_TMP_ENV=$(mktemp)
grep -v '^\s*#' "$ENV_FILE" | grep -v '^\s*$' > "$_TMP_ENV"
set -a
# shellcheck disable=SC1090
source "$_TMP_ENV"
set +a
rm -f "$_TMP_ENV"

: "${AWS_REGION:?AWS_REGION is required in .env.cloud}"

CLUSTER_NAME="iceberg-eq-deletes-converter"
SERVICE_NAME="polaris"
TASK_FAMILY="iceberg-eq-deletes-converter"

log "=== Tearing down cloud resources (region: $AWS_REGION) ==="

# Scale down and delete service
log "Removing ECS service..."
aws ecs update-service \
  --cluster "$CLUSTER_NAME" --service "$SERVICE_NAME" --desired-count 0 \
  --region "$AWS_REGION" >/dev/null 2>&1 || true
aws ecs delete-service \
  --cluster "$CLUSTER_NAME" --service "$SERVICE_NAME" --force \
  --region "$AWS_REGION" >/dev/null 2>&1 || true

# Wait for the service to fully drain before deleting the cluster.
# delete-cluster fails silently if any service or task is still active.
log "Waiting for service to drain..."
aws ecs wait services-inactive \
  --cluster "$CLUSTER_NAME" --services "$SERVICE_NAME" \
  --region "$AWS_REGION" 2>/dev/null || true

# Deregister task definitions
log "Deregistering task definitions..."
TASK_DEFS=$(aws ecs list-task-definitions \
  --family-prefix "$TASK_FAMILY" \
  --query "taskDefinitionArns[]" --output text \
  --region "$AWS_REGION" 2>/dev/null || true)
for td in $TASK_DEFS; do
  aws ecs deregister-task-definition \
    --task-definition "$td" \
    --region "$AWS_REGION" >/dev/null
done

# Delete cluster
log "Deleting ECS cluster..."
aws ecs delete-cluster \
  --cluster "$CLUSTER_NAME" \
  --region "$AWS_REGION" >/dev/null 2>&1 || true

# Delete security group (may fail if ENIs are still attached — retry after a moment)
log "Removing security group..."
SG_ID=$(aws ec2 describe-security-groups \
  --filters "Name=group-name,Values=iceberg-eq-deletes-converter-sg" \
  --query "SecurityGroups[0].GroupId" --output text \
  --region "$AWS_REGION" 2>/dev/null || true)
if [[ -n "$SG_ID" && "$SG_ID" != "None" ]]; then
  sleep 10  # wait for ENIs to detach
  aws ec2 delete-security-group \
    --group-id "$SG_ID" \
    --region "$AWS_REGION" >/dev/null 2>&1 || \
    echo "  Warning: could not delete $SG_ID — ENIs may still be detaching. Run again in a minute."
fi

# Delete demo data from S3 (written under the demo/ prefix by the Iceberg catalog)
# Only the demo/ prefix is removed — the bucket itself is left intact.
log "Removing demo data from s3://${S3_BUCKET}/demo/ ..."
aws s3 rm "s3://${S3_BUCKET}/demo/" --recursive --region "$AWS_REGION" 2>&1 | \
  tail -1 | sed 's/^/  /'
log "  S3 cleanup done."

echo ""
log "=== Done ==="

# Clear CATALOG_URI — the old IP is gone, deploy-polaris.sh will write a new one
sed -i.bak "s|^CATALOG_URI=.*|CATALOG_URI=|" "$ENV_FILE" && rm -f "${ENV_FILE}.bak"
echo "  CATALOG_URI cleared in .env.cloud"

# ── IAM roles ─────────────────────────────────────────────────────────────────
# If deploy-polaris.sh auto-created the roles (ARN in .env.cloud matches our
# known role names), delete them automatically. If the user provided custom ARNs,
# print instructions instead.

AUTO_EXEC_ROLE="iceberg-eq-deletes-converter-exec"
AUTO_TASK_ROLE="iceberg-eq-deletes-converter-task"

_delete_role() {
  local ROLE_NAME="$1" POLICY_ARN="${2:-}" INLINE_POLICY="${3:-}"
  if [[ -n "$POLICY_ARN" ]]; then
    aws iam detach-role-policy --role-name "$ROLE_NAME" --policy-arn "$POLICY_ARN" >/dev/null 2>&1 || true
  fi
  if [[ -n "$INLINE_POLICY" ]]; then
    aws iam delete-role-policy --role-name "$ROLE_NAME" --policy-name "$INLINE_POLICY" >/dev/null 2>&1 || true
  fi
  aws iam delete-role --role-name "$ROLE_NAME" >/dev/null 2>&1 || true
}

echo ""
if [[ "${ECS_TASK_EXECUTION_ROLE_ARN:-}" == *"/$AUTO_EXEC_ROLE" ]]; then
  log "Deleting auto-created IAM exec role ($AUTO_EXEC_ROLE)..."
  _delete_role "$AUTO_EXEC_ROLE" \
    "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
else
  echo "Skipping exec role deletion (user-provided or not set)."
  [[ -n "${ECS_TASK_EXECUTION_ROLE_ARN:-}" ]] && \
    echo "  To delete manually: aws iam delete-role --role-name ${ECS_TASK_EXECUTION_ROLE_ARN##*/}"
fi

if [[ "${ECS_TASK_ROLE_ARN:-}" == *"/$AUTO_TASK_ROLE" ]]; then
  log "Deleting auto-created IAM task role ($AUTO_TASK_ROLE)..."
  _delete_role "$AUTO_TASK_ROLE" "" "s3-access"
else
  echo "Skipping task role deletion (user-provided or not set)."
  [[ -n "${ECS_TASK_ROLE_ARN:-}" ]] && \
    echo "  To delete manually: aws iam delete-role --role-name ${ECS_TASK_ROLE_ARN##*/}"
fi

# Also clear the role ARNs from .env.cloud so next deploy creates fresh ones
sed -i.bak "s|^ECS_TASK_EXECUTION_ROLE_ARN=.*|ECS_TASK_EXECUTION_ROLE_ARN=|" "$ENV_FILE" && rm -f "${ENV_FILE}.bak"
sed -i.bak "s|^ECS_TASK_ROLE_ARN=.*|ECS_TASK_ROLE_ARN=|" "$ENV_FILE" && rm -f "${ENV_FILE}.bak"

echo ""
echo "To remove Snowflake objects (run in Snowsight or via snow sql):"
echo "  USE ROLE ACCOUNTADMIN;"
echo "  DROP DATABASE  IF EXISTS iceberg_eq_deletes_converter_db;"
echo "  DROP INTEGRATION IF EXISTS iceberg_eq_deletes_converter_catalog;"
