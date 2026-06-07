#!/usr/bin/env bash
# deploy-polaris.sh — deploys Apache Polaris to ECS Fargate and configures
# the Iceberg catalog. Run this once before starting the demo.
#
# Prerequisites:
#   - AWS CLI installed and configured (aws sts get-caller-identity should work)
#   - .env.cloud exists and is filled in (copy from .env.cloud.example)
#
# What this script does:
#   1. Creates an ECS cluster, security group, and Fargate service running Polaris
#   2. Creates IAM roles if ECS_TASK_EXECUTION_ROLE_ARN / ECS_TASK_ROLE_ARN
#      are not provided (requires iam:CreateRole — see cloud/iam/README.md to
#      pre-create them if your org restricts IAM writes)
#   3. Waits for Polaris to be healthy
#   4. Creates the Iceberg catalog and grants permissions
#   5. Writes CATALOG_URI into .env.cloud
#
# Usage:
#   ./cloud/deploy-polaris.sh

set -euo pipefail

log() { echo "[$(date '+%H:%M:%S')] $*"; }

# ── Load .env.cloud ──────────────────────────────────────────────────────────

ENV_FILE="$(dirname "$0")/../.env.cloud"
if [[ ! -f "$ENV_FILE" ]]; then
  echo "Error: .env.cloud not found."
  echo "  cp .env.cloud.example .env.cloud  then fill in your values."
  exit 1
fi

# Export vars from env file (skip comments and blank lines)
_TMP_ENV=$(mktemp)
grep -v '^\s*#' "$ENV_FILE" | grep -v '^\s*$' > "$_TMP_ENV"
set -a
# shellcheck disable=SC1090
source "$_TMP_ENV"
set +a
rm -f "$_TMP_ENV"

# Unset blank AWS credential/region vars so the SDK credential chain falls back
# to ~/.aws/credentials naturally. Exported empty strings would override the chain.
[[ -z "${AWS_ACCESS_KEY_ID:-}" ]]     && unset AWS_ACCESS_KEY_ID
[[ -z "${AWS_SECRET_ACCESS_KEY:-}" ]] && unset AWS_SECRET_ACCESS_KEY
[[ -z "${AWS_REGION:-}" ]]            && unset AWS_REGION

# ── Validate required vars ───────────────────────────────────────────────────

: "${S3_BUCKET:?S3_BUCKET is required in .env.cloud}"
: "${CATALOG_CREDENTIAL:?CATALOG_CREDENTIAL is required in .env.cloud}"

command -v aws >/dev/null 2>&1 || { echo "Error: aws CLI not found. Install it first."; exit 1; }
command -v python3 >/dev/null 2>&1 || { echo "Error: python3 not found."; exit 1; }

# Resolve AWS credentials — use values from .env.cloud if set, otherwise
# fall back to the local AWS CLI credential chain (~/.aws/credentials, env vars,
# IAM role, etc.). Resolved values are written back to .env.cloud so that
# `docker compose --env-file .env.cloud` injects them into containers.
if [[ -z "${AWS_ACCESS_KEY_ID:-}" ]]; then
  log "AWS credentials not set in .env.cloud — resolving from AWS CLI..."
  RESOLVED_KEY=$(aws configure get aws_access_key_id 2>/dev/null || true)
  RESOLVED_SECRET=$(aws configure get aws_secret_access_key 2>/dev/null || true)
  if [[ -z "$RESOLVED_KEY" ]]; then
    echo "Error: no AWS credentials found."
    echo "Either set AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY in .env.cloud, or configure the AWS CLI."
    exit 1
  fi
  AWS_ACCESS_KEY_ID="$RESOLVED_KEY"
  AWS_SECRET_ACCESS_KEY="$RESOLVED_SECRET"
  # Write resolved credentials to .env.cloud for docker compose
  sed -i.bak "s|^AWS_ACCESS_KEY_ID=.*|AWS_ACCESS_KEY_ID=${AWS_ACCESS_KEY_ID}|" "$ENV_FILE" && rm -f "${ENV_FILE}.bak"
  sed -i.bak "s|^AWS_SECRET_ACCESS_KEY=.*|AWS_SECRET_ACCESS_KEY=${AWS_SECRET_ACCESS_KEY}|" "$ENV_FILE" && rm -f "${ENV_FILE}.bak"
  log "  Credentials resolved from AWS CLI configuration."
fi

# Auto-detect region from bucket location if not set
if [[ -z "${AWS_REGION:-}" ]]; then
  log "AWS_REGION not set — detecting from bucket location..."
  DETECTED=$(aws s3api get-bucket-location \
    --bucket "$S3_BUCKET" \
    --query "LocationConstraint" --output text || true)
  # us-east-1 returns "None" from this API
  if [[ -z "$DETECTED" || "$DETECTED" == "None" ]]; then
    AWS_REGION="us-east-1"
  else
    AWS_REGION="$DETECTED"
  fi
  log "  Detected region: $AWS_REGION"
  # Write it back to .env.cloud so subsequent commands (docker compose) see it
  if grep -q "^AWS_REGION=" "$ENV_FILE"; then
    sed -i.bak "s|^AWS_REGION=.*|AWS_REGION=${AWS_REGION}|" "$ENV_FILE" && rm -f "${ENV_FILE}.bak"
  else
    echo "AWS_REGION=${AWS_REGION}" >> "$ENV_FILE"
  fi
fi

CATALOG_CLIENT_ID="${CATALOG_CREDENTIAL%%:*}"
CATALOG_CLIENT_SECRET="${CATALOG_CREDENTIAL#*:}"

CLUSTER_NAME="iceberg-eq-deletes-converter"
SERVICE_NAME="polaris"
TASK_FAMILY="iceberg-eq-deletes-converter"

log "=== Deploying Polaris to ECS Fargate (bucket: $S3_BUCKET, region: $AWS_REGION) ==="

# ── Default VPC and subnets ──────────────────────────────────────────────────

VPC_ID=$(aws ec2 describe-vpcs \
  --filters "Name=isDefault,Values=true" \
  --query "Vpcs[0].VpcId" --output text \
  --region "$AWS_REGION")

if [[ -z "$VPC_ID" || "$VPC_ID" == "None" ]]; then
  echo "Error: no default VPC found in $AWS_REGION. Create one or set up a VPC manually."
  exit 1
fi

SUBNET_IDS=$(aws ec2 describe-subnets \
  --filters "Name=vpc-id,Values=$VPC_ID" \
  --query "Subnets[*].SubnetId" --output text \
  --region "$AWS_REGION" | tr '\t' ',')

# ── Security group ───────────────────────────────────────────────────────────

SG_NAME="iceberg-eq-deletes-converter-sg"
EXISTING_SG=$(aws ec2 describe-security-groups \
  --filters "Name=group-name,Values=$SG_NAME" "Name=vpc-id,Values=$VPC_ID" \
  --query "SecurityGroups[0].GroupId" --output text \
  --region "$AWS_REGION" 2>/dev/null || true)

if [[ -z "$EXISTING_SG" || "$EXISTING_SG" == "None" ]]; then
  log "Creating security group..."
  SG_ID=$(aws ec2 create-security-group \
    --group-name "$SG_NAME" \
    --description "Polaris REST catalog for iceberg-eq-deletes-converter demo" \
    --vpc-id "$VPC_ID" \
    --query "GroupId" --output text \
    --region "$AWS_REGION")
  log "  Created: $SG_ID"
else
  SG_ID="$EXISTING_SG"
  log "Reusing security group: $SG_ID"
fi

# Idempotently open all required ports (DuplicatePermission errors are swallowed).
# 80/443 are for Caddy (ACME challenge and HTTPS); 8181/8182 for Polaris direct access.
for PORT in 80 443 8181 8182; do
  aws ec2 authorize-security-group-ingress \
    --group-id "$SG_ID" --protocol tcp --port "$PORT" --cidr 0.0.0.0/0 \
    --region "$AWS_REGION" >/dev/null 2>&1 || true
done

# ── IAM roles ────────────────────────────────────────────────────────────────

ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)

# Trust policy for the ECS task execution role (standard ECS trust)
TRUST_POLICY='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ecs-tasks.amazonaws.com"},"Action":"sts:AssumeRole"}]}'

# Trust policy for the Polaris task role: ECS trust + self-assume so Polaris can
# vend subscoped STS credentials to Iceberg clients (credential vending pattern).
# Written to a temp file to avoid bash quoting issues with embedded ARNs.
TASK_ROLE="iceberg-eq-deletes-converter-task"
TASK_ROLE_ARN_FOR_TRUST="arn:aws:iam::${ACCOUNT_ID}:role/${TASK_ROLE}"
_TASK_TRUST_FILE=$(mktemp)
cat > "$_TASK_TRUST_FILE" << TRUST_EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {"Service": "ecs-tasks.amazonaws.com"},
      "Action": "sts:AssumeRole"
    },
    {
      "Effect": "Allow",
      "Principal": {"AWS": "${TASK_ROLE_ARN_FOR_TRUST}"},
      "Action": ["sts:AssumeRole", "sts:TagSession"]
    }
  ]
}
TRUST_EOF

if [[ -z "${ECS_TASK_EXECUTION_ROLE_ARN:-}" ]]; then
  log "Creating ECS task execution role..."
  EXEC_ROLE="iceberg-eq-deletes-converter-exec"
  aws iam create-role \
    --role-name "$EXEC_ROLE" \
    --assume-role-policy-document "$TRUST_POLICY" \
    --region "$AWS_REGION" >/dev/null 2>&1 || true
  aws iam attach-role-policy \
    --role-name "$EXEC_ROLE" \
    --policy-arn arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy \
    --region "$AWS_REGION" >/dev/null 2>&1 || true
  ECS_TASK_EXECUTION_ROLE_ARN="arn:aws:iam::${ACCOUNT_ID}:role/${EXEC_ROLE}"
  log "  Created: $ECS_TASK_EXECUTION_ROLE_ARN"
  sed -i.bak "s|^ECS_TASK_EXECUTION_ROLE_ARN=.*|ECS_TASK_EXECUTION_ROLE_ARN=${ECS_TASK_EXECUTION_ROLE_ARN}|" "$ENV_FILE" && rm -f "${ENV_FILE}.bak"
else
  log "Using provided task execution role: $ECS_TASK_EXECUTION_ROLE_ARN"
fi

if [[ -z "${ECS_TASK_ROLE_ARN:-}" ]]; then
  log "Creating Polaris task role (S3 access)..."
  # IAM rejects a trust policy referencing a principal that doesn't exist yet.
  # Create with simple ECS-only trust first, then update to add self-assume.
  aws iam create-role \
    --role-name "$TASK_ROLE" \
    --assume-role-policy-document "$TRUST_POLICY" \
    --region "$AWS_REGION" >/dev/null 2>&1 || true
  # IAM has eventual consistency — wait for the new role to propagate before
  # referencing it as a principal in its own trust policy, or the update fails
  # with MalformedPolicyDocument ("Invalid principal").
  sleep 10
  # Now the role exists — apply the full trust (ECS + self-assume)
  aws iam update-assume-role-policy \
    --role-name "$TASK_ROLE" \
    --policy-document "file://${_TASK_TRUST_FILE}"
  rm -f "$_TASK_TRUST_FILE"
  S3_POLICY=$(python3 -c "
import json, sys
policy = {
    'Version': '2012-10-17',
    'Statement': [{
        'Effect': 'Allow',
        'Action': ['s3:GetObject','s3:PutObject','s3:DeleteObject','s3:ListBucket','s3:GetBucketLocation'],
        'Resource': ['arn:aws:s3:::${S3_BUCKET}','arn:aws:s3:::${S3_BUCKET}/*']
    }]
}
print(json.dumps(policy))
")
  aws iam put-role-policy \
    --role-name "$TASK_ROLE" \
    --policy-name s3-access \
    --policy-document "$S3_POLICY" \
    --region "$AWS_REGION" >/dev/null 2>&1 || true
  ECS_TASK_ROLE_ARN="arn:aws:iam::${ACCOUNT_ID}:role/${TASK_ROLE}"
  log "  Created: $ECS_TASK_ROLE_ARN"
  sed -i.bak "s|^ECS_TASK_ROLE_ARN=.*|ECS_TASK_ROLE_ARN=${ECS_TASK_ROLE_ARN}|" "$ENV_FILE" && rm -f "${ENV_FILE}.bak"
else
  log "Using provided task role: $ECS_TASK_ROLE_ARN"
fi

# Give IAM a moment to propagate
sleep 5

# ── ECS cluster ──────────────────────────────────────────────────────────────

log "Creating ECS cluster..."
aws ecs create-cluster \
  --cluster-name "$CLUSTER_NAME" \
  --region "$AWS_REGION" >/dev/null 2>&1 || true

# Ensure the ECS service-linked role exists (required on first ECS use in account)
aws iam create-service-linked-role \
  --aws-service-name ecs.amazonaws.com \
  --region "$AWS_REGION" >/dev/null 2>&1 || true
sleep 5

# ── Task definition ──────────────────────────────────────────────────────────

log "Registering task definition..."
CONTAINER_DEF=$(python3 -c "
import json
defn = [
    {
        'name': 'polaris',
        'image': 'apache/polaris:latest',
        'portMappings': [
            {'containerPort': 8181, 'protocol': 'tcp'},
            {'containerPort': 8182, 'protocol': 'tcp'}
        ],
        'environment': [
            {'name': 'POLARIS_BOOTSTRAP_CREDENTIALS', 'value': 'POLARIS,${CATALOG_CLIENT_ID},${CATALOG_CLIENT_SECRET}'},
            {'name': 'polaris.realm-context.realms',  'value': 'POLARIS'},
            {'name': 'quarkus.otel.sdk.disabled',     'value': 'true'},
            {'name': 'AWS_REGION',                    'value': '${AWS_REGION}'}
        ]
    },
    {
        'name': 'caddy',
        'image': 'caddy:2',
        'portMappings': [
            {'containerPort': 80,  'protocol': 'tcp'},
            {'containerPort': 443, 'protocol': 'tcp'}
        ],
        'command': ['sh', '-c',
            'IP=\$(curl -sf https://checkip.amazonaws.com | tr . -); '
            'exec caddy reverse-proxy --from \"\${IP}.sslip.io\" --to localhost:8181'],
        'essential': True
    }
]
print(json.dumps(defn))
")

aws ecs register-task-definition \
  --family "$TASK_FAMILY" \
  --network-mode awsvpc \
  --requires-compatibilities FARGATE \
  --cpu 512 \
  --memory 1024 \
  --execution-role-arn "$ECS_TASK_EXECUTION_ROLE_ARN" \
  --task-role-arn "$ECS_TASK_ROLE_ARN" \
  --container-definitions "$CONTAINER_DEF" \
  --region "$AWS_REGION" >/dev/null

# ── ECS service ──────────────────────────────────────────────────────────────

NETWORK_CONFIG="awsvpcConfiguration={subnets=[$SUBNET_IDS],securityGroups=[$SG_ID],assignPublicIp=ENABLED}"

EXISTING_SERVICE=$(aws ecs describe-services \
  --cluster "$CLUSTER_NAME" --services "$SERVICE_NAME" \
  --query "services[?status=='ACTIVE'].serviceArn" --output text \
  --region "$AWS_REGION" 2>/dev/null || true)

if [[ -z "$EXISTING_SERVICE" || "$EXISTING_SERVICE" == "None" ]]; then
  log "Creating ECS service..."
  aws ecs create-service \
    --cluster "$CLUSTER_NAME" \
    --service-name "$SERVICE_NAME" \
    --task-definition "$TASK_FAMILY" \
    --desired-count 1 \
    --launch-type FARGATE \
    --network-configuration "$NETWORK_CONFIG" \
    --region "$AWS_REGION" >/dev/null
else
  log "Updating existing ECS service..."
  aws ecs update-service \
    --cluster "$CLUSTER_NAME" \
    --service "$SERVICE_NAME" \
    --task-definition "$TASK_FAMILY" \
    --region "$AWS_REGION" >/dev/null
fi

# ── Wait for Polaris to be healthy ───────────────────────────────────────────

log "Waiting for Polaris to be healthy (this takes ~60-90 seconds)..."
aws ecs wait services-stable \
  --cluster "$CLUSTER_NAME" \
  --services "$SERVICE_NAME" \
  --region "$AWS_REGION"

# ── Get public IP ─────────────────────────────────────────────────────────────

TASK_ARN=$(aws ecs list-tasks \
  --cluster "$CLUSTER_NAME" \
  --service-name "$SERVICE_NAME" \
  --query "taskArns[0]" --output text \
  --region "$AWS_REGION")

ENI_ID=$(aws ecs describe-tasks \
  --cluster "$CLUSTER_NAME" \
  --tasks "$TASK_ARN" \
  --query "tasks[0].attachments[0].details[?name=='networkInterfaceId'].value" \
  --output text \
  --region "$AWS_REGION")

PUBLIC_IP=$(aws ec2 describe-network-interfaces \
  --network-interface-ids "$ENI_ID" \
  --query "NetworkInterfaces[0].Association.PublicIp" \
  --output text \
  --region "$AWS_REGION")

SSLIP_DOMAIN="$(echo "$PUBLIC_IP" | tr '.' '-').sslip.io"
CATALOG_URI="https://${SSLIP_DOMAIN}/api/catalog"
log "Polaris is running at: $PUBLIC_IP (will be reachable via $CATALOG_URI)"

# ── Wait for Polaris to be reachable (HTTP management port) ──────────────────
# Port 8182 is the Quarkus management/health port — not proxied by Caddy.
# Checking it first gives us a fast signal that Polaris itself is up before
# waiting for Caddy's cert provisioning.

log "Waiting for Polaris to respond..."
for i in $(seq 1 30); do
  if curl -sf "http://${PUBLIC_IP}:8182/q/health" >/dev/null 2>&1; then
    break
  fi
  sleep 5
done

# ── Wait for Caddy HTTPS (cert provisioning via Let's Encrypt + sslip.io) ────
# Caddy fetches its own public IP at startup, constructs the sslip.io domain,
# and runs an ACME HTTP-01 challenge. This typically takes 5-15 seconds.

log "Waiting for Caddy HTTPS to be ready (cert provisioning takes ~2 minutes)..."
for i in $(seq 1 24); do
  if curl -sf "https://${SSLIP_DOMAIN}" >/dev/null 2>&1; then
    break
  fi
  sleep 5
done

# ── Create Iceberg catalog and grant permissions (all via HTTPS) ──────────────

log "Configuring Iceberg catalog..."

TOKEN=$(curl -sf -X POST "${CATALOG_URI}/v1/oauth/tokens" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "grant_type=client_credentials&client_id=${CATALOG_CLIENT_ID}&client_secret=${CATALOG_CLIENT_SECRET}&scope=PRINCIPAL_ROLE:ALL" \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")

MGMT_BASE="${CATALOG_URI%/api/catalog}/api/management/v1"

CATALOG_BODY=$(python3 -c "
import json
body = {
    'catalog': {
        'name': 'quickstart_catalog',
        'type': 'INTERNAL',
        'readOnly': False,
        'properties': {'default-base-location': 's3://${S3_BUCKET}'},
        'storageConfigInfo': {
            'storageType': 'S3',
            'allowedLocations': ['s3://${S3_BUCKET}'],
            'region': '${AWS_REGION}',
            'roleArn': '${ECS_TASK_ROLE_ARN}'
        }
    }
}
print(json.dumps(body))
")

curl -sf -X POST "${MGMT_BASE}/catalogs" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Polaris-Realm: POLARIS" \
  -d "$CATALOG_BODY" >/dev/null

curl -sf -X PUT "${MGMT_BASE}/catalogs/quickstart_catalog/catalog-roles/catalog_admin/grants" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Polaris-Realm: POLARIS" \
  -d '{"type":"catalog","privilege":"CATALOG_MANAGE_CONTENT"}' >/dev/null

log "Catalog configured."

# ── Write CATALOG_URI (HTTPS) back to .env.cloud ─────────────────────────────

if grep -q "^CATALOG_URI=" "$ENV_FILE"; then
  sed -i.bak "s|^CATALOG_URI=.*|CATALOG_URI=${CATALOG_URI}|" "$ENV_FILE" && rm -f "${ENV_FILE}.bak"
else
  echo "CATALOG_URI=${CATALOG_URI}" >> "$ENV_FILE"
fi

echo ""
log "=== Done ==="
echo "  Polaris HTTPS : $CATALOG_URI"
echo "  CATALOG_URI written to .env.cloud"
echo ""
echo "Snowflake catalog integration SQL (run in your personal account, or set"
echo "SNOWFLAKE_CONNECTION in .env.cloud to run directly from the notebook):"
echo ""
echo "  USE ROLE ACCOUNTADMIN;"
echo "  CREATE OR REPLACE CATALOG INTEGRATION iceberg_eq_deletes_converter_catalog"
echo "    CATALOG_SOURCE = ICEBERG_REST"
echo "    TABLE_FORMAT = ICEBERG"
echo "    REST_CONFIG = ("
echo "      CATALOG_URI = '${CATALOG_URI}'"
echo "      CATALOG_NAME = 'quickstart_catalog'"
echo "      ACCESS_DELEGATION_MODE = VENDED_CREDENTIALS"
echo "    )"
echo "    REST_AUTHENTICATION = ("
echo "      TYPE = OAUTH"
echo "      OAUTH_CLIENT_ID = '${CATALOG_CLIENT_ID}'"
echo "      OAUTH_CLIENT_SECRET = '${CATALOG_CLIENT_SECRET}'"
echo "      OAUTH_ALLOWED_SCOPES = ('PRINCIPAL_ROLE:ALL')"
echo "    )"
echo "    ENABLED = TRUE;"
echo ""
echo "  SELECT SYSTEM\$VERIFY_CATALOG_INTEGRATION('iceberg_eq_deletes_converter_catalog');"
echo ""
echo "  CREATE OR REPLACE DATABASE iceberg_eq_deletes_converter_db"
echo "    LINKED_CATALOG = (CATALOG = 'iceberg_eq_deletes_converter_catalog');"
echo ""
echo "Next step:"
echo "  docker compose -f docker-compose.yml -f docker-compose.cloud.yml --env-file .env.cloud up --build"
