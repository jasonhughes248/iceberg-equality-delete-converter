# IAM setup for cloud mode

`deploy-polaris.sh` creates two IAM roles automatically if you have `iam:CreateRole` permissions. If your organization restricts IAM writes, create the roles manually using the steps below and paste the resulting ARNs into `.env.cloud` before running the deploy script.

## When you need this

Only if `deploy-polaris.sh` fails with an IAM permissions error. If you have AWS admin access, you can skip this entirely.

> **Run all commands from the repo root** (the directory containing `docker-compose.yml`). The `file://cloud/iam/...` paths are relative to your working directory, not the filesystem root.

## Role 1 — ECS task execution role

This is the standard ECS role that allows the service to pull the Docker image and write logs to CloudWatch. AWS provides a managed policy for it.

```bash
# Create the role
aws iam create-role \
  --role-name iceberg-eq-deletes-converter-exec \
  --assume-role-policy-document file://cloud/iam/ecs-trust-policy.json

# Attach the AWS-managed ECS execution policy
aws iam attach-role-policy \
  --role-name iceberg-eq-deletes-converter-exec \
  --policy-arn arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy
```

Copy the role ARN from the output (or retrieve it with `aws iam get-role --role-name iceberg-eq-deletes-converter-exec --query Role.Arn --output text`) and set `ECS_TASK_EXECUTION_ROLE_ARN` in `.env.cloud`.

## Role 2 — Polaris task role (S3 access)

This is what the Polaris container runs as. It needs read/write access to your S3 bucket so it can vend credentials to catalog clients.

```bash
# Substitute your actual bucket name
BUCKET=your-bucket-name

# Create the role
aws iam create-role \
  --role-name iceberg-eq-deletes-converter-task \
  --assume-role-policy-document file://cloud/iam/ecs-trust-policy.json

# Attach the S3 access policy (replace <BUCKET_NAME> first)
sed "s/<BUCKET_NAME>/$BUCKET/g" cloud/iam/task-role-policy.json > /tmp/task-role-policy.json

aws iam put-role-policy \
  --role-name iceberg-eq-deletes-converter-task \
  --policy-name s3-access \
  --policy-document file:///tmp/task-role-policy.json
```

Copy the role ARN and set `ECS_TASK_ROLE_ARN` in `.env.cloud`.

## Minimum permissions for running deploy-polaris.sh

If you need to define a policy for the user/role that runs `deploy-polaris.sh` itself (not the ECS task roles above), they need:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "ecs:CreateCluster", "ecs:DeleteCluster", "ecs:DescribeClusters",
        "ecs:RegisterTaskDefinition", "ecs:DeregisterTaskDefinition", "ecs:ListTaskDefinitions",
        "ecs:CreateService", "ecs:DeleteService", "ecs:UpdateService", "ecs:DescribeServices",
        "ecs:ListTasks", "ecs:DescribeTasks",
        "ec2:CreateSecurityGroup", "ec2:DeleteSecurityGroup",
        "ec2:AuthorizeSecurityGroupIngress", "ec2:DescribeSecurityGroups",
        "ec2:DescribeSubnets", "ec2:DescribeVpcs",
        "ec2:DescribeNetworkInterfaces",
        "iam:PassRole",
        "logs:CreateLogGroup"
      ],
      "Resource": "*"
    }
  ]
}
```

Note: `iam:CreateRole` and `iam:AttachRolePolicy` are **not** in this list. If you pre-create the roles here and provide their ARNs in `.env.cloud`, the deploy script never needs IAM write permissions.

## Additional permissions for teardown.sh

`teardown.sh` deletes the demo data from your S3 bucket (`aws s3 rm s3://<bucket>/demo/ --recursive`). The user/role running teardown needs:

```json
{
  "Effect": "Allow",
  "Action": ["s3:ListBucket", "s3:DeleteObject"],
  "Resource": [
    "arn:aws:s3:::<your-bucket>",
    "arn:aws:s3:::<your-bucket>/demo/*"
  ]
}
```

If the same principal runs both `deploy-polaris.sh` and `teardown.sh`, add these two actions to the policy above.
