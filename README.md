# Iceberg Equality Deletes — Dual-Branch Converter

The real artifact here is the Java converter in `converter/`. Everything else — the Flink cluster, MinIO, Polaris, the PyFlink CDC writer, the notebook — is scaffolding to give the converter something realistic to run against.

## The problem

Flink's upsert sink writes equality delete files. That's standard Iceberg v2 behavior, but equality deletes have two real problems. First, not every engine supports reading them. Second, even for engines that do support them, equality deletes are bad for read performance. At read time the engine has to join every equality delete file against every data file to find matching rows, which gets expensive fast as delete files accumulate. This is bad enough that the Iceberg community is exploring removing equality deletes entirely in spec v4 — though whether and when that actually lands remains to be seen. In the meantime, if you're running engines that write equality deletes to Iceberg tables (most commonly Flink in CDC or upsert mode, Kafka Connect in CDC mode, and AWS Firehose), you're accumulating a read performance problem alongside the compatibility one.

## The solution

A dual-branch pattern. Flink writes to a `realtime` branch where equality deletes accumulate normally. A separate converter process runs alongside it, translating those equality deletes into positional deletes on the `main` branch. Analytic engines read `main` and see a standard, positional-delete-only table.

The converter (`converter/src/main/java/com/example/EqualityToPositionalConverter.java`) does the following:

1. Reads the `realtime` branch's snapshot history from the tip down to a stored watermark
2. Collects any equality delete files added since the last run
3. Collects any new data files added to `realtime` since the last run
4. Resolves the matching row positions for each equality-deleted ID against `main`'s data files
5. Writes a new positional delete file covering those positions
6. Commits a row delta to `main` that registers the new data files (by reference — no copy) and the positional delete file
7. Tags `main`'s new snapshot with `converter.realtime-watermark` so the next run knows where to pick up

It's incremental by design — each run only touches new snapshots since the watermark, so you can run it on a schedule without worrying about reprocessing.

One important property of this approach: the new data files written by Flink to `realtime` are registered on `main` by reference — both branches point at the same physical S3 objects, no bytes are copied. The converter writes only one new file per run: a positional delete file. The equality delete files stay on `realtime` and are never touched on `main`. At scale this matters a lot, since you're not paying the storage or I/O cost of maintaining two full copies of the table.

## Demo scaffolding

The rest of the repo exists to give the converter a realistic environment to run in. Two modes are supported:

- **Local** — everything runs in Docker (MinIO + Polaris + Flink + notebook). No AWS account needed.
- **Cloud** — Polaris runs on ECS Fargate and storage is a real S3 bucket. Flink and the notebook still run locally. An optional Snowflake integration lets you query the converted Iceberg table directly from Snowflake, demonstrating the compatibility the converter enables.

## Stack

- **Apache Polaris** — REST catalog (local Docker or ECS Fargate)
- **MinIO** — S3-compatible local storage (local mode only)
- **Apache Flink 1.18** — PyFlink upsert sink that writes equality deletes to the `realtime` branch
- **Iceberg 1.7.1** — table format (spec v2)
- **JupyterLab + PySpark** — interactive environment to inspect both branches before and after conversion
- **Snowflake** — optional, cloud mode only; queries the converted table via a catalog integration to show real end-to-end engine compatibility

The converter itself is a standalone Java 17 / Maven project — it only needs a catalog URI and AWS credentials to run against any Iceberg table.

---

## Local mode

Everything runs in Docker. No AWS account needed.

```bash
docker compose -f docker-compose.yml -f docker-compose.local.yml \
  --env-file .env.local up --build
```

`.env.local` ships with the repo and works out of the box — no changes needed.

The pipeline runs in order automatically:

1. MinIO and Polaris come up and get configured
2. `setup` creates the `employees` table with 10 seed rows and a `realtime` branch
3. `flink-cdc` runs the first batch of upserts
4. `notebook` starts JupyterLab

The converter does **not** run automatically — the notebook opens in the gap state where equality deletes are sitting on `realtime` and `main` is still frozen. That's intentional: the first thing you do in the notebook is run the converter yourself.

The compose output prints the notebook URL when it's ready:
```
http://localhost:8888/lab/tree/explore-local.ipynb?token=iceberg
```

**Teardown:**
```bash
docker compose -f docker-compose.yml -f docker-compose.local.yml \
  --env-file .env.local down -v
```

---

## Cloud mode

Polaris runs on AWS ECS Fargate. Storage is a real S3 bucket you provide. Flink and the notebook still run locally in Docker.

### Prerequisites

- AWS CLI installed and configured (`aws sts get-caller-identity` should work)
- An existing S3 bucket in your AWS account

### Setup

**1. Fill in your config:**
```bash
cp .env.cloud.example .env.cloud
# Edit .env.cloud — set S3_BUCKET, AWS_REGION, AWS_ACCESS_KEY_ID,
# AWS_SECRET_ACCESS_KEY, and choose a CATALOG_CREDENTIAL password
```

**2. Deploy Polaris to ECS Fargate:**
```bash
./cloud/deploy-polaris.sh
```

This creates an ECS cluster and Fargate service running Polaris, configures the Iceberg catalog, and writes `CATALOG_URI` into `.env.cloud`. It creates IAM roles automatically if you have `iam:CreateRole` permissions. If your org restricts IAM writes, see `cloud/iam/README.md` to pre-create the roles and provide their ARNs in `.env.cloud` first.

**3. Run the demo:**

**Optional — Snowflake integration:**
The cloud notebook includes cells that create a Snowflake catalog integration and query the Iceberg table directly from Snowflake. To enable this, set `SNOWFLAKE_CONNECTION` (a named connection from `~/.snowflake/config.toml`) or `SNOWFLAKE_ACCOUNT`/`SNOWFLAKE_USER`/`SNOWFLAKE_PASSWORD` in `.env.cloud` before running `docker compose up`. If neither is set, the notebook prints the setup SQL for you to run in Snowsight instead.

```bash
docker compose -f docker-compose.yml -f docker-compose.cloud.yml --env-file .env.cloud up --build
```

The compose output prints the notebook URL when it's ready:
```
http://localhost:8888/lab/tree/explore-cloud.ipynb?token=iceberg
```

**Teardown:**
```bash
docker compose -f docker-compose.yml -f docker-compose.cloud.yml --env-file .env.cloud down -v
./cloud/teardown.sh
```

---

## Running another CDC cycle

Use the notebook. The "Act 2" cells let you run each step individually so you can pause and inspect the table state between them. The `run_cdc_cycle()` cell at the bottom does it all in one shot if you just want to advance the data.

Each batch upserts salary and department for a few existing employees and inserts 3 new hires, so the table grows meaningfully with each cycle.

## Converter configuration

The Java converter reads its target from environment variables:

| Variable | Default | Description |
|---|---|---|
| `TABLE_NAMESPACE` | `demo` | Iceberg namespace |
| `TABLE_NAME` | `employees` | Table name within the namespace |
| `REALTIME_BRANCH` | `realtime` | Branch Flink writes equality deletes to |
| `CATALOG_URI` | — | Polaris REST catalog endpoint |
| `CATALOG_CREDENTIAL` | — | OAuth2 `clientId:secret` |

## Project layout

```
.
├── converter/                    # ← the actual thing
│   ├── pom.xml
│   └── src/main/java/com/example/EqualityToPositionalConverter.java
│
├── docker-compose.yml            # Shared base services (Flink, notebook)
├── docker-compose.local.yml      # Local overlay: adds MinIO + Polaris
├── docker-compose.cloud.yml      # Cloud overlay: adds Snowflake + ~/.snowflake mount
├── .env.local                    # Local config — works out of the box
├── .env.cloud.example            # Cloud config template
├── Dockerfile                    # JupyterLab + PySpark + converter JAR
├── Dockerfile.flink-job          # PyFlink + Iceberg/AWS JARs
├── table_setup.py                # Creates employees table and realtime branch
├── flink_cdc_writer.py           # PyFlink upsert job (CDC simulation)
├── cloud/
│   ├── deploy-polaris.sh         # Deploys Polaris to ECS Fargate
│   ├── teardown.sh            # Tears down ECS + Snowflake cleanup instructions
│   └── iam/                      # IAM policy templates (for restricted environments)
└── notebooks/
    ├── explore-local.ipynb       # Interactive walkthrough (local mode)
    └── explore-cloud.ipynb       # Interactive walkthrough + Snowflake queries (cloud mode)
```
