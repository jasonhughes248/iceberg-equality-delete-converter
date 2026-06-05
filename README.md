# Iceberg Equality Deletes — Dual-Branch Converter

The real artifact here is the Java converter in `converter/`. Everything else — the Flink cluster, MinIO, Polaris, the PyFlink CDC writer, the notebook — is scaffolding to give the converter something realistic to run against.

## The problem

Flink's upsert sink writes equality delete files. That's standard Iceberg v2 behavior, but equality deletes have two real problems. First, not every engine supports reading them. Second, even for engines that do support them, equality deletes are bad for read performance. At read time the engine has to join every equality delete file against every data file to find matching rows, which gets expensive fast as delete files accumulate. This is bad enough that the Iceberg community is working toward removing equality deletes entirely in spec v4 — though whether and when that actually lands remains to be seen. In the meantime, if you're running engines that write equality deletes to Iceberg tables (most commonly Flink in CDC or upsert mode, Kafka Connect in CDC mode, and AWS Firehose), you're accumulating a read performance problem alongside the compatibility one.

## The solution

A dual-branch pattern. Flink writes to a `realtime` branch where equality deletes accumulate normally. A separate converter process runs alongside it, translating those equality deletes into positional deletes on the `main` branch. Analytic engines read `main` and sees a standard, positional-delete-only table.

The converter (`converter/src/main/java/com/example/IcebergConverter.java`) does the following:

1. Reads the `realtime` branch's snapshot history from the tip down to a stored watermark
2. Collects any equality delete files added since the last run
3. For each equality delete, resolves the matching row positions against the actual data files on `main`
4. Commits a row delta to `main` with equivalent positional delete files
5. Tags `main`'s new snapshot with `converter.realtime-watermark` so the next run knows where to pick up

It's incremental by design — each run only touches new snapshots since the watermark, so you can run it on a schedule without worrying about reprocessing.

One important property of this approach: the two branches share the underlying data files. The converter only writes new delete files to `main` — it never copies or rewrites data. At scale this matters a lot, since you're not paying the storage or I/O cost of maintaining two full copies of the table.

## Demo scaffolding

The rest of the repo exists to give the converter a realistic environment to run in. The whole stack spins up with a single command and runs the full pipeline automatically so you can jump straight into exploring the results.

## Stack

The demo scaffolding uses:

- **Apache Polaris** — REST catalog
- **MinIO** — S3-compatible object storage
- **Apache Flink 1.18** — PyFlink upsert sink that writes equality deletes to the `realtime` branch
- **Iceberg 1.7.1** — table format (spec v2)
- **JupyterLab + PySpark** — interactive environment to inspect both branches before and after conversion

The converter itself is a standalone Java 17 / Maven project with no dependency on the demo infrastructure — it only needs a catalog URI and AWS credentials to run against any Iceberg table.

## Getting started

```bash
docker compose up --build
```

That's it. The pipeline runs in order automatically:

1. MinIO and Polaris come up and get configured
2. `setup` creates the `employees` table with 10 seed rows and a `realtime` branch
3. `flink-cdc` runs the first batch of upserts (salary/department changes on IDs 1, 4, 7 + new hires 11–13)
4. `notebook` starts JupyterLab

The converter does **not** run automatically — the notebook opens in the gap state where equality deletes are sitting on `realtime` and `main` is still frozen. That's intentional: the first thing you do in the notebook is run the converter yourself, which makes the problem and the fix immediately visible.

Once JupyterLab is up, open:

```
http://localhost:8888?token=iceberg
```

Open `explore.ipynb`. The notebook is the primary UX — Act 1 shows the initial state, Act 2 walks you through a CDC replay cycle interactively (Flink writes → inspect the equality delete gap → run the converter → verify main is updated), and the final cell gives you a one-shot `run_cdc_cycle()` function you can call repeatedly.

## Running another CDC cycle

Use the notebook. The "Act 2" cells let you run each step individually so you can pause and inspect the table state between them. The `run_cdc_cycle()` cell at the bottom does it all in one shot if you just want to advance the data.

Each batch upserts salary and department for a few existing employees and inserts 3 new hires, so the table grows meaningfully with each cycle.

## Converter configuration

The Java converter reads its target from environment variables, so you can point it at a different table or branch without recompiling:

| Variable | Default | Description |
|---|---|---|
| `TABLE_NAMESPACE` | `demo` | Iceberg namespace |
| `TABLE_NAME` | `employees` | Table name within the namespace |
| `REALTIME_BRANCH` | `realtime` | Branch Flink writes equality deletes to |
| `CATALOG_URI` | — | Polaris REST catalog endpoint |

The catalog URI and AWS credentials are also passed as environment variables and are already wired up in `docker-compose.yml` for the local setup.

## Teardown

To reset everything and start from scratch:

```bash
docker compose down -v
```

## Project layout

```
.
├── converter/                  # ← the actual thing
│   ├── pom.xml
│   └── src/main/java/com/example/IcebergConverter.java
│
├── docker-compose.yml          # Demo scaffolding — full stack definition
├── Dockerfile                  # JupyterLab + PySpark + converter JAR (setup, converter, notebook)
├── Dockerfile.flink-job        # PyFlink + Iceberg/AWS JARs + socat tunnel
├── table_setup.py              # Creates employees table and realtime branch (run by docker-compose)
├── flink_cdc_writer.py         # PyFlink upsert job (CDC simulation, run by docker-compose)
└── notebooks/
    └── explore.ipynb           # Interactive walkthrough
```
