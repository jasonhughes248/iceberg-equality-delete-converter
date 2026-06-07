import os
import sys
import random

from pyflink.java_gateway import get_gateway
from pyflink.datastream import StreamExecutionEnvironment, RuntimeExecutionMode
from pyflink.table import StreamTableEnvironment, EnvironmentSettings
from pyflink.common import Row
from pyflink.common.typeinfo import Types

CATALOG_URI        = os.environ.get("CATALOG_URI",  "http://localhost:8181/api/catalog")
S3_ENDPOINT        = os.environ.get("S3_ENDPOINT",  "").strip()
S3_ACCESS_KEY      = os.environ.get("AWS_ACCESS_KEY_ID",     "polaris_root")
S3_SECRET_KEY      = os.environ.get("AWS_SECRET_ACCESS_KEY", "polaris_pass")
S3_REGION          = os.environ.get("AWS_REGION",            "us-west-2")
CATALOG_WAREHOUSE  = "quickstart_catalog"
CATALOG_CREDENTIAL = os.environ.get("CATALOG_CREDENTIAL", "root:s3cr3t")
CATALOG_SCOPE      = "PRINCIPAL_ROLE:ALL"

# Table coordinates — hardcoded to match table_setup.py
TABLE_NAMESPACE = "demo"
TABLE_NAME      = "employees"

# ---------------------------------------------------------------------------
# Environment — local mini-cluster, BATCH mode so the job terminates cleanly.
# ---------------------------------------------------------------------------

env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(1)
env.set_runtime_mode(RuntimeExecutionMode.BATCH)
settings = EnvironmentSettings.new_instance().in_batch_mode().build()
t_env = StreamTableEnvironment.create(env, environment_settings=settings)

# ---------------------------------------------------------------------------
# Schema — must match demo.demo.employees created in table_setup.py:
#   id BIGINT, name STRING, salary DOUBLE, department STRING
# ---------------------------------------------------------------------------

ROW_TYPE_INFO = Types.ROW_NAMED(
    ["id", "name", "salary", "department"],
    [Types.LONG(), Types.STRING(), Types.DOUBLE(), Types.STRING()],
)

# ---------------------------------------------------------------------------
# Fixed data — IDs and names never change in real-world CDC;
# only salary and department are updated.
# ---------------------------------------------------------------------------

# Employees seeded by table_setup.py that get upserted each CDC run.
_UPSERT_EMPLOYEES = {
    1: "Alice Johnson",
    4: "Diana Prince",
    7: "George Osei",
}

# Pool of future new hires (IDs 11–40).  Each batch of 3 uses the next slice.
_NEW_HIRES = {
    11: ("Amara Osei",       "Engineering"),
    12: ("Lena Hoffmann",    "Product"),
    13: ("Ravi Iyer",        "Data"),
    14: ("Sofia Esposito",   "Sales"),
    15: ("Marcus Webb",      "Engineering"),
    16: ("Priya Nair",       "Product"),
    17: ("James Okoro",      "Marketing"),
    18: ("Mei Lin",          "Engineering"),
    19: ("Tobias Klein",     "Sales"),
    20: ("Aisha Traore",     "Data"),
    21: ("Carlos Ruiz",      "Engineering"),
    22: ("Yuki Tanaka",      "Product"),
    23: ("Fatima Al-Hassan", "HR"),
    24: ("Noah Bergstrom",   "Engineering"),
    25: ("Nia Mensah",       "Finance"),
    26: ("Arjun Sharma",     "Data"),
    27: ("Elena Kovacs",     "Engineering"),
    28: ("Samuel Okonkwo",   "Sales"),
    29: ("Hana Yamamoto",    "Product"),
    30: ("Diego Morales",    "Engineering"),
    31: ("Ingrid Svensson",  "Data"),
    32: ("Kwame Asante",     "Engineering"),
    33: ("Layla Al-Farsi",   "Marketing"),
    34: ("Mateo Gonzalez",   "Sales"),
    35: ("Nour Khalil",      "HR"),
    36: ("Oscar Lindqvist",  "Engineering"),
    37: ("Pita Havili",      "Product"),
    38: ("Quinn Murphy",     "Data"),
    39: ("Rosa Ferreira",    "Engineering"),
    40: ("Sven Holm",        "Finance"),
}

_DEPTS = [
    "Engineering", "Product", "Data", "Sales", "Marketing", "HR", "Finance"
]

def _salary() -> float:
    return round(random.uniform(60_000.0, 180_000.0), 2)

def _dept() -> str:
    return random.choice(_DEPTS)

# ---------------------------------------------------------------------------
# Py4J gateway — needed for the Java-side Iceberg / Flink APIs.
# ---------------------------------------------------------------------------

gateway = get_gateway()
jvm     = gateway.jvm

def java_map(d: dict):
    m = jvm.java.util.HashMap()
    for k, v in d.items():
        m.put(k, v)
    return m

_catalog_props_dict = {
    "uri":               CATALOG_URI,
    "warehouse":         CATALOG_WAREHOUSE,
    "credential":        CATALOG_CREDENTIAL,
    "scope":             CATALOG_SCOPE,
    "oauth2-server-uri": CATALOG_URI + "/v1/oauth/tokens",
    "io-impl":              "org.apache.iceberg.aws.s3.S3FileIO",
    "s3.access-key-id":     S3_ACCESS_KEY,
    "s3.secret-access-key": S3_SECRET_KEY,
    "s3.region":            S3_REGION,
}
# Local mode uses MinIO with a custom endpoint and path-style access.
# Cloud mode omits these and uses native AWS S3.
if S3_ENDPOINT:
    _catalog_props_dict["s3.endpoint"]          = S3_ENDPOINT
    _catalog_props_dict["s3.path-style-access"] = "true"

catalog_props = java_map(_catalog_props_dict)

# ---------------------------------------------------------------------------
# Pre-flight: count how many Flink CDC batches have already run on the
# realtime branch.  This lets us assign fresh IDs to new hires each run
# without any external state file.
#
#   batch 0 → new hire IDs 11, 12, 13
#   batch 1 → new hire IDs 14, 15, 16
#   batch 2 → new hire IDs 17, 18, 19
#   …
# ---------------------------------------------------------------------------

def _count_flink_batches(tbl):
    """Walk the realtime branch snapshot chain, count Flink-engine snapshots."""
    ref = tbl.refs().get("realtime")
    if ref is None:
        return 0
    count = 0
    snap  = tbl.snapshot(ref.snapshotId())
    while snap is not None:
        if snap.summary().get("engine-name") == "flink":
            count += 1
        parent_id = snap.parentId()
        snap = tbl.snapshot(parent_id) if parent_id is not None else None
    return count

_detect_catalog = jvm.org.apache.iceberg.rest.RESTCatalog()
_detect_catalog.initialize("batch_detect", catalog_props)

_ns_arr    = gateway.new_array(jvm.String, 1)
_ns_arr[0] = TABLE_NAMESPACE
_detect_id = jvm.org.apache.iceberg.catalog.TableIdentifier.of(
    jvm.org.apache.iceberg.catalog.Namespace.of(_ns_arr),
    TABLE_NAME,
)
_detect_table = _detect_catalog.loadTable(_detect_id)
batch_num     = _count_flink_batches(_detect_table)
_detect_catalog.close()

new_base = 11 + batch_num * 3
# Previous batch's new hires (if any) — they get a salary/dept update this run.
prev_base = 11 + (batch_num - 1) * 3 if batch_num > 0 else None

if prev_base:
    print(f"CDC batch #{batch_num} — upserts: 1,4,7 + {prev_base},{prev_base+1},{prev_base+2}  "
          f"new hires: {new_base},{new_base+1},{new_base+2}")
else:
    print(f"CDC batch #{batch_num} — upserts: 1,4,7  "
          f"new hires: {new_base},{new_base+1},{new_base+2}")

# ---------------------------------------------------------------------------
# CDC rows
# ---------------------------------------------------------------------------

cdc_rows = []

# Always upsert the three original employees — only salary and department change.
for emp_id, emp_name in _UPSERT_EMPLOYEES.items():
    cdc_rows.append(Row(emp_id, emp_name, _salary(), _dept()))

# Also upsert the previous batch's new hires (from batch N-1), if any.
# This models the realistic pattern where recently-hired employees also
# receive salary / department changes in subsequent CDC cycles.
if prev_base is not None:
    for uid in (prev_base, prev_base + 1, prev_base + 2):
        hire_name, _ = _NEW_HIRES[uid]
        cdc_rows.append(Row(uid, hire_name, _salary(), _dept()))

# Insert 3 brand-new hires — these IDs have never appeared in the table.
for i in range(3):
    hire_id   = new_base + i
    hire_name, hire_dept = _NEW_HIRES[hire_id]
    cdc_rows.append(Row(hire_id, hire_name, _salary(), hire_dept))

source_stream = env.from_collection(cdc_rows, type_info=ROW_TYPE_INFO)

# ---------------------------------------------------------------------------
# FlinkSink via Py4J (PyFlink 1.18 doesn't expose .toBranch() or
# .equalityFieldColumns() through Python wrappers).
# ---------------------------------------------------------------------------

hadoop_conf = jvm.org.apache.hadoop.conf.Configuration()

catalog_loader = (
    jvm.org.apache.iceberg.flink.CatalogLoader
    .custom(
        "iceberg_catalog",
        catalog_props,
        hadoop_conf,
        "org.apache.iceberg.rest.RESTCatalog",
    )
)

ns_array    = gateway.new_array(jvm.String, 1)
ns_array[0] = TABLE_NAMESPACE
table_id = jvm.org.apache.iceberg.catalog.TableIdentifier.of(
    jvm.org.apache.iceberg.catalog.Namespace.of(ns_array),
    TABLE_NAME,
)

# Schema introspection (open → read → close)
schema_loader = jvm.org.apache.iceberg.flink.TableLoader.fromCatalog(
    catalog_loader, table_id
)
schema_loader.open()
iceberg_schema = schema_loader.loadTable().schema()
row_type       = jvm.org.apache.iceberg.flink.FlinkSchemaUtil.convert(iceberg_schema)
schema_loader.close()

# Fresh TableLoader for the sink
sink_table_loader = jvm.org.apache.iceberg.flink.TableLoader.fromCatalog(
    catalog_loader, table_id
)

eq_fields = jvm.java.util.ArrayList()
eq_fields.add("id")

DataTypes = jvm.org.apache.flink.table.api.DataTypes

sink_builder = (
    jvm.org.apache.iceberg.flink.sink.FlinkSink
    .forRow(source_stream._j_data_stream,
            jvm.org.apache.flink.table.api.TableSchema.builder()
               .field("id",         DataTypes.BIGINT())
               .field("name",       DataTypes.STRING())
               .field("salary",     DataTypes.DOUBLE())
               .field("department", DataTypes.STRING())
               .build())
    .tableLoader(sink_table_loader)
    .equalityFieldColumns(eq_fields)
    .upsert(True)
    .toBranch("realtime")
)
sink_builder.append()

# ---------------------------------------------------------------------------
# Execute
# ---------------------------------------------------------------------------

env.execute(f"Flink CDC upserts to {TABLE_NAMESPACE}.{TABLE_NAME} realtime branch")
upsert_ids = list(_UPSERT_EMPLOYEES.keys())
if prev_base is not None:
    upsert_ids += [prev_base, prev_base + 1, prev_base + 2]
print(
    f"Flink job completed — realtime branch now contains equality delete files "
    f"for IDs {upsert_ids} (upserts) and new hires {new_base}–{new_base+2}."
)
