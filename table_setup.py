import os
from pyspark.sql import SparkSession

# Use the container JDK; fall back to whatever's on PATH if not set.
os.environ.setdefault("JAVA_HOME", "/opt/java/openjdk")

_s3_endpoint   = os.environ.get("S3_ENDPOINT", "").strip()
_credential    = os.environ.get("CATALOG_CREDENTIAL", "root:s3cr3t")

_builder = (
    SparkSession.builder.appName("iceberg-converter-setup")
    .config(
        "spark.jars.packages",
        "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1,"
        "org.apache.iceberg:iceberg-aws-bundle:1.7.1",
    )
    .config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    )
    .config("spark.sql.catalog.demo", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.demo.type", "rest")
    .config("spark.sql.catalog.demo.uri",
            os.environ.get("CATALOG_URI", "http://polaris:8181/api/catalog"))
    .config("spark.sql.catalog.demo.warehouse", "quickstart_catalog")
    .config("spark.sql.catalog.demo.credential", _credential)
    .config("spark.sql.catalog.demo.scope", "PRINCIPAL_ROLE:ALL")
    .config("spark.sql.catalog.demo.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .config("spark.sql.catalog.demo.s3.region", os.environ.get("AWS_REGION", "us-west-2"))
    .config("spark.sql.catalog.demo.s3.access-key-id",
            os.environ.get("AWS_ACCESS_KEY_ID", "polaris_root"))
    .config("spark.sql.catalog.demo.s3.secret-access-key",
            os.environ.get("AWS_SECRET_ACCESS_KEY", "polaris_pass"))
    .config("spark.driver.host", "localhost")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.shuffle.push.enabled", "false")
    .config("spark.shuffle.service.enabled", "false")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "4")
    .master("local[2]")
)

# Local mode uses MinIO with a custom endpoint and path-style access.
# Cloud mode omits these and uses native AWS S3.
if _s3_endpoint:
    _builder = (
        _builder
        .config("spark.sql.catalog.demo.s3.endpoint", _s3_endpoint)
        .config("spark.sql.catalog.demo.s3.path-style-access", "true")
    )

spark = _builder.getOrCreate()

spark.sparkContext.setLogLevel("WARN")

spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.demo")

spark.sql("DROP TABLE IF EXISTS demo.demo.employees")

spark.sql("""
    CREATE TABLE demo.demo.employees (
        id         BIGINT,
        name       STRING,
        salary     DOUBLE,
        department STRING
    )
    USING iceberg
    TBLPROPERTIES (
        'write.delete.mode' = 'merge-on-read',
        'write.update.mode' = 'merge-on-read',
        'format-version'    = '2'
    )
""")

spark.sql("""
    INSERT INTO demo.demo.employees VALUES
        (1,  'Alice Johnson',  95000.0, 'Engineering'),
        (2,  'Bob Smith',      72000.0, 'Marketing'),
        (3,  'Carol Williams', 88000.0, 'Engineering'),
        (4,  'Diana Prince',  115000.0, 'Engineering'),
        (5,  'Eve Davis',      63000.0, 'HR'),
        (6,  'Frank Miller',   81000.0, 'Sales'),
        (7,  'George Osei',   102000.0, 'Engineering'),
        (8,  'Heidi Zhang',    78000.0, 'Product'),
        (9,  'Ivan Torres',    91000.0, 'Engineering'),
        (10, 'Judy Chen',      85000.0, 'Finance')
""")

spark.sql("ALTER TABLE demo.demo.employees CREATE BRANCH realtime")

main_count = spark.sql("SELECT COUNT(*) AS cnt FROM demo.demo.employees").collect()[0]["cnt"]
branch_count = (
    spark.read.format("iceberg").option("branch", "realtime").load("demo.demo.employees").count()
)

print(f"demo.demo.employees (main):            {main_count} rows")
print(f"demo.demo.employees (branch realtime): {branch_count} rows")

spark.stop()
