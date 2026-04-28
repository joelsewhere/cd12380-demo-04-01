"""
Glue Job: ingest_to_raw
========================
Reads landing files for the current data interval and writes them as
Iceberg tables into the raw layer. No primary key required — raw is
an append layer partitioned by ingested_date.

Arguments:
    --table                : entity name (e.g. customers, orders, returns)
    --raw_db               : raw  (Iceberg catalog name)
    --warehouse_path       : S3 Iceberg warehouse root
    --landing_path         : S3 prefix for this interval's landing files
    --schema_mode          : explicit | inferred
    --data_interval_start  : e.g. 2024-01-15
    --data_interval_end    : e.g. 2024-01-16
"""

import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

# ── Bootstrap ───────────────────────────────────────────────────────────────────
args = getResolvedOptions(sys.argv, [
    "JOB_NAME", "table", "raw_db", "warehouse_path",
    "landing_path", "schema_mode", "auto_create",
    "data_interval_start", "data_interval_end",
])

sc          = SparkContext()
glueContext = GlueContext(sc)
spark       = glueContext.spark_session
job         = Job(glueContext)
job.init(args["JOB_NAME"], args)

# ── Iceberg catalog ─────────────────────────────────────────────────────────────
warehouse_path = args["warehouse_path"].rstrip("/") + "/"

# Configure spark_catalog (the default catalog) to use Iceberg with the Glue backend.
# This means raw.customers, transactions.orders, etc. all resolve through Iceberg
# with the same naming Athena uses — no custom catalog prefix needed.
# Configure spark_catalog (the default catalog) to use Iceberg with the Glue backend.
# This means raw.customers, transactions.orders, analytics.* all resolve as
# Iceberg tables in their respective Glue databases — same naming as Athena.
spark.conf.set("spark.sql.catalog.spark_catalog",              "org.apache.iceberg.spark.SparkSessionCatalog")
spark.conf.set("spark.sql.catalog.spark_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
spark.conf.set("spark.sql.catalog.spark_catalog.warehouse",    warehouse_path)
spark.conf.set("spark.sql.catalog.spark_catalog.io-impl",      "org.apache.iceberg.aws.s3.S3FileIO")
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

table               = args["table"]
landing_path        = args["landing_path"]
schema_mode         = args["schema_mode"]
auto_create         = args["auto_create"].lower() == "true"
data_interval_start = args["data_interval_start"]

if schema_mode not in ("explicit", "inferred"):
    raise ValueError(f"--schema_mode must be 'explicit' or 'inferred', got: '{schema_mode}'")

spark.sql("CREATE NAMESPACE IF NOT EXISTS raw")
ICEBERG_TABLE = f"raw.{table}"

# ── Read landing files ──────────────────────────────────────────────────────────

file_format = "json" if table == "orders" else "csv"

if file_format == "json":
    raw_df = spark.read.json(landing_path)
else:
    raw_df = spark.read.option("header", "true").option("inferSchema", "true").csv(landing_path)

if raw_df.rdd.isEmpty():
    print(f"No files at {landing_path} — skipping.")
    job.commit()
    sys.exit(0)

# ── Apply schema ────────────────────────────────────────────────────────────────

if schema_mode == "explicit":
    explicit_cols = {
        "customers"  : ["customer_id", "first_name", "last_name", "email", "phone",
                        "city", "state", "zip_code", "loyalty_tier", "loyalty_points",
                        "joined_date", "is_active", "acquisition_channel", "referral_code",
                        "marketing_opt_in", "account_status_code", "last_login_at"],
        "products"   : ["product_id", "product_name", "category", "unit_price",
                        "weight_kg", "stock_quantity", "is_active", "created_date",
                        "sku", "cost_price", "supplier_code", "warehouse_bin", "reorder_threshold"],
        "orders" : ["order_id", "customer_id", "email_snapshot", "order_date",
                        "status", "payment_method", "declared_total", "currency",
                        "source_system", "ingested_at", "billing_address", "shipping_address",
                        "promo_code", "session_id", "ip_address", "raw_status_code", "user_agent"],
        "order_items": ["item_id", "order_id", "product_id",
                        "quantity", "unit_price", "discount", "line_total",
                        "promo_applied", "fulfillment_center_id", "picking_status_code"],
    }
    df = raw_df.select(explicit_cols.get(table, raw_df.columns))
    print(f"[{table}] Schema: explicit ({len(df.columns)} columns)")
else:
    df = raw_df
    print(f"[{table}] Schema: inferred ({len(df.columns)} columns from file)")

df = df.withColumn("ingested_date", F.lit(data_interval_start))

# ── Write to Iceberg ────────────────────────────────────────────────────────────


# Two modes:
#   auto_create=false (DAG 1) — table is pre-created by Athena DDL.
#                               Ingest only overwrites the partition.
#   auto_create=true  (DAG 2) — table is created by this job on first write
#                               and overwritten on subsequent writes.
def table_exists() -> bool:
    """Check the Iceberg/Glue catalog for the target table."""
    try:
        spark.sql(f"DESCRIBE TABLE {ICEBERG_TABLE}")
        return True
    except Exception:
        return False

if auto_create and not table_exists():
    (
        df.writeTo(ICEBERG_TABLE)
        .partitionedBy("ingested_date")
        .using("iceberg")
        .tableProperty("write.format.default", "parquet")
        .tableProperty("write.parquet.compression-codec", "snappy")
        .create()
    )
    print(f"[{table}] Created Iceberg table: {ICEBERG_TABLE}")
else:
    df.writeTo(ICEBERG_TABLE).overwritePartitions()
    print(f"[{table}] Overwrote partition ingested_date={data_interval_start}")

count = spark.sql(f"""
    SELECT COUNT(*) FROM {ICEBERG_TABLE}
    WHERE ingested_date = '{data_interval_start}'
""").collect()[0][0]
print(f"[{table}] {count:,} rows in partition ingested_date={data_interval_start}")

job.commit()