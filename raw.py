"""
DAG 1 — Manual DDL Ingestion (Raw Iceberg Layer)
==================================================
Learning objective:
    The "manual DDL" distinction — Iceberg table schemas are declared upfront
    via explicit CREATE TABLE IF NOT EXISTS statements run through Athena
    before any data is written. Column names and types are hardcoded here
    in the DAG, not inferred from source files.

    Using Athena for DDL keeps the schema migration lightweight — no Glue
    cluster startup cost. Athena runs the CREATE TABLE statement against
    the Glue Data Catalog in seconds. The Glue ingest job then writes data
    into the pre-existing table.

    Contrast with DAG 2 (crawler):
        DAG 1: schema declared in Athena DDL → data written into pre-existing table
        DAG 2: data lands → schema inferred from file → crawler registers it

    The raw layer is intentionally disorganized:
        - orders contains declared_total (self-reported, may be wrong)
        - orders contains email_snapshot (denormalized copy of customer email)
        - customer_ids in orders are not guaranteed to exist in customers
        - unit_prices in order_items may not match the products catalogue

S3 key structure:
    landing/<data_interval_start>/<schema>/<table>/<file>   ← CSV/JSON, untouched
    iceberg-warehouse/raw/<table>/                          ← Iceberg in raw

Flow:
    capture_landing_keys  (branch)
        → returns ddl_<table> task IDs for tables with data
            → ddl_<table>     (AthenaOperator: CREATE TABLE IF NOT EXISTS)
                → ingest_<table>  (GlueJobOperator: write interval data)
"""

import pendulum
from pathlib import Path

from airflow.sdk import DAG, task
from airflow.providers.amazon.aws.operators.athena import AthenaOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

# ── Config ─────────────────────────────────────────────────────────────────────
S3_BUCKET       = "l4-lakehouse-dev-753900908173"
LANDING_PREFIX  = "landing/"
SCHEMA          = "ecommerce"
RAW_DB          = "raw"
ICEBERG_SCRIPT  = (Path(__file__).parent / "glue_scripts" / "ingest_to_raw.py").as_posix()
WAREHOUSE_PATH  = f"s3://{S3_BUCKET}/iceberg-warehouse/"
ATHENA_OUTPUT   = f"s3://{S3_BUCKET}/athena-results/"
GLUE_ROLE_NAME  = "dev-lakehouse-glue-role"
AWS_CONN_ID     = "aws_default"
REGION          = "us-east-1"
ATHENA_CONN_ID  = "aws_default"

SUPPORTED_TABLES = ["customers", "products", "orders", "order_items"]

# ── Iceberg DDL ─────────────────────────────────────────────────────────────
# Note on namespace conventions:
#   Athena DDL (CREATE TABLE) only supports two-part names: database.table
#   Athena queries and Glue Spark scripts support three-part: catalog.database.table
#
#   DDL here uses:      ecommerce.customers        (Athena limitation)
#   Everywhere else:    raw.customers    (Iceberg three-part namespace)
#
#   Both refer to the same physical table.────
# Each statement declares the full schema explicitly. ingested_date is the
# partition column appended by the Glue ingest job — it is declared here so
# the table definition is complete before any data arrives.
#
# Athena uses the Glue Data Catalog as its metastore. LOCATION points at the
# S3 prefix where Iceberg will write its data and metadata files.

DDL = {
    "customers": f"""
        CREATE TABLE IF NOT EXISTS raw.customers (
            customer_id  STRING,
            first_name   STRING,
            last_name    STRING,
            email        STRING,
            phone        STRING,
            city         STRING,
            state        STRING,
            zip_code     STRING,
            loyalty_tier       STRING,
            loyalty_points     INT,
            joined_date        STRING,
            is_active          BOOLEAN,
            acquisition_channel STRING,
            referral_code      STRING,
            marketing_opt_in   BOOLEAN,
            account_status_code STRING,
            last_login_at      STRING,
            ingested_date      STRING
        )
        LOCATION '{WAREHOUSE_PATH}raw/customers/'
        TBLPROPERTIES (
            'table_type'       = 'ICEBERG',
            'format'           = 'parquet',
            'write_compression'= 'snappy'
        )
    """,

    "products": f"""
        CREATE TABLE IF NOT EXISTS raw.products (
            product_id     STRING,
            product_name   STRING,
            category       STRING,
            unit_price     DOUBLE,
            weight_kg      DOUBLE,
            stock_quantity    INT,
            is_active         BOOLEAN,
            created_date      STRING,
            sku               STRING,
            cost_price        DOUBLE,
            supplier_code     STRING,
            warehouse_bin     STRING,
            reorder_threshold INT,
            ingested_date     STRING
        )
        LOCATION '{WAREHOUSE_PATH}raw/products/'
        TBLPROPERTIES (
            'table_type'       = 'ICEBERG',
            'format'           = 'parquet',
            'write_compression'= 'snappy'
        )
    """,

    "orders": f"""
        CREATE TABLE IF NOT EXISTS raw.orders (
            order_id       STRING,
            customer_id    STRING,
            email_snapshot STRING,
            order_date     STRING,
            status         STRING,
            payment_method STRING,
            declared_total    DOUBLE,
            currency          STRING,
            source_system     STRING,
            ingested_at       STRING,
            billing_address   STRING,
            shipping_address  STRING,
            promo_code        STRING,
            session_id        STRING,
            ip_address        STRING,
            raw_status_code   STRING,
            user_agent        STRING,
            ingested_date     STRING
        )
        LOCATION '{WAREHOUSE_PATH}raw/orders/'
        TBLPROPERTIES (
            'table_type'       = 'ICEBERG',
            'format'           = 'parquet',
            'write_compression'= 'snappy'
        )
    """,

    "order_items": f"""
        CREATE TABLE IF NOT EXISTS raw.order_items (
            item_id       STRING,
            order_id      STRING,
            product_id    STRING,
            quantity      INT,
            unit_price    DOUBLE,
            discount               DOUBLE,
            line_total             DOUBLE,
            promo_applied          BOOLEAN,
            fulfillment_center_id  STRING,
            picking_status_code    STRING,
            ingested_date          STRING
        )
        LOCATION '{WAREHOUSE_PATH}raw/order_items/'
        TBLPROPERTIES (
            'table_type'       = 'ICEBERG',
            'format'           = 'parquet',
            'write_compression'= 'snappy'
        )
    """,
}


with DAG(
    dag_id="dag_01_manual_ddl_ingestion",
    description="Athena DDL: CREATE TABLE IF NOT EXISTS → Glue ingest → raw Iceberg",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 1, 2, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    tags=["lakehouse", "ingestion", "raw", "iceberg", "explicit-schema", "ddl"],
) as dag:

    @task.branch
    def capture_landing_keys(**context) -> list[str]:
        """
        Check which supported tables have files in landing/ for this interval.
        Returns ddl_<table> task IDs for tables with data — DDL runs first,
        then ingest writes into the pre-existing table.
        """
        interval_start = context["ds"]
        s3             = S3Hook(aws_conn_id=AWS_CONN_ID)
        task_ids       = []

        for table in SUPPORTED_TABLES:
            prefix  = f"{LANDING_PREFIX}{interval_start}/{SCHEMA}/{table}/"
            matches = s3.list_keys(bucket_name=S3_BUCKET, prefix=prefix) or []
            if matches:
                task_ids.append(f"ddl_{table}")
                print(f"  [{interval_start}] {SCHEMA}/{table}: {len(matches)} file(s) → DDL + ingest")
            else:
                print(f"  [{interval_start}] {SCHEMA}/{table}: no files → skip")

        return task_ids

    # ── Create database first ──────────────────────────────────────────────────
    # The Glue catalog database must exist before any Iceberg table DDL runs.

    # ── DDL tasks: AthenaOperator runs CREATE TABLE IF NOT EXISTS ───────────────

    ddl_tasks = [
        AthenaOperator(
            task_id         = f"ddl_{table}",
            query           = DDL[table],
            database        = RAW_DB,
            output_location = ATHENA_OUTPUT,
            aws_conn_id     = ATHENA_CONN_ID,
        region_name     = REGION,
        )
        for table in SUPPORTED_TABLES
    ]

    # ── Ingest tasks: GlueJobOperator writes interval data ──────────────────────

    ingest_tasks = [
        GlueJobOperator(
            task_id           = f"ingest_{table}",
            job_name          = f"ecommerce_ingest_raw_{table}",
            script_location   = ICEBERG_SCRIPT,
            s3_bucket         = S3_BUCKET,
            iam_role_name     = GLUE_ROLE_NAME,
            region_name = REGION,
            script_args       = {
                "--datalake-formats" : "iceberg",
                "--table"               : table,
                "--raw_db"              : RAW_DB,
                "--warehouse_path"      : WAREHOUSE_PATH,
                "--schema_mode"         : "explicit",
                "--auto_create"         : "false",
                "--data_interval_start" : "{{ data_interval_start | ds }}",
                "--data_interval_end"   : "{{ data_interval_end | ds }}",
                "--landing_path"        : (
                    f"s3://{S3_BUCKET}/{LANDING_PREFIX}"
                    "{{ ds }}"
                    f"/{SCHEMA}/{table}/"
                ),
            },
            create_job_kwargs = {
                "GlueVersion"    : "4.0",
                "NumberOfWorkers": 2,
                "WorkerType"     : "G.1X",
            },
            wait_for_completion = True,
            replace_script_file = True,
            aws_conn_id         = AWS_CONN_ID,
        )
        for table in SUPPORTED_TABLES
    ]

    # ── Dependency graph ────────────────────────────────────────────────────────
    # Branch selects ddl_<table> for tables with data.
    # Each ddl task chains to its corresponding ingest task.

    branch = capture_landing_keys()

    for ddl, ingest in zip(ddl_tasks, ingest_tasks):
        branch >> ddl >> ingest