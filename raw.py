import pendulum
from pathlib import Path

from airflow.sdk import DAG, task
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

# ── Config ─────────────────────────────────────────────────────────────────────
S3_BUCKET       = "l4-lakehouse-dev-753900908173"
LANDING_PREFIX  = "landing/"
SCHEMA          = "ecommerce"
RAW_DB          = "raw"
ICEBERG_SCRIPT  = (Path(__file__).parent / "glue_script.py").as_posix()
WAREHOUSE_PATH  = f"s3://{S3_BUCKET}/iceberg-warehouse/"
ATHENA_OUTPUT   = f"s3://{S3_BUCKET}/athena-results/"
GLUE_ROLE_NAME  = "dev-lakehouse-glue-role"
AWS_CONN_ID     = "aws_default"
REGION          = "us-east-1"
ATHENA_CONN_ID  = "aws_default"


with DAG(
    dag_id="raw_ingester_iceberg",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 1, 2, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    max_active_tasks=2,
) as dag:

    @task
    def capture_landing_keys(ds) -> list[str]:

        hook = S3Hook(aws_conn_id=AWS_CONN_ID)
        ingestion_prefix = f"{LANDING_PREFIX}{ds}/"

        return hook.list_prefixes(
            bucket_name=S3_BUCKET,
            prefix=ingestion_prefix,
            delimiter='/'
            )
    
    table_keys = capture_landing_keys()

    submit_glue_jobs = GlueJobOperator.partial(
        task_id="ingest",
        aws_conn_id=AWS_CONN_ID,
        script_location=ICEBERG_SCRIPT,
        s3_bucket=S3_BUCKET,
        iam_role_name=GLUE_ROLE_NAME,
        region_name=REGION,
        wait_for_completion=True,
        replace_script_file = True,
        map_index_template="{{ task.script_args['--table'] }}",
        verbose=True,
        create_job_kwargs={
            "GlueVersion": "4.0",
            "NumberOfWorkers": 2,
            "WorkerType": "G.1X",
            "DefaultArguments": {
                "--datalake-formats": "iceberg",
                "--conf": (
                    "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions "
                    "--conf spark.sql.catalog.spark_catalog=org.apache.iceberg.spark.SparkSessionCatalog "
                    "--conf spark.sql.catalog.spark_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog "
                    "--conf spark.sql.catalog.spark_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO "
                    f"--conf spark.sql.catalog.spark_catalog.warehouse=s3://{S3_BUCKET}/iceberg-warehouse/ "
                    "--conf spark.sql.sources.partitionOverwriteMode=dynamic "
                ),
            }
    }
    ).expand_kwargs(
        table_keys.map(lambda key: {
            "job_name": f"ingest_raw_{key.strip('/').split('/')[-1]}",
            "script_args": {
                "--table": key.strip("/").split("/")[-1],
                "--landing_path": f"s3://{S3_BUCKET}/{key}",
                "--ingested_date": "{{ ds }}"
            }
        })
    )