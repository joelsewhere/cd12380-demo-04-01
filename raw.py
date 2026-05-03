import pendulum
from pathlib import Path

from airflow.sdk import DAG, task
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

# ── Config ─────────────────────────────────────────────────────────────────────
S3_BUCKET          = "{{ var.value.s3_bucket }}"
LANDING_PREFIX     = "landing/"
WAREHOUSE_LOCATION = f"s3://{S3_BUCKET}/iceberg-warehouse/"
ICEBERG_SCRIPT     = (Path(__file__).parent / "glue_script.py").as_posix()
GLUE_ROLE_NAME     = "dev-lakehouse-glue-role"
AWS_CONN_ID        = "aws_default"
REGION             = "us-east-1"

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
    def capture_landing_keys(ds):

        from airflow.models import Variable

        hook = S3Hook(aws_conn_id=AWS_CONN_ID)
        ingestion_prefix = f"{LANDING_PREFIX}{ds}/"

        # Collect all table prefixes stored 
        # in the data interval and push
        # to the xcom
        return hook.list_prefixes(
            bucket_name=Variable.get('s3_bucket'),
            prefix=ingestion_prefix,
            delimiter='/'
            )
    
    table_keys = capture_landing_keys()

    submit_glue_jobs = GlueJobOperator.partial(
        task_id="ingest",
        aws_conn_id=AWS_CONN_ID,
        script_location=ICEBERG_SCRIPT, # If a local file path, the file is pushed to S3 and wired to the job
        s3_bucket=S3_BUCKET, # Templated variable. Rendered at runtime.
        iam_role_name=GLUE_ROLE_NAME,
        region_name=REGION,
        wait_for_completion=True,
        replace_script_file = True,
        map_index_template="{{ task.script_args['--table'] }}",
        verbose=True, # Surfaces glue job logs in the Airflow UI
        create_job_kwargs={
            "GlueVersion": "5.0",
            "NumberOfWorkers": 2,
            "WorkerType": "G.1X",
            "DefaultArguments": {
                # Tell Glue to load the Iceberg JARs and runtime onto the Spark classpath.
                "--datalake-formats": "iceberg",
                "--conf": (
                    # Register Iceberg's SQL extensions with Spark — adds support for
                    # MERGE INTO, CALL procedures, and other Iceberg-specific syntax.
                    "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions "
                    # Define a Spark catalog named 'iceberg' backed by Iceberg's SparkCatalog
                    # implementation. Tables addressed as iceberg.<db>.<table> route through this.
                    "--conf spark.sql.catalog.iceberg=org.apache.iceberg.spark.SparkCatalog "
                    # Use AWS Glue Data Catalog as the metadata store for this catalog —
                    # databases and tables are persisted to Glue, visible to Athena.
                    "--conf spark.sql.catalog.iceberg.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog "
                    # Use Iceberg's native S3 file IO for reading and writing table data —
                    # avoids HDFS-style overhead and integrates with Iceberg's S3 optimizations.
                    "--conf spark.sql.catalog.iceberg.io-impl=org.apache.iceberg.aws.s3.S3FileIO "
                    # Root S3 location where this catalog stores Iceberg metadata and data files.
                    # New tables created via this catalog land under <warehouse>/<db>/<table>/.
                    f"--conf spark.sql.catalog.iceberg.warehouse={WAREHOUSE_LOCATION} "
                    # Only overwrite partitions that the incoming dataframe touches; leave
                    # other partitions intact. Required for partition-level upserts/replaces.
                    "--conf spark.sql.sources.partitionOverwriteMode=dynamic"
                    ),
                },
            }
    ).expand_kwargs(
        table_keys.map(lambda key: {
            "job_name": f"ingest_raw_{key.strip('/').split('/')[-1]}",
            "script_args": {
                # Table and Job Run specific arguments passed to the glue script
                "--table": key.strip("/").split("/")[-1],
                "--landing_path": f"s3://{S3_BUCKET}/{key}",
                "--ingested_date": "{{ ds }}" # script_args supports templating!
            }
        })
    )