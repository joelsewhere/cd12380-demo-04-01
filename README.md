## `raw_ingester_iceberg`

### Setup
1. Create an Amazon Web Services connection named `amazon_default`
1. Create an Airflow Variable named `s3_bucket` set to your student s3 bucket. 

###  Pipeline Summary 

#### Airflow DAG (`raw.py`)
- Runs daily
- Lists the table sub-prefixes under `s3://<bucket>/landing/<ds>/` to discover which tables have data for the run's date.
- Dynamically maps a Glue job per discovered table using `GlueJobOperator.partial(...).expand_kwargs(...)`, naming each glue job `ingest_raw_<table>`.
- Configures every Glue job with Iceberg-on-Glue settings: SQL extensions, an `iceberg` Spark catalog backed by the Glue Data Catalog, S3FileIO, and dynamic partition overwrite mode.

#### Glue script (`glue_script.py`)
- Reads run-specific args (`--table`, `--landing_path`, `--ingested_date`) and initializes Spark and Glue contexts 
- Reads the landing CSV(s) from the table's S3 prefix into a DataFrame with header detection and schema inference.
- Short-circuits via `job.commit()` if the landing prefix is empty.
- Partitions the data by the airflow `ds` date.
- Targets `iceberg.raw.<table>` and branches on whether the table already exists:
  - **First run** — creates the Iceberg table partitioned by `ingested_date`
  - **Subsequent runs** — calls `.overwritePartitions()`, which replaces only the partition(s) the dataframe touches and leaves historical partitions untouched.