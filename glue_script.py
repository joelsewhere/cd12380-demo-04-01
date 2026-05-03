
import sys
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

# ── Read job arguments ────────────────────────────────────────────────────────
args = getResolvedOptions(sys.argv, [
    "JOB_NAME", 
    "table", 
    "landing_path",
    "ingested_date",
])

# ── Configure spark ───────────────────────────────────────────────────────────

# Create the low-level SparkContext — the engine that manages cluster resources,
# schedules tasks across executors, and underpins every distributed operation.
# Exactly one SparkContext exists per Java Virtual Machine (JVM).
sc = SparkContext()

# Wrap the SparkContext with Glue-specific functionality: DynamicFrames, the
# Glue Data Catalog reader/writer, job bookmarks, and Glue's connection registry.
glueContext = GlueContext(sc)

# Pull the high-level SparkSession out of the GlueContext. This is the entry
# point for spark.sql(), spark.read.csv(), spark.createDataFrame(), etc.
spark = glueContext.spark_session

# Create a Glue Job tracking object for run-level features: bookmarks, run
# state, metrics, and integration with the Glue console run history.
job = Job(glueContext)

# Initialize the Job with its name and command-line args. Wires up bookmarks
# so re-runs can resume from prior state, registers the run with Glue, and
# starts metrics collection. Pair with job.commit() at the end of the script.
job.init(args["JOB_NAME"], args)


# ── Set up locations ────────────────────────────────────────────────────────────

table = args["table"]
landing_path = args["landing_path"]

ICEBERG_TABLE = f"iceberg.raw.{table}"

# ── Read landing files ──────────────────────────────────────────────────────────

ingested_date = args["ingested_date"]

df = spark.read.option("header", "true").option("inferSchema", "true").csv(landing_path)

if df.rdd.isEmpty():
    print(f"No files at {landing_path} — skipping.")
    job.commit() # Short circuit the job

# Add ingested_date column
df = df.withColumn("ingested_date", F.lit(ingested_date))

# ── Write to Iceberg ────────────────────────────────────────────────────────────

def table_exists() -> bool:
    """Check the Iceberg/Glue catalog for the target table."""
    try:
        spark.sql(f"DESCRIBE TABLE {ICEBERG_TABLE}")
        return True
    except:
        return False

if not table_exists():
    (
        df
        .writeTo(ICEBERG_TABLE)
        # Set partition column
        .partitionedBy("ingested_date")
        # Use Iceberg as the table format
        .using("iceberg")
        # Set Parquet as the storage format for data files
        .tableProperty("write.format.default", "parquet")
        # Snappy compression: high write speed, high read speed, moderate storage costs
        .tableProperty("write.parquet.compression-codec", "snappy")
        .create()
    )
    print(f"[{table}] Created Iceberg table: {ICEBERG_TABLE}")
else:
    
    (    
    df.writeTo(ICEBERG_TABLE)
    # Overwrite individual partitions
    .overwritePartitions()
    )
    print(f"[{table}] Overwrote partition ingested_date={ingested_date}")

count = spark.sql(f"""
    SELECT COUNT(*) FROM {ICEBERG_TABLE}
    WHERE ingested_date = '{ingested_date}'
""").collect()[0][0]
print(f"[{table}] {count:,} rows in partition ingested_date={ingested_date}")

job.commit()
