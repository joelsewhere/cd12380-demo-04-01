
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

sc          = SparkContext()
glueContext = GlueContext(sc)
spark       = glueContext.spark_session
job         = Job(glueContext)
job.init(args["JOB_NAME"], args)


# ── Set up locations ────────────────────────────────────────────────────────────

table = args["table"]
landing_path = args["landing_path"]

spark.sql("CREATE NAMESPACE IF NOT EXISTS raw")

ICEBERG_TABLE = f"raw.{table}"

# ── Read landing files ──────────────────────────────────────────────────────────

ingested_date = args["ingested_date"]

df = spark.read.option("header", "true").option("inferSchema", "true").csv(landing_path)

if df.rdd.isEmpty():
    print(f"No files at {landing_path} — skipping.")
    job.commit()

# Add ingested_date column
df = df.withColumn("ingested_date", F.lit(ingested_date))

# ── Write to Iceberg ────────────────────────────────────────────────────────────

def table_exists() -> bool:
    """Check the Iceberg/Glue catalog for the target table."""
    try:
        spark.sql(f"DESCRIBE TABLE {ICEBERG_TABLE}")
        return True
    except Exception:
        return False

if not table_exists():
    (
        df.writeTo(ICEBERG_TABLE)
        .partitionedBy("ingested_date")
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