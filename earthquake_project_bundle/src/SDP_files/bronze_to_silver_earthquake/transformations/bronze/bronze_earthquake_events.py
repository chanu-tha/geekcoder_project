"""Bronze layer: ingest raw earthquake events from the landing volume via Auto Loader."""
from pyspark import pipelines as dp
from pyspark.sql.functions import col


CATALOG = spark.conf.get("catalog_name")
BRONZE_SCHEMA = spark.conf.get("bronze_layer")
SOURCE_PATH = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/earthquake_data/"


@dp.table(
    name=f"{CATALOG}.{BRONZE_SCHEMA}.earthquake_events",
    comment="Raw events ingested via Auto Loader",
)
def bronze_events():
    """Stream new JSON files from the landing volume and add ingestion metadata."""
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .load(SOURCE_PATH)
        .select(
            "*",
            col("_metadata.file_modification_time").alias("_bronze_ingestion_ts"),
            col("_metadata.file_path").alias("_source_path"),
        )
    )
