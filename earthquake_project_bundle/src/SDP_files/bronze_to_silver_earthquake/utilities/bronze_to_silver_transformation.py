
from pyspark import pipelines as dp  
from pyspark.sql.functions import col, expr, from_json, explode, current_timestamp, timestamp_millis
from pyspark.sql.types import *


@dp.table(
  name="geekcoder_project_dev.bronze.earthquake_events",
  comment="Raw events ingested via Auto Loader"
)
def bronze_events():
  return (
    spark.readStream
      .format("cloudFiles")
      .option("cloudFiles.format", "json")
      .load("/Volumes/geekcoder_project_dev/bronze/earthquake_data/")
      .select("*",
              col("_metadata.file_modification_time").alias("_bronze_ingestion_ts"),
              col("_metadata.file_path").alias("_source_path")
              )
  )


@dp.table(
  name="geekcoder_project_dev.silver.earthquake_events",
  comment="Parse the nested features payload into a typed array for downstream usage")
def silver_events():
  df = (
    spark.readStream.table("geekcoder_project_dev.bronze.earthquake_events")
      .withColumn("features", 
                  from_json(col("features"), schema, {"rescuedDataColumn": "_rescued_data"}))
      .withColumn("_silver_load_ts", current_timestamp())
  )

  df = (
        df.withColumn("features", explode(col("features")))
          .select(
            "features.id",
            "features.properties.*",
            col("features.geometry.coordinates")[0].alias("longitude"),
            col("features.geometry.coordinates")[1].alias("latitude"),
            col("features.geometry.coordinates")[2].alias("depth"),
            "_silver_load_ts",
            "_rescued_data"
          )
  )

  df = (
        df.withColumn("time", timestamp_millis(expr("try_cast(time AS BIGINT)")))
          .withColumn("updated", timestamp_millis(expr("try_cast(updated AS BIGINT)")))
          .withColumn("mag", col("mag").cast("double"))
          .withColumn("nst", col("nst").cast("double"))
          .withColumn("sig", col("sig").cast("double"))
          .withColumn("tsunami", col("tsunami").cast("double"))
          .withColumn("felt", col("felt").cast("double"))
  )

  return df


properties_schema = StructType([
    StructField("mag", StringType()),
    StructField("place", StringType()),
    StructField("time", StringType()),
    StructField("updated", StringType()),
    StructField("tz", StringType()),
    StructField("url", StringType()),
    StructField("detail", StringType()),
    StructField("felt", StringType()),
    StructField("cdi", StringType()),
    StructField("mmi", StringType()),
    StructField("alert", StringType()),
    StructField("status", StringType()),
    StructField("tsunami", StringType()),
    StructField("sig", StringType()),
    StructField("net", StringType()),
    StructField("code", StringType()),
    StructField("ids", StringType()),
    StructField("sources", StringType()),
    StructField("types", StringType()),
    StructField("nst", StringType()),
    StructField("dmin", StringType()),
    StructField("rms", StringType()),
    StructField("gap", StringType()),
    StructField("magType", StringType()),
    StructField("type", StringType()),
    StructField("title", StringType()),
])

## sample, "coordinates": [-116.911, 34.36533, 1.8]
geometry_schema = StructType([
  StructField("coordinates", ArrayType(DoubleType()))
])

feature_schema = StructType([
  StructField("id", StringType()),
  StructField("properties", properties_schema),
  StructField("geometry", geometry_schema)
]) 

## isolate the schema for ONE earthquake feature; bronze `features` is a top-level JSON
## array of feature objects, so parse it as an array directly to capture corrupted feature records
schema = ArrayType(feature_schema)


bronze_events()
silver_events()