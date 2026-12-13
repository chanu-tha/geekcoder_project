"""Silver layer: parse the nested earthquake features payload into typed, one-row-per-event data."""
from pyspark import pipelines as dp
from pyspark.sql.functions import current_timestamp
from pyspark.sql.types import *

from utilities.earthquake_transformations import (
    parse_payload,
    flatten_payload,
    casted_data
)

CATALOG = spark.conf.get("catalog_name")
BRONZE_SCHEMA = spark.conf.get("bronze_layer")
SILVER_SCHEMA = spark.conf.get("silver_layer")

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


@dp.temporary_view(
    name="earthquake_events_stg",
    comment="Parse the nested features payload into a typed array for downstream usage",
)
@dp.expect_or_drop("valid_event_id", "id IS NOT NULL")
@dp.expect("valid_coordinates", "latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180")
def silver_events():
    """Parse, flatten, and type-cast the bronze earthquake events."""
    return (
      spark.readStream.table(f"{CATALOG}.{BRONZE_SCHEMA}.earthquake_events")
        .transform(parse_payload, schema=schema, payload_col="features")
        .transform(flatten_payload, explode_col="features")
        .transform(casted_data)
    )

dp.create_streaming_table(
  name=f"{CATALOG}.{SILVER_SCHEMA}.earthquake_events",
  comment="Deduplicated latest state of all earthquake events"
)

dp.create_auto_cdc_flow(
  target=f"{CATALOG}.{SILVER_SCHEMA}.earthquake_events",
  source="earthquake_events_stg",
  keys=["id"],
  sequence_by="updated",
  stored_as_scd_type=1
)


