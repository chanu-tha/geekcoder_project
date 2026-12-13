"""Schemas describing the raw USGS earthquake feed payloads.

The bronze ``features`` column holds a top-level JSON array of feature
objects, so it is parsed as an array of ``feature_schema`` directly to
capture corrupted feature records via the rescued data column.
"""
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)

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

## isolate the schema for ONE earthquake feature
feature_schema = StructType([
    StructField("id", StringType()),
    StructField("properties", properties_schema),
    StructField("geometry", geometry_schema),
])

## bronze `features` is a top-level JSON array of feature objects, so parse
## it as an array directly to capture corrupted feature records
features_schema = ArrayType(feature_schema)
