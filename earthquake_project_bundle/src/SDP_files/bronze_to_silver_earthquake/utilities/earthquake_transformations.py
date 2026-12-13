from pyspark.sql import DataFrame
from pyspark.sql.functions import col, expr, from_json, explode, current_timestamp, timestamp_millis
from pyspark.sql.types import *


def parse_payload(
    df: DataFrame,
    schema: StructType | str,
    payload_col: str,
    rescued_col: str = "_rescued_data"
):

    options = {"rescuedDataColumn": "_rescued_data"} if rescued_col else {}
    return (
        df.withColumns({
        payload_col: from_json(col(payload_col), schema, options),
        "_silver_load_ts": current_timestamp(),
        })
    )

def flatten_payload(
    df: DataFrame,
    explode_col: str
):

    return (
        df.withColumn(explode_col, explode(col(explode_col)))
          .select(
            f"{explode_col}.id",
            f"{explode_col}.properties.*",
            col(f"{explode_col}.geometry.coordinates")[0].alias("longitude"),
            col(f"{explode_col}.geometry.coordinates")[1].alias("latitude"),
            col(f"{explode_col}.geometry.coordinates")[2].alias("depth"),
            "_silver_load_ts",
            "_rescued_data")
    )

def casted_data(df: DataFrame) -> DataFrame:
    return df.withColumns({
        "time": timestamp_millis(expr("try_cast(time AS BIGINT)")),
        "updated": timestamp_millis(expr("try_cast(updated AS BIGINT)")),
        "mag": expr("try_cast(mag AS DOUBLE)"),
        "nst": expr("try_cast(nst AS INT)"),
        "sig": expr("try_cast(sig AS INT)"),
        "tsunami": expr("try_cast(tsunami AS INT)"),
        "felt": expr("try_cast(felt AS INT)"),
    })