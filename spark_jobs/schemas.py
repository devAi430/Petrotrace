from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)

telemetry_schema = StructType([
    StructField("ts", StringType(), False),
    StructField("site_id", StringType(), False),
    StructField("asset_id", StringType(), False),
    StructField("metric", StringType(), False),
    StructField("value", DoubleType(), False),
    StructField("unit", StringType(), True),
])
