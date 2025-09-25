import os
from io import BytesIO

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType
from pyspark.sql.functions import col, current_timestamp, lit, pandas_udf
from pyspark.sql import DataFrame

from fastavro import schemaless_reader

os.makedirs("data", exist_ok=True)

spark = (
    SparkSession.builder
    .appName("kafka-foreachBatch-avro")
    .config("spark.sql.execution.arrow.pyspark.enabled", "true")
    .getOrCreate()
)

checkpoint  = "./checkpoint_hsutest"
output_path = "./data"   

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "hsudemo")
    .option("startingOffsets", "latest")
    .option("maxOffsetsPerTrigger", 100)
    .load()
)

AVRO_SCHEMA = {
    "type": "record",
    "name": "HsuEvent",
    "namespace": "lab.hsu",
    "fields": [
        {"name": "user",   "type": "string"},
        {"name": "event",  "type": "string"},
        {"name": "amount", "type": "double"},
        {"name": "ts",     "type": "long"},
    ],
}

decoded_schema = StructType([
    StructField("user",   StringType(), True),
    StructField("event",  StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("ts",     LongType(),   True),
])

@pandas_udf(decoded_schema)
def avro_decode_udf(value_series):
    import pandas as pd
    rows = []
    for b in value_series:
        if b is None:
            rows.append({"user": None, "event": None, "amount": None, "ts": None})
            continue
        bio = BytesIO(b)
        rec = schemaless_reader(bio, AVRO_SCHEMA)
        rows.append(rec)
    return pd.DataFrame(rows)

def write_batch(batch_df: DataFrame, batch_id: int):
    decoded = (
        batch_df.select(
            avro_decode_udf(col("value")).alias("data"),
            col("topic"), col("partition"), col("offset"),
            col("timestamp").alias("kafka_ts")
        )
        .select(
            col("data.*"),
            col("topic"), col("partition"), col("offset"), col("kafka_ts")
        )
        .withColumn("batch_id", lit(batch_id))
        .withColumn("ingest_ts", current_timestamp())
    )

    (decoded.write
        .mode("append")
        .partitionBy("batch_id")
        .parquet(output_path))

query = (
    raw.writeStream
    .foreachBatch(write_batch)
    .outputMode("append")
    .option("checkpointLocation", checkpoint)
    .start()
)

query.awaitTermination()