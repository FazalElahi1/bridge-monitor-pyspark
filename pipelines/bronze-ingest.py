import os
import sys

print("Script started")

python_exec = f'"{sys.executable}"' 

os.environ["PYSPARK_PYTHON"] = python_exec
os.environ["PYSPARK_DRIVER_PYTHON"] = python_exec

print(f"Using Python executable for PySpark: {python_exec}")

from pyspark.sql import SparkSession
print("Imports done")

from pyspark.sql.functions import col, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

RAW_SCHEMA = StructType([
    StructField("event_time", StringType()),
    StructField("bridge_id", StringType()),
    StructField("sensor_type", StringType()),
    StructField("value", DoubleType()),
    StructField("ingest_time", StringType())
])
print("Before streaming start")
def run_bronze_ingest():
    spark = SparkSession.builder \
        .appName("BronzeIngest") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()

    temperature_stream = spark.readStream.schema(RAW_SCHEMA) \
        .json("streams/bridge_temperature/")
    vibration_stream = spark.readStream.schema(RAW_SCHEMA) \
        .json("streams/bridge_vibration/")
    tilt_stream = spark.readStream.schema(RAW_SCHEMA) \
        .json("streams/bridge_tilt/")

    # Apply transformations and reassign variables
    temperature_stream = temperature_stream.withColumn("event_time_ts", to_timestamp(col("event_time")))
    temperature_stream = temperature_stream.withColumn("ingest_time_ts", to_timestamp(col("ingest_time")))

    vibration_stream = vibration_stream.withColumn("event_time_ts", to_timestamp(col("event_time")))
    vibration_stream = vibration_stream.withColumn("ingest_time_ts", to_timestamp(col("ingest_time")))

    tilt_stream = tilt_stream.withColumn("event_time_ts", to_timestamp(col("event_time")))
    tilt_stream = tilt_stream.withColumn("ingest_time_ts", to_timestamp(col("ingest_time")))

    queries = []

    queries.append(
        temperature_stream.writeStream
            .outputMode("append")
            .format("parquet")
            .option("path", "bronze/bridge_temperature")
            .option("checkpointLocation", "checkpoints/bronze_temperature")
            .start()
    )

    queries.append(
        vibration_stream.writeStream
            .outputMode("append")
            .format("parquet")
            .option("path", "bronze/bridge_vibration")
            .option("checkpointLocation", "checkpoints/bronze_vibration")
            .start()
    )

    queries.append(
        tilt_stream.writeStream
            .outputMode("append")
            .format("parquet")
            .option("path", "bronze/bridge_tilt")
            .option("checkpointLocation", "checkpoints/bronze_tilt")
            .start()
    )

    for q in queries:
        print("Streaming queries started, awaiting termination...")

        q.awaitTermination()

if __name__ == "__main__":
    run_bronze_ingest()
    print("End of script")
