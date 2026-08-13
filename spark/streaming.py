from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json,
    col,
    round,
    when,
    hour,
    to_timestamp
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType
)

# --------------------------------------------------
# 1. Create Spark session
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("SmartEnergyStreaming")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("Spark started.")
print("Spark version:", spark.version)


# --------------------------------------------------
# 2. Define incoming Kafka message schema
# --------------------------------------------------

schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("global_active_power", DoubleType(), True),
    StructField("global_reactive_power", DoubleType(), True),
    StructField("voltage", DoubleType(), True),
    StructField("global_intensity", DoubleType(), True),
    StructField("sub_metering_1", DoubleType(), True),
    StructField("sub_metering_2", DoubleType(), True),
    StructField("sub_metering_3", DoubleType(), True)
])


# --------------------------------------------------
# 3. Read stream from Kafka
# --------------------------------------------------

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "172.24.64.1:9092")
    .option("subscribe", "energy-readings")
    .option("startingOffsets", "earliest")
    .load()
)


# --------------------------------------------------
# 4. Convert Kafka value from binary to string
# --------------------------------------------------

json_df = kafka_df.select(
    col("value").cast("string").alias("json_value")
)


# --------------------------------------------------
# 5. Parse JSON and remove invalid messages
# --------------------------------------------------

energy_df = (
    json_df
    .select(
        from_json(
            col("json_value"),
            schema
        ).alias("data")
    )
    .select("data.*")
    .filter(col("timestamp").isNotNull())
)


# --------------------------------------------------
# 6. Convert timestamp
# --------------------------------------------------

energy_df = energy_df.withColumn(
    "timestamp",
    to_timestamp(col("timestamp"))
)


# --------------------------------------------------
# 7. Calculate energy consumption
# --------------------------------------------------

energy_df = energy_df.withColumn(
    "energy_consumption",
    round(
        col("global_active_power") / 60,
        4
    )
)


# --------------------------------------------------
# 8. Detect high-power anomalies
# --------------------------------------------------

energy_df = energy_df.withColumn(
    "anomaly",
    when(
        col("global_active_power") > 5.0,
        "HIGH_POWER"
    ).otherwise("NORMAL")
)


# --------------------------------------------------
# 9. Extract hour from timestamp
# --------------------------------------------------

energy_df = energy_df.withColumn(
    "hour",
    hour(col("timestamp"))
)


# --------------------------------------------------
# 10. Detect peak usage hours
# --------------------------------------------------
# Peak period defined as 6 PM to 10 PM.

energy_df = energy_df.withColumn(
    "peak_hour",
    when(
        (col("hour") >= 18) &
        (col("hour") < 22),
        "PEAK"
    ).otherwise("OFF_PEAK")
)


# --------------------------------------------------
# 11. Save processed streaming data
# --------------------------------------------------

query = (
    energy_df.writeStream
    .format("parquet")
    .outputMode("append")
    .option(
        "path",
        "/mnt/d/smart-energy-monitoring/output/energy_processed"
    )
    .option(
        "checkpointLocation",
        "/mnt/d/smart-energy-monitoring/checkpoints/energy_processed"
    )
    .start()
)


print("Spark Streaming is running...")
print("Saving processed energy data...")
print("Peak-hour detection: 18:00 - 22:00")
print("High-power threshold: > 5.0 kW")

query.awaitTermination()