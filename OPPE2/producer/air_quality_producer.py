from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, to_timestamp, date_trunc, min as spark_min,
    max as spark_max, sequence, explode, expr,
    last, row_number, struct, to_json
)

spark = SparkSession.builder.appName("AirQualityBatchProducer").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

INPUT = "gs://oppe2-streaming-project-df614751-5062-4d69-80f/raw/globalAirQuality.csv"
BROKER = "10.160.0.17:9092"
TOPIC = "air-quality-topic"

metrics = ["aqi", "pm25", "pm10", "no2", "so2", "o3", "co"]

# Read raw data from GCS
raw = spark.read.option("header", True).option("mode", "PERMISSIVE").csv(INPUT)

# Parse timestamp and required numeric fields; remove malformed records
df = raw.withColumn(
    "event_timestamp", to_timestamp(col("timestamp"))
)

for field in metrics:
    df = df.withColumn(field, col(field).cast("double"))

df = df.filter(
    col("event_timestamp").isNotNull()
    & col("city").isNotNull()
    & col("city").cast("string").isNotNull()
)

for field in metrics:
    df = df.filter(col(field).isNotNull())

# Normalize timestamps to the hour
df = df.withColumn("hour", date_trunc("hour", col("event_timestamp")))

# If multiple records exist in a city/hour, keep the latest record
dedup_window = Window.partitionBy("city", "hour").orderBy(
    col("event_timestamp").desc()
)

df = (
    df.withColumn("rn", row_number().over(dedup_window))
      .filter(col("rn") == 1)
      .drop("rn")
)

# Create hourly timestamp grid for each city
city_bounds = df.groupBy("city").agg(
    spark_min("hour").alias("start_hour"),
    spark_max("hour").alias("end_hour")
)

grid = city_bounds.select(
    col("city"),
    explode(
        sequence(
            col("start_hour"),
            col("end_hour"),
            expr("INTERVAL 1 HOUR")
        )
    ).alias("hour")
)

# Left join actual records onto hourly grid
hourly = grid.join(
    df.select("city", "hour", *metrics),
    ["city", "hour"],
    "left"
)

# Fill missing values using the immediately preceding valid hour
fill_window = (
    Window.partitionBy("city")
    .orderBy("hour")
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)

for field in metrics:
    hourly = hourly.withColumn(
        field,
        last(col(field), ignorenulls=True).over(fill_window)
    )

# Remove any rows that still lack required metric values
hourly = hourly.filter(
    col("aqi").isNotNull()
)

# Build JSON Kafka payload
payload = to_json(
    struct(
        col("city"),
        col("hour").alias("timestamp"),
        *[col(field) for field in metrics]
    )
)

kafka_df = hourly.select(
    col("city").cast("string").alias("key"),
    payload.cast("string").alias("value"),
    col("hour"),
    col("city")
)

# One Spark partition for chronological sequential publication
kafka_df = kafka_df.repartition(1).sortWithinPartitions("hour", "city")

# Publish cleaned records to the dedicated Kafka broker
(
    kafka_df.select("key", "value")
    .write
    .format("kafka")
    .option("kafka.bootstrap.servers", BROKER)
    .option("topic", TOPIC)
    .save()
)

print("Batch producer completed: cleaned hourly records published to Kafka.")

spark.stop()
