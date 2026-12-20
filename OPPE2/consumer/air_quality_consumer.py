from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, avg, greatest, max as spark_max,
    rank
)
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, DoubleType
)
from pyspark.sql.window import Window

KAFKA = "10.160.0.17:9092"
TOPIC = "air-quality-topic"
CKPT = "/tmp/oppe2-ckpt/run-" + __import__("time").strftime("%Y%m%d%H%M%S")

spark = SparkSession.builder.appName("AirQualityStreamingConsumer").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("city", StringType()),
    StructField("timestamp", TimestampType()),
    StructField("pm25", DoubleType()),
    StructField("pm10", DoubleType()),
    StructField("no2", DoubleType()),
    StructField("so2", DoubleType()),
    StructField("o3", DoubleType()),
    StructField("co", DoubleType()),
    StructField("aqi", DoubleType())
])

kafka_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", "500")
    .load()
)

parsed = (
    kafka_stream
    .select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .filter(col("city").isNotNull() & col("timestamp").isNotNull())
)

parsed = parsed.withColumn(
    "pollutant_max",
    greatest("pm25", "pm10", "no2", "so2", "o3", "co")
)

aggregated = (
    parsed
    .groupBy(
        window(col("timestamp"), "8 hours", "1 hour"),
        col("city")
    )
    .agg(
        avg("aqi").alias("V1_avg_aqi"),
        spark_max("pollutant_max").alias("V2_max_pollutant")
    )
)

def show_ranked(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        print(f"Batch {batch_id}: no data")
        return

    ranking = Window.partitionBy("window").orderBy(
        col("V1_avg_aqi").asc_nulls_last(),
        col("V2_max_pollutant").asc_nulls_last()
    )

    result = (
        batch_df
        .withColumn("rank", rank().over(ranking))
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            "rank", "city", "V1_avg_aqi", "V2_max_pollutant"
        )
        .orderBy("window_start", "rank")
    )

    print(f"\n========== STREAMING OUTPUT BATCH {batch_id} ==========")
    result.show(1000, truncate=False)

query = (
    aggregated.writeStream
    .outputMode("complete").option("checkpointLocation", CKPT)
    .foreachBatch(show_ranked)
    .trigger(processingTime="5 seconds")
    .start()
)

query.awaitTermination()
