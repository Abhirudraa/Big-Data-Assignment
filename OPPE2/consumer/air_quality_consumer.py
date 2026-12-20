"""
Spark Structured Streaming consumer (runs on Dataproc).

Kafka (vm-1) -> parse JSON -> 8-hour windows sliding every 1 hour (event time)
-> V1 = avg AQI, V2 = max of (pm25, pm10, no2, so2, o3, co)
-> rank all cities per window: lower V1 first, tie-break lower V2.

Each window is printed once, when the watermark closes it (append mode).
Partial windows (fewer than window-hours of data, i.e. the start of the dataset)
are skipped, so only valid full windows are ranked.

Default = required spec (8h window, 1h slide). Demo override example:
  gcloud dataproc jobs submit pyspark consumer/air_quality_consumer.py ... -- --window-hours 3
"""
import argparse
import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, avg, greatest, count, rank,
    max as spark_max, round as spark_round,
)
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, DoubleType,
)
from pyspark.sql.window import Window

parser = argparse.ArgumentParser()
parser.add_argument("--bootstrap", default="10.160.0.17:9092")
parser.add_argument("--topic", default="air-quality-topic")
parser.add_argument("--window-hours", type=int, default=8)
parser.add_argument("--slide-hours", type=int, default=1)
parser.add_argument("--records-per-batch", type=int, default=50)  # 50 cities = 1 hour of data
parser.add_argument("--expected-cities", type=int, default=50)
args = parser.parse_args()

WINDOW = f"{args.window_hours} hours"
SLIDE = f"{args.slide_hours} hours"
CKPT = "/tmp/oppe2-ckpt/run-" + time.strftime("%Y%m%d%H%M%S")  # HDFS (cluster default FS)

spark = (
    SparkSession.builder.appName("AirQualityStreamingConsumer")
    .config("spark.sql.shuffle.partitions", "6")  # small data: avoid 200 state-store tasks per batch
    .getOrCreate()
)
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
    StructField("aqi", DoubleType()),
])

# 1. Ingest from Kafka
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", args.bootstrap)
    .option("subscribe", args.topic)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", str(args.records_per_batch))
    .option("failOnDataLoss", "false")
    .load()
)

# 2. Parse JSON and compute the per-record pollutant spike
events = (
    raw.select(from_json(col("value").cast("string"), schema).alias("d"))
    .select("d.*")
    .filter(col("city").isNotNull() & col("timestamp").isNotNull() & col("aqi").isNotNull())
    .withColumn("pollutant_max", greatest("pm25", "pm10", "no2", "so2", "o3", "co"))
)

# 3. Sliding event-time windows with a watermark so finished windows can be emitted
windowed = (
    events
    .withWatermark("timestamp", "2 hours")
    .groupBy(window(col("timestamp"), WINDOW, SLIDE).alias("w"), col("city"))
    .agg(
        avg("aqi").alias("V1_avg_aqi"),
        spark_max("pollutant_max").alias("V2_max_pollutant"),
        count("*").alias("hours_in_window"),
    )
)

rank_spec = Window.partitionBy("window_start").orderBy(
    col("V1_avg_aqi").asc(), col("V2_max_pollutant").asc()
)


# 4. Rank every closed window and print it
def emit_ranked(batch_df, batch_id):
    full = (
        batch_df.filter(col("hours_in_window") == args.window_hours)
        .select(
            col("w.start").alias("window_start"),
            col("w.end").alias("window_end"),
            "city", "V1_avg_aqi", "V2_max_pollutant",
        )
        .withColumn("rank", rank().over(rank_spec))
        .cache()
    )
    starts = [r.window_start for r in
              full.select("window_start").distinct().orderBy("window_start").collect()]

    if not starts:
        print(f"[batch {batch_id}] no completed {WINDOW} window yet (waiting for watermark)",
              flush=True)
        full.unpersist()
        return

    for ws in starts:
        rows = full.filter(col("window_start") == ws).orderBy("rank", "city")
        n = rows.count()
        we = rows.first().window_end
        print(f"\n===== Batch {batch_id} | Window {ws} -> {we} | "
              f"cities ranked: {n}/{args.expected_cities} =====", flush=True)
        rows.select(
            "rank", "city",
            spark_round("V1_avg_aqi", 3).alias("V1_avg_aqi"),
            spark_round("V2_max_pollutant", 3).alias("V2_max_pollutant"),
        ).show(args.expected_cities + 10, truncate=False)

    full.unpersist()


query = (
    windowed.writeStream
    .outputMode("append")
    .option("checkpointLocation", CKPT)
    .foreachBatch(emit_ranked)
    .trigger(processingTime="5 seconds")
    .start()
)

query.awaitTermination()
