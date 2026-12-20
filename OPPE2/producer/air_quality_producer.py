"""
PySpark batch producer (runs on Dataproc).

GCS raw CSV -> clean/validate -> one record per city-hour -> full hourly grid
-> fill missing hours from the immediately preceding hour (per city)
-> publish JSON to Kafka on vm-1 in chronological order (hour, city), key = city.
"""
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, to_timestamp, date_trunc, trim, lit, when,
    min as spark_min, max as spark_max, sequence, explode, expr,
    last, row_number, struct, to_json,
)

import sys
INPUT = sys.argv[1] if len(sys.argv) > 1 else "gs://oppe2-streaming-project-df614751-5062-4d69-80f/raw/globalAirQuality.csv"
BROKER = "10.160.0.17:9092"
TOPIC = "air-quality-topic"
METRICS = ["aqi", "pm25", "pm10", "no2", "so2", "o3", "co"]

spark = SparkSession.builder.appName("AirQualityBatchProducer").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def log(msg):
    print(f"[PRODUCER] {msg}", flush=True)


# 1. Read raw data from GCS
raw = spark.read.option("header", True).option("mode", "PERMISSIVE").csv(INPUT).cache()
n_raw = raw.count()
log(f"Stage 1 | Raw rows read from GCS              : {n_raw}")

# 2. Validate: parseable timestamp, non-empty city, numeric and non-negative metrics
df = (
    raw.withColumn("city", trim(col("city")))
    .withColumn("event_timestamp", to_timestamp(col("timestamp")))
)
for m in METRICS:
    df = df.withColumn(m, col(m).cast("double"))

valid = col("event_timestamp").isNotNull() & col("city").isNotNull() & (col("city") != "")
for m in METRICS:
    valid = valid & col(m).isNotNull() & (col(m) >= 0)

df = df.withColumn("is_valid", when(valid, True).otherwise(False)).cache()
clean = df.filter(col("is_valid")).drop("is_valid")
n_clean = clean.count()
log(f"Stage 2 | Malformed/corrupt rows dropped      : {n_raw - n_clean}")
if n_raw - n_clean > 0:
    log("Sample of dropped rows:")
    df.filter(~col("is_valid")).select("timestamp", "city", *METRICS).show(3, truncate=False)

# 3. Handle unsorted input / duplicates: truncate to hour, keep latest event per city-hour
clean = clean.withColumn("hour", date_trunc("hour", col("event_timestamp")))
latest_first = Window.partitionBy("city", "hour").orderBy(col("event_timestamp").desc())
dedup = (
    clean.withColumn("rn", row_number().over(latest_first))
    .filter(col("rn") == 1)
    .drop("rn")
    .cache()
)
n_dedup = dedup.count()
log(f"Stage 3 | Duplicate city-hours removed        : {n_clean - n_dedup}")

bounds = dedup.agg(spark_min("hour").alias("s"), spark_max("hour").alias("e")).first()
cities = dedup.select("city").distinct()
n_cities = cities.count()
log(f"Stage 3 | Cities: {n_cities} | hour range (computed, input order not assumed): "
    f"{bounds.s} -> {bounds.e}")

# 4. Full city x hour grid, then fill gaps from the immediately preceding hour
hours = spark.range(1).select(
    explode(sequence(lit(bounds.s), lit(bounds.e), expr("INTERVAL 1 HOUR"))).alias("hour")
)
grid = cities.crossJoin(hours)
n_grid = grid.count()

hourly = (
    grid.join(dedup.select("city", "hour", *METRICS), ["city", "hour"], "left")
    .withColumn("is_filled", col("aqi").isNull())
)
fill_window = (
    Window.partitionBy("city").orderBy("hour")
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)
for m in METRICS:
    hourly = hourly.withColumn(m, last(col(m), ignorenulls=True).over(fill_window))

# Hours before a city's first valid record have no preceding hour to copy from
hourly = hourly.filter(col("aqi").isNotNull()).cache()
n_final = hourly.count()
n_filled = hourly.filter(col("is_filled")).count()
log(f"Stage 4 | Expected city-hours (grid)          : {n_grid}")
log(f"Stage 4 | Missing hours filled from prev hour : {n_filled}")
log(f"Stage 4 | Leading hours with nothing to copy  : {n_grid - n_final}")
if n_filled > 0:
    log("Sample of filled rows:")
    hourly.filter(col("is_filled")).orderBy("city", "hour") \
        .select("city", "hour", "aqi", "pm25", "pm10").show(3, truncate=False)

# 5. Build JSON payload and publish in chronological order (single partition)
payload = to_json(struct(col("city"), col("hour").alias("timestamp"),
                         *[col(m) for m in METRICS]))
out = (
    hourly.select(col("city").alias("key"), payload.alias("value"), "hour", "city")
    .repartition(1)
    .sortWithinPartitions("hour", "city")
)

log("Stage 5 | Sample of records being published:")
out.select("key", "value").show(3, truncate=False)

(
    out.select("key", "value")
    .write.format("kafka")
    .option("kafka.bootstrap.servers", BROKER)
    .option("topic", TOPIC)
    .save()
)

log(f"Stage 5 | Records published to Kafka          : {n_final} -> {TOPIC} @ {BROKER}")
spark.stop()
