from pyspark.sql import SparkSession
from pyspark.sql.functions import window, col, from_json
from pyspark.sql.types import StructType, StructField, StringType

KAFKA_BOOTSTRAP = "10.160.0.10:9092"
KAFKA_TOPIC = "streaming-topic"

PROJECT_ID = "project-df614751-5062-4d69-80f"
BUCKET_NAME = f"kafka-spark-streaming-{PROJECT_ID}"
CHECKPOINT = f"gs://{BUCKET_NAME}/checkpoints/consumer_v2"

schema = StructType([
    StructField("record_id", StringType(), True),
    StructField("producer_id", StringType(), True),
    StructField("message", StringType(), True),
    StructField("event_timestamp", StringType(), True)
])

spark = (
    SparkSession.builder
    .appName("KafkaStructuredStreamingWindowCount")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

raw_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "latest")
    .option("maxOffsetsPerTrigger", "100")
    .load()
)

parsed_df = (
    raw_df
    .select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .withColumn("event_timestamp", col("event_timestamp").cast("timestamp"))
    .filter(col("event_timestamp").isNotNull())
)

windowed_counts = (
    parsed_df
    .groupBy(
        window(col("event_timestamp"), "10 seconds"),
        col("producer_id")
    )
    .count()
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("producer_id"),
        col("count")
    )
)

query = (
    windowed_counts.writeStream
    .format("console")
    .outputMode("update")
    .option("truncate", "false")
    .option("checkpointLocation", CHECKPOINT)
    .trigger(processingTime="5 seconds")
    .start()
)

query.awaitTermination()
