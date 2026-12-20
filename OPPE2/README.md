# OPPE2 – Real-Time Air Quality City Ranking (GCP)

Streaming pipeline that ranks 50 cities by air quality over **8-hour windows sliding every hour**.

Dataset: [Global Air Quality Data (15 Days, Hourly, 50 Cities)](https://www.kaggle.com/datasets/smeet888/global-air-quality-data15-days-hourly-50-cities)

## Architecture

```
GCS (raw CSV)
   │
   ▼
Dataproc – PySpark batch producer  (producer/air_quality_producer.py)
   │  clean → sort → fill missing hours → publish JSON (key = city)
   ▼
Kafka broker on dedicated VM vm-1 (10.160.0.17:9092, KRaft, topic air-quality-topic, 3 partitions)
   │
   ▼
Dataproc – Spark Structured Streaming consumer  (consumer/air_quality_consumer.py)
   │  8h/1h sliding windows → V1, V2 → rank 50 cities
   ▼
Console output (one ranked window per batch)
```

| Component | Where it runs |
|---|---|
| Producer, consumer | Dataproc cluster `oppe2-cluster` (1 master + 2 workers, asia-south1) |
| Kafka broker | Compute Engine VM `vm-1` (Kafka 3.9.1, Java 17), not on any Dataproc node |
| Raw data, JARs | GCS bucket `gs://oppe2-streaming-project-df614751-5062-4d69-80f` |

## Producer (PySpark batch)

1. Reads `raw/globalAirQuality.csv` from GCS.
2. Casts timestamp and numeric columns; drops malformed/corrupt rows (unparseable timestamp, missing city, non-numeric or invalid metrics).
3. Truncates timestamps to the hour and keeps one record per city per hour (latest event).
4. Builds a full city × hour grid between the min and max hour, so gaps become explicit rows.
5. Fills each missing hour by copying the previous hour's values for that city (forward fill).
6. Sorts by hour, then city (input order is never assumed) and publishes JSON to Kafka with key = city.

Result: 50 cities × 360 hours = **18,000 records**.

## Consumer (Spark Structured Streaming)

1. Reads `air-quality-topic` from `earliest`, 50 records per micro-batch (one hour of data for 50 cities).
2. Parses JSON; `pollutant_max = greatest(pm25, pm10, no2, so2, o3, co)`.
3. Event-time `window(timestamp, "8 hours", "1 hour")` grouped by city, with a 2-hour watermark:
   - **V1** = `avg(aqi)`
   - **V2** = `max(pollutant_max)`
4. Append mode: each window is emitted once, when the watermark closes it.
5. `foreachBatch` keeps only full 8-hour windows, ranks cities with `rank()` over the window ordered by V1 ascending, then V2 ascending, and prints all 50 cities.
6. The checkpoint goes to HDFS (`/tmp/oppe2-ckpt/run-<timestamp>`), with a new folder for each run.

Window length is a parameter (`--window-hours`, default 8) so the demo can shorten it; the submitted default is the required 8 h / 1 h.

## Run

```bash
JARS=gs://oppe2-streaming-project-df614751-5062-4d69-80f/jars/spark-sql-kafka-0-10_2.12-3.5.3.jar,gs://oppe2-streaming-project-df614751-5062-4d69-80f/jars/spark-token-provider-kafka-0-10_2.12-3.5.3.jar,gs://oppe2-streaming-project-df614751-5062-4d69-80f/jars/kafka-clients-3.4.1.jar,gs://oppe2-streaming-project-df614751-5062-4d69-80f/jars/commons-pool2-2.12.0.jar

# 1. consumer (start first)
gcloud dataproc jobs submit pyspark consumer/air_quality_consumer.py \
  --cluster=oppe2-cluster --region=asia-south1 --jars=$JARS

# 2. producer (second terminal)
gcloud dataproc jobs submit pyspark producer/air_quality_producer.py \
  --cluster=oppe2-cluster --region=asia-south1 --jars=$JARS

# 3. check Kafka
gcloud compute ssh vm-1 --zone=asia-south1-a --command="/opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server 10.160.0.17:9092 --topic air-quality-topic --time -1"
```

## Sample output

```
===== Batch 11 | Window 2025-11-04 18:00:00 -> 2025-11-05 02:00:00 | cities ranked: 50/50 =====
|rank|city       |V1_avg_aqi|V2_max_pollutant|
|1   |Singapore  |86.0      |110.275         |
|2   |Rome       |86.125    |135.583         |
...
|6   |Los Angeles|91.875    |95.691          |   <- tie on V1, lower V2 ranks higher
|7   |Nairobi    |91.875    |121.144         |
...
|50  |Cairo      |127.375   |121.718         |
```

## Issues resolved during development

- Kafka `advertised.listeners` pointed to `localhost`, so Dataproc clients could not reach the broker. Changed it to `PLAINTEXT://10.160.0.17:9092`.
- The streaming job had no checkpoint location, so its state lived on one node's local `/tmp`. Moved the checkpoint to HDFS.
- The producer's JSON used the field `timestamp` while the consumer's schema expected `hour`. Aligned the schema.
- Complete output mode re-printed every past window each batch. Switched to append mode with a watermark.
