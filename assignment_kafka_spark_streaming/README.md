# Kafka and Spark Structured Streaming on GCP

## Objective
Build a real-time data streaming pipeline on Google Cloud Platform (GCP) using two independent Kafka producers, a Kafka broker, and Apache Spark Structured Streaming. The pipeline processes streaming records using event-time windows and displays aggregated results.

## Architecture
- **Google Cloud Storage (GCS):** Stores the input CSV dataset.
- **Producer VM 1:** Publishes records belonging to producer_1 to Kafka.
- **Producer VM 2:** Publishes records belonging to producer_2 to Kafka.
- **Kafka Broker VM:** Hosts Kafka and the `streaming-topic`.
- **Dataproc Cluster:** Runs the Spark Structured Streaming consumer.
- **Spark Processing:** Groups records into 10-second event-time windows and aggregates counts by producer ID.

## Dataset
The input dataset is stored in GCS:

`gs://kafka-spark-streaming-project-df614751-5062-4d69-80f/input/input.csv`

The dataset contains 2,000 records, with 1,000 records for each producer.

## Producer Logic
The producer script:
1. Reads the input CSV data from GCS.
2. Filters records according to the configured producer ID.
3. Publishes records to Kafka in batches of 10.
4. Waits 10 seconds between batches.
5. Publishes 1,000 records per producer.

## Spark Streaming Logic
The Spark consumer:
1. Connects to Kafka's `streaming-topic`.
2. Reads incoming messages as a streaming DataFrame.
3. Parses JSON messages using a defined schema.
4. Converts event timestamps to timestamp format.
5. Groups records into 10-second event-time windows by producer ID.
6. Counts records in each window.
7. Displays results in the console using update output mode and a 5-second processing trigger.

## GCP Resources
- Compute Engine VMs for Kafka and the two producers.
- Dataproc cluster for Spark Structured Streaming.
- Cloud Storage bucket for the dataset and Spark checkpoint data.
- Kafka topic: `streaming-topic`.

## Repository Contents
- `data/` – input dataset
- `producer/` – producer script and dependencies
- `spark/` – Spark Structured Streaming consumer
- `jars/` – Kafka connector dependency JARs
- `screenshots/` – assignment screenshots and evidence

## Execution
The pipeline was deployed and executed on GCP. Both producer instances published their records to Kafka. The Spark Structured Streaming consumer processed Kafka messages and aggregated counts using 10-second event-time windows.

## Screenshots
Screenshots documenting the architecture and producer executions are available in the `screenshots/` directory. Additional screenshots can be added as execution evidence.

