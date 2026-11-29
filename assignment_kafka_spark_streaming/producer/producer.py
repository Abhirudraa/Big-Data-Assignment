import argparse
import csv
import json
import time
from datetime import datetime, timezone
from google.cloud import storage
from kafka import KafkaProducer

parser = argparse.ArgumentParser()
parser.add_argument("--producer-id", required=True)
parser.add_argument("--bucket", required=True)
parser.add_argument("--object", default="input/input.csv")
parser.add_argument("--broker", default="10.160.0.6:9092")
parser.add_argument("--topic", default="streaming-topic")
args = parser.parse_args()

# Download CSV from GCS
storage_client = storage.Client()
bucket = storage_client.bucket(args.bucket)
blob = bucket.blob(args.object)
csv_content = blob.download_as_text()

records = list(csv.DictReader(csv_content.splitlines()))
records = [r for r in records if r["producer_id"] == args.producer_id]

print(f"{args.producer_id}: Loaded {len(records)} records", flush=True)

producer = KafkaProducer(
    bootstrap_servers=args.broker,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all"
)

batch_size = 10

for i in range(0, len(records), batch_size):
    batch = records[i:i + batch_size]

    for record in batch:
        record["event_timestamp"] = datetime.now(timezone.utc).isoformat()
        producer.send(args.topic, record)

    producer.flush()

    print(
        f"{args.producer_id}: Published batch "
        f"{i // batch_size + 1} ({len(batch)} records; "
        f"total={min(i + len(batch), len(records))})",
        flush=True
    )

    if i + batch_size < len(records):
        time.sleep(10)

producer.close()
print(f"{args.producer_id}: Completed publishing.", flush=True)
