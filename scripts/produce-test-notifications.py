#!/usr/bin/env python3
"""
Stand-in for the not-yet-built listing connector (see flink-app/README.md).
Lists blobs already uploaded (e.g. by `scripts/generate_and_upload.py`)
under a container/prefix and publishes each one's URI - and only its URI, same
as the real connector will - to the blob-notifications topic, so the Flink job
can be tested end-to-end before that connector exists.

Usage:
  python3 produce-test-notifications.py \
    --connection-string "$CONN_STR" \
    --container source-events --prefix incoming/ \
    --bootstrap-servers localhost:9092 --topic blob-notifications
"""

import argparse

from azure.storage.blob import BlobServiceClient
from confluent_kafka import Producer


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--connection-string", required=True)
    parser.add_argument("--container", default="source-events")
    parser.add_argument("--prefix", default="incoming/")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="blob-notifications")
    parser.add_argument("--limit", type=int, default=0, help="0 = no limit")
    args = parser.parse_args()

    blob_service = BlobServiceClient.from_connection_string(args.connection_string)
    container = blob_service.get_container_client(args.container)
    producer = Producer({"bootstrap.servers": args.bootstrap_servers})

    published = 0
    for blob in container.list_blobs(name_starts_with=args.prefix):
        uri = f"{container.url}/{blob.name}"
        producer.produce(args.topic, key=uri, value=uri)
        published += 1
        if published % 500 == 0:
            producer.poll(0)
            print(f"published {published} notifications...")
        if args.limit and published >= args.limit:
            break

    producer.flush()
    print(f"Done. Published {published} blob-notification message(s) to '{args.topic}'.")


if __name__ == "__main__":
    main()
