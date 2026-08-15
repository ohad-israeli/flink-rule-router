#!/usr/bin/env python3
"""Generates blobs with flink-app's real schema (customer_id/log_id/region) at
volume, for a throughput test of the Flink job itself - the existing 100K
load-test blobs use the schema used elsewhere in this repo's load-test blobs (id/time/dedup_time, no
customer_id) and get silently dropped by BlobFetchFunction.

All records use customer_id/region matching a single active rule, so every
one is expected to produce a match - success is simply "matches count ==
blobs uploaded" within the measured time.

Mirrors generate_and_upload.py's concurrent-upload approach (ThreadPoolExecutor).
"""
import argparse
import gzip
import json
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from azure.storage.blob import BlobServiceClient


def upload_one(container_client, prefix, customer_id, region):
    log_id = str(uuid.uuid4())
    record = {"customer_id": customer_id, "log_id": log_id, "region": region}
    body = gzip.compress((json.dumps(record) + "\n").encode("utf-8"))
    container_client.upload_blob(name=f"{prefix}{log_id}.json.gz", data=body, overwrite=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--connection-string", required=True)
    parser.add_argument("--container", default="source-events")
    parser.add_argument("--prefix", default="scale-test/")
    parser.add_argument("--count", type=int, default=100000)
    parser.add_argument("--concurrency", type=int, default=128)
    parser.add_argument("--customer-id", default="scale-cust-1")
    parser.add_argument("--region", default="us-east")
    args = parser.parse_args()

    blob_service = BlobServiceClient.from_connection_string(args.connection_string)
    container = blob_service.get_container_client(args.container)

    start = time.time()
    uploaded = 0
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futures = [pool.submit(upload_one, container, args.prefix, args.customer_id, args.region)
                   for _ in range(args.count)]
        for f in futures:
            f.result()
            uploaded += 1
            if uploaded % 5000 == 0:
                rate = uploaded / ((time.time() - start) / 60.0)
                print(f"  uploaded {uploaded}/{args.count} ({rate:.0f} files/min so far)")

    elapsed = time.time() - start
    print(f"\nUploaded {uploaded} files in {elapsed:.1f}s -> {uploaded / (elapsed / 60.0):.0f} files/minute")
    print(f"customer_id={args.customer_id}, region={args.region}, prefix={args.prefix}")


if __name__ == "__main__":
    main()
