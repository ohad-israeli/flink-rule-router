#!/usr/bin/env python3
"""
Expand the sample NDJSON seed records into N synthetic single-record blob
files (mix of allow-listed and other ids) and upload them to Azure Blob
Storage at a controlled, concurrent rate. Prints the achieved files/minute
so it can be compared against the "thousands of files/minute" target.
"""
import argparse
import gzip
import json
import os
import random
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

from azure.storage.blob import BlobServiceClient

SEED_DIR = Path(__file__).resolve().parent.parent / "seed"

ALLOWED_IDS = [
    "8d231455-d23e-4bd6-9972-fefe43ad414b",
    "1e28b0f1-e5d5-4c49-b8e5-9970c9edf3d0",
    "67fe5e3f-c92b-42d2-861e-9f4aedfdecd5",
]


def load_seed_records():
    records = []
    for f in SEED_DIR.glob("*.json"):
        with open(f) as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                records.append(json.loads(line))
    if not records:
        raise SystemExit(f"No seed records found in {SEED_DIR}")
    return records


def make_record(template, allowed_ratio):
    rec = json.loads(json.dumps(template))  # deep copy
    now = datetime.now(timezone.utc).isoformat()
    if random.random() < allowed_ratio:
        rec["id"] = random.choice(ALLOWED_IDS)
    else:
        rec["id"] = str(uuid.uuid4())  # guaranteed NOT in the allow-list
    rec["time"] = now
    rec["dedup_time"] = now
    if "additional_data" in rec and isinstance(rec["additional_data"], dict):
        rec["additional_data"]["processing_time"] = now
    return rec


def upload_one(container_client, prefix, record, use_gzip):
    raw = (json.dumps(record) + "\n").encode("utf-8")
    if use_gzip:
        name = f"{prefix}{uuid.uuid4()}.json.gz"
        body = gzip.compress(raw)
    else:
        name = f"{prefix}{uuid.uuid4()}.json"
        body = raw
    container_client.upload_blob(name=name, data=body, overwrite=True)
    return name


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--connection-string", required=True)
    ap.add_argument("--container", default="source-events")
    ap.add_argument("--prefix", default="incoming/")
    ap.add_argument("--count", type=int, default=3000, help="number of files to generate/upload")
    ap.add_argument("--concurrency", type=int, default=64)
    ap.add_argument("--allowed-ratio", type=float, default=0.5,
                     help="fraction of generated files whose id is in the allow-list")
    ap.add_argument("--gzip", dest="use_gzip", action="store_true", default=True,
                     help="gzip-compress each file and name it .json.gz (default; matches the "
                          "connector's compression.method=gzip config)")
    ap.add_argument("--no-gzip", dest="use_gzip", action="store_false",
                     help="upload plain uncompressed .json files instead")
    args = ap.parse_args()

    templates = load_seed_records()
    print(f"Loaded {len(templates)} seed records from {SEED_DIR}")

    service = BlobServiceClient.from_connection_string(args.connection_string)
    container_client = service.get_container_client(args.container)

    records = [make_record(random.choice(templates), args.allowed_ratio) for _ in range(args.count)]
    allowed_count = sum(1 for r in records if r["id"] in ALLOWED_IDS)
    print(f"Generated {len(records)} records: {allowed_count} allow-listed, {len(records) - allowed_count} other")

    print(f"Format: {'gzip-compressed .json.gz' if args.use_gzip else 'plain .json'}")

    start = time.time()
    done = 0
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futures = [pool.submit(upload_one, container_client, args.prefix, r, args.use_gzip) for r in records]
        for fut in as_completed(futures):
            fut.result()
            done += 1
            if done % 500 == 0:
                elapsed = time.time() - start
                print(f"  uploaded {done}/{len(records)} ({done/elapsed*60:.0f} files/min so far)")

    elapsed = time.time() - start
    rate = len(records) / elapsed * 60
    print(f"\nUploaded {len(records)} files in {elapsed:.1f}s -> {rate:.0f} files/minute")
    print(f"Allow-listed ids included: {ALLOWED_IDS}")
    print(f"Expected records to reach Kafka topic: {allowed_count}")


if __name__ == "__main__":
    main()
