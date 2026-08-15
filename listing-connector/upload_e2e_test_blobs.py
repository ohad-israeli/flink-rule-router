#!/usr/bin/env python3
"""One-off: uploads a small, purpose-built batch of blobs with the schema
flink-app actually expects (customer_id/log_id/region), for a real end-to-end
test - the existing 100K load-test blobs use the schema used by this repo's other load-test blobs
(id/time/dedup_time, no customer_id) and would just get dropped."""
import gzip
import json
import sys

from azure.storage.blob import BlobServiceClient

CONN_STR = sys.argv[1]
CONTAINER = "source-events"
PREFIX = "e2e-test/"

# (customer_id, region, expect_match) - rule under test: cust-1's rule-1 is region == "us-east"
EVENTS = [
    ("cust-1", "us-east", True, "log-1"),
    ("cust-1", "us-east", True, "log-2"),
    ("cust-1", "us-west", False, "log-3"),   # cust-1, wrong region -> no match
    ("cust-2", "us-east", False, "log-4"),   # cust-2 has no active rules -> no match
]

blob_service = BlobServiceClient.from_connection_string(CONN_STR)
container = blob_service.get_container_client(CONTAINER)

for customer_id, region, expect_match, log_id in EVENTS:
    record = {"customer_id": customer_id, "log_id": log_id, "region": region}
    body = gzip.compress((json.dumps(record) + "\n").encode("utf-8"))
    blob_name = f"{PREFIX}{log_id}.json.gz"
    container.upload_blob(name=blob_name, data=body, overwrite=True)
    print(f"uploaded {blob_name}: {record} (expect_match={expect_match})")

print(f"\nDone. {len(EVENTS)} e2e test blobs uploaded under {PREFIX}")
