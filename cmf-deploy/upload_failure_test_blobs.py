#!/usr/bin/env python3
"""Generates a batch of blobs for the failure/recovery test: 10 cust-1/us-east
(should match rule-1) and 10 cust-2/us-east (no active rules, should not
match), each with a unique log_id so post-recovery matches can be counted
exactly."""
import gzip
import json
import sys

from azure.storage.blob import BlobServiceClient

CONN_STR = sys.argv[1]
CONTAINER = "source-events"
PREFIX = "failure-test/"

EVENTS = [("cust-1", "us-east", True, f"fail-match-{i}") for i in range(1, 11)] + \
          [("cust-2", "us-east", False, f"fail-nomatch-{i}") for i in range(1, 11)]

blob_service = BlobServiceClient.from_connection_string(CONN_STR)
container = blob_service.get_container_client(CONTAINER)

uris = []
for customer_id, region, expect_match, log_id in EVENTS:
    record = {"customer_id": customer_id, "log_id": log_id, "region": region}
    body = gzip.compress((json.dumps(record) + "\n").encode("utf-8"))
    blob_name = f"{PREFIX}{log_id}.json.gz"
    container.upload_blob(name=blob_name, data=body, overwrite=True)
    uri = f"{blob_service.url.rstrip('/')}/{CONTAINER}/{blob_name}"
    uris.append((uri, expect_match))
    print(f"uploaded {blob_name} (expect_match={expect_match})")

with open("/tmp/failure_test_uris.txt", "w") as f:
    for uri, expect_match in uris:
        f.write(uri + "\n")

print(f"\nDone. {len(uris)} blobs uploaded, URIs written to /tmp/failure_test_uris.txt")
print(f"Expected matches: {sum(1 for _, m in uris if m)}")
