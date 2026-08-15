#!/usr/bin/env python3
"""Samples 30 customers spread across the 300 in the rule-scale test, uploads
one us-east test blob per sampled customer (should match exactly that
customer's "-live" rule out of their 3-20 rules), and writes the blob-notification
URIs + expected (customerId, ruleId) pairs for scale_test_verify_check.py to
compare against the real matches topic."""
import gzip
import json
import sys

from azure.storage.blob import BlobServiceClient

CONN_STR = sys.argv[1]
CONTAINER = "source-events"
PREFIX = "scale-rule-test/"

with open("/tmp/scale_customers.json") as f:
    customers = json.load(f)

sampled = list(customers.items())[::10]  # every 10th -> 30 customers across the full range

blob_service = BlobServiceClient.from_connection_string(CONN_STR)
container = blob_service.get_container_client(CONTAINER)

uris = []
expected = {}
for customer_id, live_rule_id in sampled:
    log_id = f"scale-check-{customer_id}"
    record = {"customer_id": customer_id, "log_id": log_id, "region": "us-east"}
    body = gzip.compress((json.dumps(record) + "\n").encode("utf-8"))
    blob_name = f"{PREFIX}{log_id}.json.gz"
    container.upload_blob(name=blob_name, data=body, overwrite=True)
    uri = f"{blob_service.url.rstrip('/')}/{CONTAINER}/{blob_name}"
    uris.append(uri)
    expected[log_id] = {"customerId": customer_id, "ruleId": live_rule_id}
    print(f"uploaded {blob_name} -> expect match on {live_rule_id}")

with open("/tmp/scale_test_uris.txt", "w") as f:
    f.write("\n".join(uris) + "\n")
with open("/tmp/scale_test_expected.json", "w") as f:
    json.dump(expected, f, indent=2)

print(f"\n{len(sampled)} sampled customers (of {len(customers)}) ready for verification")
