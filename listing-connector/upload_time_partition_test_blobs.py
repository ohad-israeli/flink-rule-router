#!/usr/bin/env python3
"""Uploads test blobs for validating --time-partitioned mode:
- one at the current minute (in-window)
- one ~5 minutes ago (in-window)
- one nested under a subdirectory of the current minute (tests flat-listing
  recursion into nested "directories")
- one ~20 minutes ago (OUTSIDE the default 10-minute active window - must
  never be listed/published, proving the scaling benefit)
"""
import sys
from datetime import datetime, timedelta, timezone

from azure.storage.blob import BlobServiceClient

CONN_STR = sys.argv[1]
CONTAINER = "source-events"
PREFIX = "incoming/"

now = datetime.now(timezone.utc)


def path_for(dt):
    return f"{PREFIX}{dt.strftime('%Y/%m/%d/%H/%M')}/"


blob_service = BlobServiceClient.from_connection_string(CONN_STR)
container = blob_service.get_container_client(CONTAINER)

targets = [
    (path_for(now) + "current-minute.json.gz", "in-window: current minute"),
    (path_for(now - timedelta(minutes=5)) + "five-min-ago.json.gz", "in-window: 5 min ago"),
    (path_for(now) + "cust-42/nested.json.gz", "in-window: nested subdirectory under current minute"),
    (path_for(now - timedelta(minutes=20)) + "twenty-min-ago.json.gz", "OUT OF WINDOW: 20 min ago - must NOT appear"),
]

for blob_name, description in targets:
    container.upload_blob(name=blob_name, data=b'{"customer_id":"test","log_id":"x","region":"us-east"}\n', overwrite=True)
    print(f"uploaded {blob_name}  ({description})")

print("\nDone.")
