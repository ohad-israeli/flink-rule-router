# listing-connector

Lists Azure Blob Storage and publishes **only each blob's URI** — never
content — to the `blob-notifications` topic, matching a common Kafka Connect
source-connector pattern (list, don't fetch) exactly (same key=value=URI shape).
Standalone Java app for now, not a packaged Kafka Connect `SourceConnector` —
the immediate goal was proving throughput, not deployment packaging.

## Load test result

Tested against 100,500 real blobs uploaded to `stflinkrulerouterab1514` /
`source-events` via `../scripts/generate_and_upload.py`, publishing
to a local single-broker Kafka (`docker-compose.yml` here):

| | |
|---|---|
| Blobs listed & published | 100,500 |
| Sustained rate | **~97,000 files/min** |
| Required (50–100M records/day ÷ 1440 min/day) | 34,700–69,400 files/min |
| Result | **Passes** — ~40% above the high end of the range |

Verified via `kafka-get-offsets.sh` that the topic's total message count
reconciled exactly with what was published — no loss, no unexpected
duplication.

**Caveats**: tested from this Mac against the real Azure storage account
(running the connector inside Azure, same region, would likely only help);
single flat prefix, ~100K blobs. Azure's list API has no server-side
"modified since" filter, so full-scan mode still walks the full container
every run — fine at this scale, does not scale at containers many times
larger where old blobs can never be deleted (see "Time-partitioned mode"
below for the fix, and the root README's limitations section).

## Checkpointing — now durable, not a local file

The watermark (last-seen `lastModified`) is stored as a small blob
(`BlobCheckpointStore`, default path
`_checkpoints/listing-connector.checkpoint` in the same container —
override with `--checkpoint-container`/`--checkpoint-blob-name`), not a
local file. **This was a real gap, not a style choice**: a local file does
not survive the connector restarting on a different machine/pod, which in
any real k8s deployment is the normal case, not an edge case — a
rescheduled pod with no local state would silently re-list and re-publish
everything from scratch. Storing it in the same storage account it's
tracking fixes that: whichever instance runs next reads the same durable
value regardless of where it's scheduled.

**Still true, and safe by design**: if the process crashes after publishing
some blobs but before the run finishes (so the checkpoint never gets
written), the next run resumes from the *previous* watermark and
re-publishes those blobs again. This produces duplicates, not data loss —
safe here specifically because everything downstream already tolerates
duplicates (Flink's fetch path, at-least-once delivery, all confirmed in
`../cmf-deploy`'s failure/recovery test). `--dry-run` never writes the
checkpoint, by design — it's a measure-only mode.

## Time-partitioned mode — the actual scaling fix

Full-scan mode's problem isn't hypothetical: if old blobs are never
deleted, every single run re-walks the *entire, ever-growing* container
just to filter almost all of it back out again via the client-side
watermark check. Listing cost grows without bound over the life of the
container.

`--time-partitioned` fixes this by never looking at old history at all: it
computes a small, fixed-size window of recent time-prefixes directly from
wall-clock time (not by discovering what exists) and only lists those.
Listing cost stays roughly constant forever, however much undeletable
history piles up.

```bash
java -jar target/listing-connector.jar \
  --connection-string "$CONN_STR" \
  --container source-events --prefix incoming/ \
  --time-partitioned \
  --time-partition-pattern "yyyy/MM/dd/HH/mm/" \
  --active-window-unit minutes --active-window-size 10 \
  --bootstrap-servers localhost:9092 --topic blob-notifications
```

- **`--time-partition-pattern`** (default `yyyy/MM/dd/HH/mm/`) — a
  `DateTimeFormatter` pattern describing the upload layout, e.g.
  `incoming/2026/08/15/13/06/`. **This is a real assumption about
  production's actual upload layout that hasn't been confirmed** (see
  root README's open questions) — if it's wrong, this mode just finds
  nothing outside its active window and silently misses everything, so
  confirm the real layout before relying on this in production.
- **`--active-window-unit`** / **`--active-window-size`** (default
  `minutes` / `10`) — the window is "current period + N previous," stepped
  by this unit. **These two must agree with the pattern's granularity.** A
  minute-level pattern stepped by `hours` would format-collide onto one
  minute value per hour and silently skip the other 59 — the window is
  computed by formatting `now.minus(step, unit)` through the pattern for
  each step, so the step unit has to match what the pattern actually varies by.
- Each resolved prefix is listed with Azure's **flat** listing (`listBlobs`,
  not `listBlobsByHierarchy`) — Blob Storage has no real directories, only
  `/`-delimited names, and a flat prefix match includes every blob whose
  name starts with that prefix regardless of how many further `/` segments
  follow. So per-customer or per-shard subdirectories nested under a time
  prefix (e.g. `incoming/2026/08/15/13/06/cust-42/file.json.gz`) are picked
  up automatically — confirmed by test, not just theory (see below).

**Verified against a real (throwaway) storage account**: uploaded 4 blobs —
one at the current minute, one 5 minutes prior (in-window), one nested
under a subdirectory of the current minute, and one 20 minutes prior
(deliberately outside the default 10-minute window). A dry run found
exactly the 3 in-window blobs (nested one included) and never touched the
20-minutes-ago one. A real run published exactly those 3 and durably wrote
the checkpoint blob. Re-running with no new blobs published 0 (not 3
duplicates). Uploading one genuinely new blob and re-running published
exactly that one. The out-of-window blob never appeared in any run, end to
end — proving the mechanism, not just the config parsing.

## Build

```bash
mvn package
# -> target/listing-connector.jar
```

## Run

```bash
java -jar target/listing-connector.jar \
  --connection-string "$CONN_STR" \
  --container source-events \
  --prefix incoming/ \
  --bootstrap-servers localhost:9092 \
  --topic blob-notifications
```

Add `--dry-run` to measure listing throughput alone, without Kafka or
touching the checkpoint. Incremental behavior (only publish blobs modified
after the last checkpoint) is always on — see "Checkpointing" below for
where that state lives now, and "Time-partitioned mode" below for
`--time-partitioned` and the flags that go with it.

## Local test Kafka

```bash
docker compose up -d      # single-broker Kafka on localhost:9092, KRaft mode
docker compose down       # tear down
```

## Not yet done

Not wired into `../flink-app` yet — both are built and tested independently.
Next step: point `flink-app`'s `blob-notifications` consumer at this
connector's output for a real end-to-end run.
