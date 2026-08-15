# filter-route-job

The Flink Application from the architecture doc/diagram: consumes blob URIs
from `blob-notifications`, fetches each blob's content from Azure directly,
extracts `customer_id`, and evaluates only that customer's own rules
(broadcast state, updated from `filter-control`) against it — never the full
per-region rule set. Matches go to a single `matches` topic.

Builds and passes its tests today — 12/12, `mvn test` / `mvn package` both
clean. Two of those tests build expression trees directly from real KQL rules
pulled from the ADX system this replaces (see `RealRuleShapesTest`), not
hypothetical ones.

**Proven end-to-end on a real local Flink cluster** (not just test harnesses):
`../listing-connector` publishing real Azure blob URIs → real Kafka → this job
fetching real blob content, extracting `customer_id`, matching against
broadcast state from a real `filter-control` message → correct output on
`matches`. Four test events (2 customers, 1 active rule) came back with the
exact expected result: matches for the right customer+region, correct
rejection of the wrong region, correct isolation of the customer with no
active rules. See "Reproducing the end-to-end test" below.

**Deployed and running on real CMF/AKS** (`../cmf-deploy`), with
`filter-control`/`matches` on real Confluent Cloud
(`../terraform-confluent-cloud`) — same 4-event test, same result, now on
production-track infrastructure instead of a local cluster.

## Structure

```
com.filterroute
├── FilterRouteJob            entry point - wires source → fetch → keyBy → broadcast-connect → sink
├── model/                    wire-format DTOs (RawEvent, RuleUpdate, Match)
├── rules/                    the matching engine:
│                               RuleExpression - interface, AND/OR/NOT/LEAF tree (not a flat ANDed
│                                 list - a real rule has "scoped-to-X OR entirely unscoped" logic)
│                               LeafCondition  - one comparison; resolves dotted paths ("record.attack_info")
│                                 into nested JSON, not just flat top-level keys
│                               ConditionOp    - EQ/NEQ/GT/GTE/LT/LTE/IN/IS_EMPTY/IS_NOT_EMPTY
│                               CompiledRule   - ruleId + customerId + a RuleExpression
├── process/                  BlobFetchFunction (async - see below), CustomerScopedRuleMatchFunction (the core mechanism)
├── serde/                    Jackson-based Kafka (de)serializers
└── azure/                    BlobContentFetcher (plain Azure SDK, no Flink filesystem connector)
```

**Deliberately out of scope right now** (see the root README's "What's built,
what's not" for the full breakdown): aggregation-type rules (KQL `summarize`/
count/top-contributor queries - a different, windowed processing pattern),
stream joins, and the source-side `arg_max(dedup_time,*) by id` dedup step
seen in both real examples (looks like a universal cleaning step independent
of any rule, not yet confirmed or built).

## Blob fetch is async, not a plain map

`BlobFetchFunction` is a `RichAsyncFunction`, wired via
`AsyncDataStream.unorderedWait` in `FilterRouteJob`, not a `RichFlatMapFunction`.
A synchronous fetch-per-record blocks its subtask for the full network
round-trip to Azure (tens of ms each) - fine for correctness, but it caps one
subtask around 1,200–3,000 events/min regardless of how fast the listing
connector runs, nowhere near the 34,700–69,400 files/min requirement. Async
lets many fetches be in flight per subtask at once instead of one at a time.
Uses Azure's reactive client (`BlobAsyncClient`/`Mono`) directly, not a thread
pool wrapping the sync client - genuinely non-blocking, no extra dependency
(reactor-core comes transitively from `azure-storage-blob`).

`--async.fetch-timeout-ms` (default 30s) and `--async.fetch-capacity` (default
200, sized off a Little's-Law estimate - see the comment in `FilterRouteJob`)
control it. Re-verified correct against the same end-to-end test as the sync
version (see below).

## Load test result

100,000 properly-schemaed blobs (`generate_scale_test_blobs.py` in
`../listing-connector`), fetched/matched/produced end-to-end at
**parallelism 1** - a single subtask, no scale-out:

| | |
|---|---|
| Notification publish rate (listing-connector) | ~105,600 files/min |
| Matches at publish completion | 97,485 / 100,000 (97.5%) |
| Fully drained | within one 10s poll cycle after publishing finished |
| Loss | zero - 100,000/100,000 matched correctly |
| Required | 34,700–69,400 files/min |
| Conservative floor (whole ~66–70s window as pure processing) | ~88,000/min |

Flink kept pace with a ~105,600 files/min input rate rather than falling
behind it - notification *publishing* was the bottleneck in this test, not
Flink's fetch+match+produce pipeline, and that's with a single subtask
(parallelism 1, no scale-out credited). Clears the required range with a
comfortable margin under either reading of the numbers.

## Running the tests on JDK 17+

Flink's Kryo-based serializer (used when the test harness copies records,
e.g. in `CustomerScopedRuleMatchFunctionTest`) needs reflective access into
`java.util` internals that the module system blocks by default from JDK 17
onward. `pom.xml`'s surefire config already adds the required `--add-opens`
flags — if you ever see `InaccessibleObjectException` running these tests
some other way (an IDE run configuration, say), that's what's missing.

## Key assumption to revisit

`BlobFetchFunction` assumes `customer_id` and `log_id` are top-level fields in
the event's JSON payload (configurable field names, but a field either way) —
per the root README's open question #1, this was the fastest thing to build
for a first working version. If production needs filename-based extraction
instead, only `BlobFetchFunction` (and how it's given the blob URI) changes;
everything from `keyBy` onward is already just working off the extracted
`customerId` string, regardless of where it came from.

## What's missing before this actually runs end-to-end

1. **The listing connector** (`WorkQueuePublishingConnector`-style, publishing
   blob URIs to `blob-notifications`) — not built yet. `scripts/produce-test-notifications.py`
   in the parent directory is a stand-in: it takes URIs already uploaded by
   `../scripts/generate_and_upload.py` and publishes them directly, skipping
   the listing step, so the Flink side can be tested independently.
2. **A `filter-control` producer** — nothing publishes `RuleUpdate` JSON yet
   (the "predicate compiler" box in the diagram). For now, publish messages
   shaped like `RuleUpdate` by hand (see below) to test rule matching.
3. **Deployment to CMF** — this needs packaging as a `FlinkApplication` custom
   resource and submitting via the `confluent flink` CLI against the CMF
   instance already running in `aks-flink-rule-router` (see
   `../terraform/outputs.tf` for the port-forward/environment-create commands).
   Not done yet - this README covers building and locally testing the jar only.

## Build

```bash
mvn package
# -> target/filter-route-job.jar (fat jar, ~36MB - includes Kafka connector + Azure SDK + Jackson)
```

## Run locally against a Kafka cluster

**`java -jar target/filter-route-job.jar` will NOT work** — `flink-streaming-java`,
`flink-clients`, and `flink-statebackend-rocksdb` are deliberately `provided`
scope (that's correct for a jar meant to run on an actual Flink
cluster/CMF), so they're excluded from the shaded jar. You need a real Flink
distribution:

```bash
# one-time setup
curl -o /tmp/flink.tgz https://archive.apache.org/dist/flink/flink-1.20.1/flink-1.20.1-bin-scala_2.12.tgz
tar -xzf /tmp/flink.tgz -C /tmp   # verify it's the full ~482MB first - a truncated download extracts "fine" then fails at runtime
export FLINK_HOME=/tmp/flink-1.20.1
export JAVA_HOME=<your JDK 17+ home>   # `flink`'s scripts need java on PATH or JAVA_HOME set

"$FLINK_HOME/bin/start-cluster.sh"     # local JobManager + TaskManager, UI at localhost:8081

"$FLINK_HOME/bin/flink" run -d target/filter-route-job.jar \
  --kafka.bootstrap-servers localhost:9092 \
  --azure.connection-string "$(az storage account show-connection-string --name stflinkrulerouterab1514 --resource-group rg-flink-rule-router -o tsv)" \
  --checkpoint.storage file:///tmp/filter-route-checkpoints
```

Needs the three topics (`blob-notifications`, `filter-control`, `matches`, or
whatever you override them to) to already exist on whatever Kafka you point
it at — the KafkaSource fails fast (and Flink keeps restarting it) if a topic
doesn't exist yet, unlike a producer which happily auto-creates on first
publish.

All arguments are optional except `azure.connection-string` — see
`FilterRouteJob.main()` for the full list of `--topic.*` / `--field.*` /
`--checkpoint.*` overrides and their defaults.

### Real Confluent Cloud for filter-control/matches

`--kafka.bootstrap-servers` always carries `blob-notifications`.
`filter-control`/`matches` follow it too by default — but pass
`--cc.bootstrap-servers` to point those two at a *different* cluster (real
Confluent Cloud, in `../terraform-confluent-cloud`) over SASL_SSL/PLAIN:

```bash
"$FLINK_HOME/bin/flink" run -d target/filter-route-job.jar \
  --kafka.bootstrap-servers localhost:9092 \
  --cc.bootstrap-servers pkc-xxxxx.westus2.azure.confluent.cloud:9092 \
  --cc.api-key <cluster API key> --cc.api-secret <cluster API secret> \
  --azure.connection-string "$(az storage account show-connection-string --name stflinkrulerouterab1514 --resource-group rg-flink-rule-router -o tsv)"
```

`--cc.api-key`/`--cc.api-secret` also read from `CC_API_KEY`/`CC_API_SECRET`
env vars (same pattern as `AZURE_CONNECTION_STRING`), so a k8s Secret can
supply them instead of putting them in plaintext job args — see
`../cmf-deploy/filter-route-application.json`.

### Publish a test rule by hand

```bash
echo '{"action":"UPSERT","customerId":"cust-1","ruleId":"rule-1","expression":{"type":"LEAF","field":"region","op":"EQ","value":"us-east"}}' \
  | kafka-console-producer --bootstrap-server localhost:9092 --topic filter-control
```

For an AND/OR tree (matching the real "scoped-to-X OR unscoped" shape from
`RealRuleShapesTest`), nest `"type":"AND"`/`"type":"OR"` nodes with an
`"operands":[...]` array of the same shape - see that test for a worked
example before hand-crafting one.

### Publish a test blob URI (once a blob exists at that URI)

```bash
echo 'https://stflinkrulerouterab1514.blob.core.windows.net/source-events/incoming/<some-uuid>.json.gz' \
  | kafka-console-producer --bootstrap-server localhost:9092 --topic blob-notifications
```

## Reproducing the end-to-end test

What actually got run to validate the whole pipeline together:

1. `docker compose up -d` in `../listing-connector` for a local Kafka.
2. Explicitly create the topics first (see the "will NOT work" note above -
   `kafka-topics.sh --create --topic blob-notifications-e2e --partitions 6`,
   same for `matches-e2e`).
3. Upload a handful of purpose-built test blobs with the real schema
   (`customer_id`/`log_id`/`region`) — the 100K blobs from
   `listing-connector`'s load test use the schema used by this repo's other load-test blobs
   (`id`/`time`/`dedup_time`, no `customer_id`) and just get dropped by
   `BlobFetchFunction`. See `../listing-connector/upload_e2e_test_blobs.py`.
4. Publish a matching `RuleUpdate` to `filter-control-e2e` (see above) -
   *before* starting the job, so it's there from the first read.
5. Start a local Flink cluster and submit this job (see above), pointed at
   the `*-e2e` topics via `--topic.*` overrides.
6. Run `listing-connector` with `--prefix e2e-test/ --topic blob-notifications-e2e`.
7. Consume `matches-e2e` and check the results against what each test blob
   should do.

A matching event should land on `matches` within one checkpoint interval.
