# flink-rule-router

Companion code for **[Real-time per-tenant alerting with Flink broadcast state](https://ohad-israeli.github.io/projects/flink-rule-router)**.

A common way teams solve per-tenant alerting — a SIEM rule, an observability
threshold, a fraud check — is to land the events in an analytical data store,
and re-run every tenant's rules against it on a schedule. That works, until
traffic, tenant count, and rule count are all climbing at once,
and then it runs into the same two questions every time: is this scalable,
and is it cost-effective? Detection latency is capped by the poll interval,
not by when the event actually happened, and every poll re-scans the same
landed data against the same, growing rule set.

This pipeline replaces the poll with in-stream evaluation. A Confluent
Platform for Flink job holds every tenant's rules in RocksDB-backed broadcast
state, keyed by `customerId`, and checks each event against only its own
tenant's active rules the moment it arrives — regardless of how many other
tenants' rules are loaded into the same job. It was built and load-tested
against a genuinely high-throughput source: a continuous stream measured in
gigabytes per second, not thousands of records a day.

## Repository layout

- **`flink-app/`** — the Flink Application job. `KeyedBroadcastProcessFunction`
  keyed by `customerId` matches each event against only that tenant's rules
  (broadcast state, RocksDB-backed); async Azure Blob fetch so a slow network
  round-trip never blocks the subtask; RocksDB incremental + unaligned
  checkpointing. See its [README](flink-app/README.md) for the rule engine,
  the async-fetch rationale, and how to run it locally.
- **`listing-connector/`** — lists Azure Blob Storage and publishes each
  blob's *URI* (not its content) to a Kafka topic — the "notification, not
  content" half of keeping a high-volume firehose out of the pipeline's
  managed Kafka. Load-tested at ~97,000 files/min. Includes a
  time-partitioned mode for listing cost that doesn't grow with undeletable
  history. See its [README](listing-connector/README.md).
- **`predicate-compiler/`** — compiles a SQL-like `WHERE`-clause into the
  same rule JSON `flink-app` consumes — a stand-in for a real rule-authoring
  UI/API. Cross-validated against `flink-app`'s actual runtime classes (not a
  duplicate evaluator) so the two independently-deployed components can't
  silently drift. See its [README](predicate-compiler/README.md).
- **`cmf-deploy/`** — deploys `flink-app` to Confluent Platform for Flink
  (CMF) on Kubernetes as a real `FlinkApplication`: Dockerfile, the
  `FlinkApplication` resource, and a minimal Strimzi Kafka for
  `blob-notifications`. See its [README](cmf-deploy/README.md) for the load,
  failure-recovery, rule-scale, and savepoint-upgrade test results.
- **`terraform/`** — provisions an AKS cluster, a storage account, and
  installs cert-manager + the Flink Kubernetes Operator + CMF via Helm.
- **`terraform-confluent-cloud/`** — provisions the Confluent Cloud
  environment/cluster carrying the `filter-control` and `matches` topics.
- **`scripts/`** — a synthetic Azure Blob upload generator (for load
  testing) and a lightweight Python stand-in for the listing connector.

## The mechanism, in one picture

```
Azure Blob Storage                 Kafka (self-managed)         Confluent Cloud
┌─────────────────┐   list URIs   ┌──────────────────┐
│  source events   │──────────────▶│ blob-notifications│
└────────┬─────────┘               └─────────┬─────────┘
         │  fetch content                    │ consume
         │  (async, on demand)               ▼
         │                         ┌──────────────────────────┐   filter-control   ┌──────────────────┐
         └────────────────────────▶│  Flink Application (CMF) │◀───────────────────│ predicate-compiler│
                                    │  keyBy(customerId)        │                    └──────────────────┘
                                    │  + broadcast rule state    │
                                    │  (RocksDB)                 │
                                    └────────────┬───────────────┘
                                                 │ produce matches
                                                 ▼
                                     ┌──────────────────────┐
                                     │  matches (tagged with │
                                     │  customerId/ruleId)   │
                                     └──────────────────────┘
```

`customerId` is extracted from each event and used as the Flink key, so a
`KeyedBroadcastProcessFunction` checks every event against only its own
tenant's 3–20 active rules — never the full rule set loaded into the job
(this was tested at 3,372 rules / 300 tenants in one job; see below). Adding
a rule, changing one, or onboarding a new tenant is a message into broadcast
state, not a redeploy.

## Results — proven against real infrastructure, not simulated

All of the following ran against real Confluent Platform for Flink on AKS
and real Confluent Cloud, not a local dev cluster standing in for both. See
each subproject's README for the full narrative and exact commands.

| Test | Result |
|---|---|
| Listing throughput | ~97,000 files/min sustained, comfortably clearing the required throughput target |
| End-to-end load test | 100,000 events at parallelism 1 (no scale-out): ~105,600 files/min sustained, zero loss |
| Failure recovery | Killed the running TaskManager mid-batch — Kubernetes rescheduled it, the job resumed from the last checkpoint, zero data loss (each in-flight match redelivered exactly once, the expected at-least-once behavior) |
| Rule scale | 3,372 rules across 300 tenants in one job — 30/30 sampled tenants matched exactly their own rule, zero decoy rules ever fired |
| Savepoint upgrade | Triggered a planned upgrade (savepoint → restart) with the 3,372-rule broadcast state loaded — new event matched correctly *without* republishing any rules, confirming state survived intact |

## Running it

Each module builds and runs independently — see its own README for the exact
commands:

1. `cd flink-app && mvn package` — builds the job jar. Needs a real Flink
   distribution to run locally (`flink-app/README.md` has the one-time setup)
   or a CMF/Kubernetes cluster to run for real (`cmf-deploy/README.md`).
2. `cd listing-connector && mvn package` — builds the connector; a
   `docker-compose.yml` there brings up a local single-broker Kafka to test
   against.
3. `cd predicate-compiler && mvn package` — builds the CLI for publishing
   rules; requires `flink-app` installed locally first (`mvn install
   -DskipTests` in `flink-app/`) so its cross-validation test can run.
4. `terraform/` and `terraform-confluent-cloud/` provision the AKS/CMF and
   Confluent Cloud infrastructure respectively — see each README for the
   exact variables and outputs.

## Limitations

- The rule vocabulary covers equality, range, `IN`, and empty/non-empty
  checks — enough for the real detection rules this was built against, not a
  general query language. Regex, string functions, joins, and windowed
  aggregation are all unbuilt.
- This design deliberately keeps no queryable raw-event store — ad-hoc
  historical exploration is a capability an analytical-store-based approach
  has that this trades away in exchange for real-time, cheap-at-scale
  filtering. If you need both, put this in front of your existing analytical
  store rather than instead of it.
- The downstream delivery service that would route `matches` to the actual
  subscriber (by `customerId`/`ruleId`) isn't part of this repo — it stops at
  producing to a single, tagged `matches` topic.
- Multi-region orchestration and observability (metrics/alerting/dashboards
  for the running job itself) aren't built — this proves the mechanism for
  one region/job.

## License

MIT — see [LICENSE](LICENSE).
