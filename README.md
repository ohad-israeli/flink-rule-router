# flink-rule-router

**One Flink job. Thousands of customer rules. No redeploys.** A runnable example of
per-customer alerting on **Confluent Platform for Flink**: each event is matched against only
its own customer's rules the moment it arrives, with every customer's rules held in
broadcast state.

📝 Write-up: **https://ohad-israeli.github.io/projects/flink-rule-router**

## What this demonstrates

- **Detection on arrival.** A `KeyedBroadcastProcessFunction`, keyed by `customerId`, checks each
  event against that customer's active rules, not the full rule set.
- **Rules without redeploys.** Adding, editing or onboarding is a message on a control topic.
- **Real deployment.** Confluent Platform for Flink on AKS, with Confluent Cloud carrying the
  low-rate rule and output topics.

```
Blob storage ─► listing connector ─► blob-notifications ─► Flink job (keyBy customerId + rule state) ─► matches
                                                                  ▲
                                         predicate compiler ─► filter-control (Confluent Cloud)
```

## Quick start

You need Java 11+, Maven and a Flink distribution (or a CMF/Kubernetes cluster).

```bash
cd flink-app && mvn package && mvn install -DskipTests    # -> target/filter-route-job.jar
cd ../predicate-compiler && mvn package

# publish a rule
java -jar target/predicate-compiler.jar \
  --customer-id cust-1 --rule-id rule-1 \
  --bootstrap-servers localhost:9092 --topic filter-control \
  --where "region = 'us-east'"
```

Each module has its own README with the full steps. `cmf-deploy/`, `terraform/` and
`terraform-confluent-cloud/` cover the real deployment.

## The key idea

Keying by `customerId` turns "check every event against all rules" into "check it against its
own customer's rules":

```java
events.keyBy(RawEvent::getCustomerId)
      .connect(ruleUpdates)
      .process(new CustomerScopedRuleMatchFunction());
```

Event content is fetched with Flink async I/O so a slow network round trip never blocks a
task. After recovery, expect `matches` to be redelivered (at-least-once).

## What's where

| Path | Purpose |
|------|---------|
| `flink-app/` | The Flink job: per-customer matching, async fetch, RocksDB state and checkpointing |
| `listing-connector/` | Publishes blob URIs (not content) to Kafka |
| `predicate-compiler/` | Compiles a `WHERE` clause into rule JSON |
| `cmf-deploy/` | `FlinkApplication` for Confluent Platform for Flink on Kubernetes |
| `terraform/`, `terraform-confluent-cloud/` | AKS + CMF, and the Confluent Cloud environment |
| `scripts/` | Synthetic blob generator and a Python listing stand-in |

## What we measured

On Confluent Platform for Flink on AKS and Confluent Cloud:

| Test | Result |
|---|---|
| End-to-end load | 100,000 events at parallelism 1: ~105,600 per minute, no loss |
| Failure recovery | TaskManager killed mid-batch; resumed from checkpoint, no data loss |
| Rule scale | 3,372 rules, 300 customers, one job: 30/30 sampled customers matched only their own rule |
| Savepoint upgrade | New event matched without republishing any rules |

## Troubleshooting

- **Predicate compiler test fails** — run `mvn install -DskipTests` in `flink-app/` first.
- **Duplicate matches after a failure** — expected at-least-once; make the consumer tolerant.
- **Not built:** regex, string functions, joins and windowed aggregation in rules; the delivery
  service that routes `matches` to subscribers; a queryable raw-event store; multi-region setup.

## License

MIT — see [LICENSE](LICENSE).
