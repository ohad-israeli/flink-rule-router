# cmf-deploy

Deploys `flink-app`'s `filter-route-job.jar` to the running CMF instance on
`aks-flink-rule-router` (westus2) as a real `FlinkApplication` — proven
running, checkpointing, and producing correct matches on the actual
production-track infrastructure, not just a local Flink cluster.

## What's here

- `docker/Dockerfile` — `confluentinc/cp-flink:1.20.5-cp2-java17` (closest
  available tag to the 1.20.1 flink-app was built against, same minor
  version line) with `filter-route-job.jar` baked in at
  `/opt/flink/usrlib/` — CMF's `jarURI: local://...` scheme requires the jar
  to be inside the image, not fetched at runtime. Also bakes in
  `docker/plugins/azure-fs-hadoop/flink-azure-fs-hadoop-1.20.5.jar` at
  `/opt/flink/plugins/azure-fs-hadoop/` (its own subdirectory — Flink loads
  filesystem plugins one jar per plugin-dir, for classloader isolation), the
  base image doesn't bundle it.
- `filter-route-application.json` — the `FlinkApplication` resource submitted
  via `confluent flink application create`.
- `01-kafka-nodepool.yaml` / `02-kafka.yaml` / `03-topics.yaml` — a minimal
  Strimzi Kafka (single broker, ephemeral storage, no persistence) deployed
  into a new `kafka` namespace in the same cluster, carrying
  `blob-notifications` only now (see "Why a throwaway Kafka" below).
  `filter-control`/`matches` moved to real Confluent Cloud — see
  `../terraform-confluent-cloud`.

## New infra this created (real, ongoing Azure cost until torn down)

- Azure Container Registry `acrflinkrulerouter` (Basic SKU) in
  `rg-flink-rule-router`, with `AcrPull` granted to the AKS kubelet identity.
- Strimzi Kafka operator (Helm) + a single-broker `validation-cluster` Kafka
  in the `kafka` namespace — ephemeral storage, so no PVC/disk cost, but the
  pod itself has a resource footprint.
- A `FlinkApplication` named `filter-route-job` in the `flink` namespace,
  running 1 JobManager + 1 TaskManager pod continuously.
- A k8s Secret `azure-storage-conn-str` in `flink` (cleanly-shaped —
  `connection-string` key holding the raw connection string — the
  pre-existing `azure-storage-creds` secret from `../terraform/cmf.tf` has a
  `connectionString=<value>` prefix baked into its value, meant for a
  different, abandoned consumption pattern; didn't match what
  `AZURE_CONNECTION_STRING` needs, so this is a fresh one instead of forcing
  the old shape).
- A k8s Secret `confluent-cloud-creds` in `flink` (`api-key`/`api-secret`
  keys) wired to `CC_API_KEY`/`CC_API_SECRET` — the real Confluent Cloud
  cluster API key from `../terraform-confluent-cloud`.
- A `checkpoints` container in the existing `stflinkrulerouterab1514` storage
  account, and a k8s Secret `azure-storage-account-key` (`account-key` key)
  wired to `AZURE_STORAGE_ACCOUNT_KEY` — see "Production checkpoint
  storage" below.

## Production checkpoint storage on Azure Blob

`--checkpoint.storage` now points at
`wasbs://checkpoints@stflinkrulerouterab1514.blob.core.windows.net/filter-route-job`
instead of the local ephemeral path every earlier test used. Two things
made that work:

1. **The `flink-azure-fs-hadoop` plugin**, baked into the image (see above).
   `wasbs://` (WASB, blob-endpoint) rather than `abfss://` (ADLS Gen2)
   because `stflinkrulerouterab1514` has hierarchical namespace **disabled**
   (`az storage account show ... --query isHnsEnabled` → `false`) — `abfss://`
   needs HNS, `wasbs://` doesn't.
2. **The storage account key, kept out of the `FlinkApplication` spec.**
   Hadoop-Azure needs `fs.azure.account.key.<account>.blob.core.windows.net`
   set in Flink config, but that config lives in the CR (visible via
   `kubectl get flinkapplication -o yaml` / `confluent flink application
   describe`) — putting the raw key there would break the pattern used for
   `AZURE_CONNECTION_STRING`/the CC API key everywhere else in this project.
   Instead `spec.flinkConfiguration` holds the *literal string*
   `${env.AZURE_STORAGE_ACCOUNT_KEY}`, and the shaded Hadoop `Configuration`
   class (confirmed via `strings` on the plugin jar's `.class` file —
   `env.`/`getenv` both present) resolves that against the pod's actual
   environment at runtime, same as `${env.VAR}` in real Hadoop. The key
   itself only ever lives in the `azure-storage-account-key` Secret.

**Verified real, not just configured**: after redeploying,
`az storage blob list --container-name checkpoints` shows real checkpoint
files —
`filter-route-job/<job-id>/chk-N/_metadata` (21KB) plus `shared`/`taskowned`
subdirectories — growing with each completed checkpoint. If the
`${env...}` substitution hadn't resolved, blob auth would have failed loudly
(403) rather than silently falling back to local storage, so a clean
checkpoint sequence is itself proof the wiring is correct, not just that a
path string was set.

One benign warning worth knowing about, not a bug: `Cannot create
recoverable writer due to Recoverable writers on AzureBlob are only
supported for ABFS, will use the ordinary writer.` — WASB doesn't support
Flink's recoverable-writer API (used for exactly-once *file sink* commits,
e.g. `StreamingFileSink`), only ABFS does. Checkpoint metadata files don't
need that API (they're written once, atomically renamed into place), so
this doesn't affect checkpointing correctness — it would matter if this job
ever gained a file-sink output, which it doesn't.

## Failure/recovery test

Proves the checkpoint storage from the section above is actually load-bearing
for recovery, not just a place files happen to land.

**Setup**: `upload_failure_test_blobs.py` uploads 20 blobs under
`source-events/failure-test/` — 10 `cust-1`/`us-east` (should match `rule-1`,
named `fail-match-1..10`) and 10 `cust-2`/`us-east` (no active rules, should
never match, named `fail-nomatch-1..10`).

**Test**: published all 20 blob-notification URIs to the in-cluster Kafka in
one shot, then `kubectl delete pod --grace-period=0 --force` on the running
TaskManager ~1.6s later — while the batch was still being fetched/matched,
well before the next checkpoint (30s interval) would have covered them.

**Observed recovery** (JobManager logs):
```
3 tasks will be restarted to recover the failed task ...
Restoring job ... from Checkpoint 26 @ ... located at
  wasbs://checkpoints@stflinkrulerouterab1514.blob.core.windows.net/filter-route-job/<job-id>/chk-26.
Recovering subtask 0 to checkpoint 26 for source Source: blob-notifications-source.
```
A replacement TaskManager pod was scheduled automatically, the job resumed
`RUNNING`, and checkpointing (checkpoint 27, 28, 29...) continued normally —
no manual intervention.

**Correctness, verified against the real `matches` topic on Confluent
Cloud**: all 10 `fail-match-*` log IDs present — **zero data loss** — each
appearing exactly twice (once before the kill, once replayed after restoring
from checkpoint 26, which predates the batch) — the "some redelivery is
expected/acceptable" duplication this design assumes, and directly
attributable to the checkpoint-rewind mechanism being tested, not a bug.
Zero `fail-nomatch-*` records — the customer-scoped filtering stayed correct
through the crash, not just the delivery.

This test exercises TaskManager failure (the task-execution/state-holding
process) — the meaningful case for "does checkpointing actually work."
JobManager failure is a different, HA/leader-election concern (Kubernetes
HA config, not exercised here) and was treated as out of scope alongside
multi-region orchestration.

## Rule scale test (broadcast state at volume)

Every prior test used exactly 1 rule for 1 customer. Real production is
~15,000 rules/region, 3-20/customer — this proves the mechanism at a
representative-but-not-full scale, per the user's explicit choice of
~2,000-5,000 rules for this round.

**Setup** (`generate_scale_rules.py`): 3,372 rules across 300 customers
(`scale-cust-1`..`scale-cust-300`), 3-20 rules/customer (avg 11.2) — matching
the real per-customer shape. Each customer gets exactly one "live" rule
(`region == us-east`) plus N-1 "decoy" rules (`region == zz-decoy-region`,
guaranteed to never match anything) — real broadcast-state volume without
ambiguous multi-match verification. Published all 3,372 as `UPSERT`s to the
real `filter-control` topic on Confluent Cloud in ~4 seconds.

**Verification** (`scale_test_verify.py`): sampled 30 customers spread across
the full range (every 10th), uploaded one `us-east` test blob per sampled
customer, published the notifications, and diffed the real `matches` topic
against the exact expected `(customerId, ruleId)` pairs.

**Result**: 30/30 correct — zero missing, zero wrong, zero extra. Every
sampled customer matched exactly their own `-live` rule; none of the ~3,072
decoy rules ever fired despite sitting in the same broadcast state. Job
stayed healthy throughout (checkpointing continued normally, zero restarts).
Checkpoint size grew from ~18KB (pre-scale-test baseline) to ~261KB after —
consistent with ~3,372 JSON-serialized rules living in operator (broadcast)
state, which Flink snapshots as a single per-checkpoint blob rather than
through the RocksDB-backed keyed-state path (hence it shows up directly
under `chk-N/`, not `shared/`).

## Savepoint-based upgrade test

Every deployment up to this point was either a fresh start (`upgradeMode:
stateless`) or a checkpoint-based crash recovery (the failure test above,
Flink's own automatic mechanism, not a deliberate operator-driven upgrade).
This proves the actual **planned-upgrade** path: trigger a savepoint, stop,
resubmit from it, confirm state survives — with the 3,372-rule broadcast
state from the scale test still loaded, as the thing actually being proven
to survive.

**Two spec prerequisites the Flink Kubernetes Operator enforces** (both
surfaced as clean validation errors, not silent misbehavior, when missing):
`execution.checkpointing.dir` and `execution.checkpointing.savepoint-dir`
must be set in `flinkConfiguration` before `upgradeMode: savepoint` is
accepted — the operator needs to know where to put the savepoint it's about
to take on your behalf. Added both, pointing at the same `checkpoints`
container from the section above (savepoints under a `savepoints/` prefix).

**Test**: changed `job.upgradeMode` from `stateless` to `savepoint`, and
bumped TaskManager memory (1024m → 1200m) as a real, harmless spec diff to
force the operator to reconcile. Applied via `confluent flink application
update`.

**Observed** (JobManager logs) — the operator took a savepoint of the
running job automatically, then started a new job from it, no manual
trigger/stop/resubmit orchestration needed:
```
Starting job aab477cc... from savepoint
  wasbs://checkpoints@stflinkrulerouterab1514.blob.core.windows.net/savepoints/filter-route-job/savepoint-6e1b61-e003ebb067e9
Reset the checkpoint ID of job aab477cc... to 279.
Restoring job aab477cc... from Savepoint 278 @ 0 for aab477cc... located at
  wasbs://checkpoints@stflinkrulerouterab1514.blob.core.windows.net/savepoints/filter-route-job/savepoint-6e1b61-e003ebb067e9.
Restoring SplitEnumerator of source Source: filter-control from checkpoint.
```
Checkpoint numbering continued from **279** onward (not reset to 1) —
confirms this is continuity from the savepoint, not a fresh start with a
similar-looking log line. The `filter-control` source enumerator explicitly
restored *from checkpoint*, not from `OffsetsInitializer.earliest()` — i.e.
it did **not** replay the full rule history to rebuild broadcast state,
which is exactly the property `upgradeMode: stateless` (used everywhere
else in this project) does *not* have.

**Functional proof, not just log-reading**: uploaded one new test blob for
`scale-cust-141` (one of the 300 scale-test customers) and published its
notification — **without republishing any of the 3,372 rules**. The real
`matches` topic on Confluent Cloud produced exactly the expected match:
```json
{"customerId":"scale-cust-141","ruleId":"scale-cust-141-live","logId":"post-savepoint-check-141", ...}
```
Confirms the entire rule-scale broadcast state, decoys included, survived
the upgrade intact — not just that the job restarted and happened to still
be healthy.

## Why a throwaway Kafka for blob-notifications, not the real design

`flink-app`'s actual design calls for a self-managed Kafka for
`blob-notifications` and Confluent Cloud for `filter-control`/`matches` (see
the root README). The `filter-control`/`matches` half is now real — see
`../terraform-confluent-cloud`. `blob-notifications` is deliberately still
this minimal in-cluster Kafka: standing up a real version of that side
wasn't the point of the original exercise — the point was proving the
*deployment mechanism itself* (FlinkApplication submission, image/jar
packaging, secret wiring, pod scheduling, checkpointing) actually works
against real CMF/AKS, and a throwaway Kafka was the fastest way to prove
that without also deciding a production topology for the high-volume side.
Revisit before this becomes a real deployment.

## One real gotcha worth remembering

Kafka running inside the cluster is **not reachable via `kubectl port-forward`
for actual produce/consume** — the initial connection through the forwarded
port works, but Kafka's client protocol then redirects to the broker's
*advertised* address (an internal pod/service DNS name your laptop can't
resolve), and the client hangs. Verified this and moved on rather than
lose time on it — `kubectl exec` into the broker pod and run
`kafka-console-producer.sh`/`kafka-console-consumer.sh` from there instead
(what was actually used to validate this deployment, reusing the same known
e2e test blobs from `../flink-app`'s local test).

## Verification performed

Published the same rule and reused the same 4 known e2e test blobs
(`../listing-connector/upload_e2e_test_blobs.py`'s output from earlier
local testing): blob-notifications via `kubectl exec` into the in-cluster
Kafka broker pod, the rule to the real `filter-control` topic on Confluent
Cloud (`kcat`), matches consumed from the real `matches` topic on Confluent
Cloud. Result: identical to every prior local test — 2 correct matches, 1
correct wrong-region rejection, 1 correct cross-customer isolation. Same
behavior, now proven on real CMF/AKS with real Confluent Cloud for the
control/output topics, not a local cluster standing in for both.

## Rebuilding after a flink-app change

```bash
cd ../flink-app && mvn -q clean package
cp target/filter-route-job.jar ../cmf-deploy/docker/
az acr build --registry acrflinkrulerouter --image filter-route-job:latest ../cmf-deploy/docker
# then either delete+recreate the FlinkApplication, or use upgradeMode: stateless
# and re-submit - see Confluent Platform for Flink docs for in-place upgrades
```

## Teardown

```bash
confluent flink application delete filter-route-job --environment env1 --url http://localhost:8080
kubectl delete -f 03-topics.yaml -f 02-kafka.yaml -f 01-kafka-nodepool.yaml
helm uninstall strimzi-cluster-operator -n kafka
kubectl delete namespace kafka
az acr delete --name acrflinkrulerouter --resource-group rg-flink-rule-router --yes
kubectl delete secret azure-storage-conn-str confluent-cloud-creds azure-storage-account-key -n flink
az storage container delete --name checkpoints --account-name stflinkrulerouterab1514 --account-key "$(az storage account keys list -g rg-flink-rule-router --account-name stflinkrulerouterab1514 --query '[0].value' -o tsv)"
```

Also run `terraform destroy` in `../terraform-confluent-cloud` — see that
project's README for the exact commands (needs the org-level Cloud API key
re-exported first).
