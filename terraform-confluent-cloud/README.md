# terraform-confluent-cloud

Provisions the real Confluent Cloud Kafka that `filter-control`/`matches` run
on. `blob-notifications` stays on the self-managed Strimzi Kafka in `../cmf-deploy`
— by design (see that project's README, "Why a throwaway Kafka"), so this
only covers the two topics the architecture puts on Confluent Cloud.

## What's here

Terraform against the `confluentinc/confluent` provider:
- `confluent_environment` — new environment, Stream Governance ESSENTIALS.
- `confluent_kafka_cluster` — **Basic**, single-zone, Azure `westus2` (same
  region as `aks-flink-rule-router`, to keep the Flink job's Kafka traffic
  in-region). Basic bills by usage (ingress/egress GB, partition-hours), no
  fixed hourly cost — deliberately the cheapest real option, matching this
  round's "prove the mechanism" scope rather than a production HA topology.
- `confluent_service_account` + `confluent_role_binding` (`CloudClusterAdmin`
  on the cluster) + `confluent_api_key` — the identity `filter-route-job` uses.
- `confluent_kafka_topic` x2 — `filter-control`, `matches` (6 partitions each,
  matching `blob-notifications`' partition count in `../cmf-deploy`).

## Credentials

Applied using an **org-level Cloud API key** (type "Cloud resource
management" in the CC console) — not a cluster-scoped key, which the
provider rejects for creating environments/clusters. If you load the key from
a `.env`-style file yourself, watch for quoted values (`="…"`) — a naive
`.strip()` on whitespace alone leaves the quote characters in, and
Confluent's API returns a misleading `401: invalid API key` rather than a
parse error.

Passed to Terraform via `TF_VAR_confluent_cloud_api_key`/`_secret` env vars,
never written to a `.tfvars` file. The resulting **cluster** API key/secret
(what the Flink job actually authenticates with) are written to `.secrets/`
in this directory (gitignored-by-convention, not committed) by:

```bash
terraform output -raw app_kafka_api_key    > .secrets/kafka-api-key.txt
terraform output -raw app_kafka_api_secret > .secrets/kafka-api-secret.txt
terraform output -raw kafka_bootstrap      > .secrets/kafka-bootstrap.txt
```

## Verification performed

1. `kcat` produce+consume directly against the cluster (SASL_SSL/PLAIN) to
   prove the credentials work before touching the Flink job at all.
2. Updated `../flink-app`'s `FilterRouteJob` to take filter-control/matches
   on a *separate* bootstrap-servers + SASL config from blob-notifications
   (`--cc.bootstrap-servers`/`--cc.api-key`/`--cc.api-secret`, api-key/secret
   also readable from `CC_API_KEY`/`CC_API_SECRET` env vars so the real
   deployment sources them from a k8s Secret, same pattern as
   `AZURE_CONNECTION_STRING`). Omitting `--cc.bootstrap-servers` entirely
   preserves every pre-existing local/e2e test unchanged (single in-cluster
   Kafka, no CC, no SASL).
3. Redeployed to the real CMF/AKS `FlinkApplication` with a new k8s Secret
   `confluent-cloud-creds` (`api-key`/`api-secret` keys) wired to
   `CC_API_KEY`/`CC_API_SECRET`, and `--cc.bootstrap-servers
   pkc-xxxxx.westus2.azure.confluent.cloud:9092` added to `job.args`.
4. Republished all 4 known e2e test blobs (`../listing-connector/upload_e2e_test_blobs.py`'s
   output, still present in `source-events/e2e-test/` from earlier local
   testing) as blob-notifications on the in-cluster Kafka, with the matching
   rule published to the real `filter-control` topic on Confluent Cloud.
   Consumed the real `matches` topic on Confluent Cloud and got exactly the
   2 expected matches (`log-1`, `log-2`, cust-1/us-east) — `log-3`
   (cust-1/us-west, wrong region) and `log-4` (cust-2, no rules) correctly
   produced nothing. Identical result to every prior local/CMF test, now on
   real Confluent Cloud instead of a Kafka topic name that only had "cloud"
   in its README description.

## Two real gotchas hit along the way

- **`:latest` doesn't force a re-pull.** After rebuilding the image with the
  CC wiring and pushing it as `filter-route-job:latest` again, the AKS node
  kept running the *old* cached image (`imagePullPolicy: IfNotPresent`
  default) — confirmed by comparing the running pod's `imageID` digest to
  the freshly-pushed digest. Fixed by adding `"imagePullPolicy": "Always"`
  to the `FlinkApplication` spec (top-level, sibling of `image`) — needed
  for every future redeploy in this project too (failure/recovery test,
  savepoint test), not just this one.
- **A manual `kcat` test message on a real topic doesn't disappear.** The
  first connectivity check published a plain-string test message to
  `filter-control` at offset 0. Once the real job pointed at that topic and
  read from `earliest` (required — a stateless-upgrade job must replay full
  rule history to rebuild its broadcast state on every restart), it crash-
  looped on `JsonParseException: Unrecognized token 'test'` trying to
  deserialize that message as a `RuleUpdate`. Fixed with
  `terraform apply -replace='confluent_kafka_topic.filter_control'` to
  recreate the topic clean, then restarted the job.

## Teardown

```bash
cd terraform-confluent-cloud
export TF_VAR_confluent_cloud_api_key="<org-level Cloud API key>"
export TF_VAR_confluent_cloud_api_secret="<org-level Cloud API secret>"
terraform destroy
rm -rf .secrets
kubectl delete secret confluent-cloud-creds -n flink
```

Also revert `../cmf-deploy/filter-route-application.json`'s `job.args` (drop
`--cc.bootstrap-servers`) and redeploy, or the running job will fail trying
to reach a cluster that no longer exists.
