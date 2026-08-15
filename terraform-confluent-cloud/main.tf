# ==============================================================================
# Real Confluent Cloud Kafka for filter-control/matches (task: production Kafka
# topology, see the root README). blob-notifications
# stays on the self-managed Strimzi Kafka in ../cmf-deploy — this only covers the
# two topics the design puts on Confluent Cloud.
#
# BASIC cluster: single-zone, pay-as-you-go by usage (no fixed hourly cost), no
# PrivateLink — deliberately the cheapest option that's still real CC, matching
# this PoC's proven-the-mechanism scope rather than a production HA topology.
# ==============================================================================

resource "confluent_environment" "main" {
  display_name = "${var.prefix}-poc"
  stream_governance {
    package = "ESSENTIALS"
  }
}

resource "confluent_kafka_cluster" "main" {
  display_name = "${var.prefix}-cluster"
  availability = "SINGLE_ZONE"
  cloud        = "AZURE"
  region       = var.azure_region
  basic {}
  environment {
    id = confluent_environment.main.id
  }
}

resource "confluent_service_account" "app" {
  display_name = "${var.prefix}-flink-job-sa"
  description  = "filter-route-job's identity for filter-control/matches on Confluent Cloud"
}

resource "confluent_role_binding" "app_cluster_admin" {
  principal   = "User:${confluent_service_account.app.id}"
  role_name   = "CloudClusterAdmin"
  crn_pattern = confluent_kafka_cluster.main.rbac_crn
}

resource "confluent_api_key" "app_kafka" {
  display_name = "${var.prefix}-flink-job-kafka-key"
  owner {
    id          = confluent_service_account.app.id
    api_version = confluent_service_account.app.api_version
    kind        = confluent_service_account.app.kind
  }
  managed_resource {
    id          = confluent_kafka_cluster.main.id
    api_version = confluent_kafka_cluster.main.api_version
    kind        = confluent_kafka_cluster.main.kind
    environment {
      id = confluent_environment.main.id
    }
  }
  depends_on = [confluent_role_binding.app_cluster_admin]
}

resource "confluent_kafka_topic" "filter_control" {
  kafka_cluster {
    id = confluent_kafka_cluster.main.id
  }
  topic_name       = "filter-control"
  partitions_count = 6
  rest_endpoint    = confluent_kafka_cluster.main.rest_endpoint
  credentials {
    key    = confluent_api_key.app_kafka.id
    secret = confluent_api_key.app_kafka.secret
  }
}

resource "confluent_kafka_topic" "matches" {
  kafka_cluster {
    id = confluent_kafka_cluster.main.id
  }
  topic_name       = "matches"
  partitions_count = 6
  rest_endpoint    = confluent_kafka_cluster.main.rest_endpoint
  credentials {
    key    = confluent_api_key.app_kafka.id
    secret = confluent_api_key.app_kafka.secret
  }
}
