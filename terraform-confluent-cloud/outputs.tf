output "environment_id" { value = confluent_environment.main.id }
output "kafka_cluster_id" { value = confluent_kafka_cluster.main.id }
output "kafka_bootstrap" { value = confluent_kafka_cluster.main.bootstrap_endpoint }
output "kafka_rest_endpoint" { value = confluent_kafka_cluster.main.rest_endpoint }
output "app_service_account_id" { value = confluent_service_account.app.id }

output "app_kafka_api_key" {
  value     = confluent_api_key.app_kafka.id
  sensitive = true
}

output "app_kafka_api_secret" {
  value     = confluent_api_key.app_kafka.secret
  sensitive = true
}
