variable "confluent_cloud_api_key" {
  type        = string
  description = "Confluent Cloud (resource-management) API key."
}

variable "confluent_cloud_api_secret" {
  type      = string
  sensitive = true
}

variable "azure_region" {
  type        = string
  default     = "westus2"
  description = "Same region as aks-flink-rule-router, to keep the Flink job's Kafka traffic in-region."
}

variable "prefix" {
  type    = string
  default = "filter-route"
}
