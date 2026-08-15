terraform {
  required_version = ">= 1.5"
  required_providers {
    confluent = {
      source  = "confluentinc/confluent"
      version = "~> 2.0"
    }
  }
}

# Cloud (resource-management) API key/secret — org-level key from
# ~/Code/claude/remote/.env, passed in via TF_VAR_ env vars, never written to disk here.
provider "confluent" {
  cloud_api_key    = var.confluent_cloud_api_key
  cloud_api_secret = var.confluent_cloud_api_secret
}
