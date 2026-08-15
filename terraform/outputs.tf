output "resource_group_name" {
  value = azurerm_resource_group.this.name
}

output "aks_cluster_name" {
  value = azurerm_kubernetes_cluster.this.name
}

output "aks_location" {
  value = azurerm_kubernetes_cluster.this.location
}

output "storage_account_name" {
  value = azurerm_storage_account.this.name
}

output "storage_container_name" {
  value = azurerm_storage_container.source_events.name
}

output "get_credentials_command" {
  value = "az aks get-credentials --resource-group ${azurerm_resource_group.this.name} --name ${azurerm_kubernetes_cluster.this.name} --overwrite-existing"
}

output "cmf_namespace" {
  value = kubernetes_namespace.flink.metadata[0].name
}

output "cmf_port_forward_command" {
  value = "kubectl port-forward -n ${kubernetes_namespace.flink.metadata[0].name} svc/cmf-service 8080:80"
}

output "confluent_flink_environment_create_command" {
  value = "confluent flink environment create env1 --url http://localhost:8080 --kubernetes-namespace ${kubernetes_namespace.flink.metadata[0].name}"
}

output "get_azure_connection_string_command" {
  value = "az storage account show-connection-string --name ${azurerm_storage_account.this.name} --resource-group ${azurerm_resource_group.this.name} -o tsv"
}
