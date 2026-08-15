resource "random_id" "suffix" {
  count       = var.name_suffix == "" ? 1 : 0
  byte_length = 3
}

locals {
  suffix = var.name_suffix != "" ? var.name_suffix : random_id.suffix[0].hex
  tags = {
    owner_email = var.owner_email
  }
}

resource "azurerm_resource_group" "this" {
  name     = var.resource_group_name
  location = var.location
  tags     = local.tags
}

resource "azurerm_storage_account" "this" {
  name                     = "stflinkrulerouter${local.suffix}"
  resource_group_name      = azurerm_resource_group.this.name
  location                 = azurerm_resource_group.this.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  account_kind             = "StorageV2"
  tags                     = local.tags
}

resource "azurerm_storage_container" "source_events" {
  name                  = "source-events"
  storage_account_name  = azurerm_storage_account.this.name
  container_access_type = "private"
}

resource "azurerm_kubernetes_cluster" "this" {
  name                = "aks-flink-rule-router"
  location            = var.aks_location
  resource_group_name = azurerm_resource_group.this.name
  dns_prefix          = "aks-flink-rule-router"
  tags                = local.tags

  default_node_pool {
    name       = "nodepool1"
    node_count = var.aks_node_count
    vm_size    = var.aks_node_vm_size
  }

  identity {
    type = "SystemAssigned"
  }
}
