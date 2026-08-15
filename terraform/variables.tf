variable "owner_email" {
  description = "Value for an owner_email tag applied to created resources - some subscriptions require this via policy; adjust/remove if yours doesn't"
  type        = string
  default     = "you@example.com"
}

variable "resource_group_name" {
  type    = string
  default = "rg-flink-rule-router"
}

# Resource group location. Storage account is created here. Kept the same as
# aks_location by default, since data locality between Flink and the Azure
# Blob source is the point — split them if your subscription's AKS quota
# forces the cluster into a different region than the storage account.
variable "location" {
  type    = string
  default = "eastus"
}

variable "aks_location" {
  # Check your subscription's per-region AKS vCPU quota before picking a
  # region — this defaults to westus2, but any region with headroom works.
  type    = string
  default = "westus2"
}

variable "aks_node_count" {
  type    = number
  default = 2
}

# Standard_D4s_v5 = 4 vCPU / 16GiB RAM each. 2 nodes gives 8 vCPU / 32GiB total -
# CMF + Flink Kubernetes Operator alone need ~4GiB RAM / 4 vCPU per Confluent's
# docs (docs.confluent.io/cp-flink/current/installation/helm.html), so this
# leaves real headroom for an actual FlinkApplication's JM/TM pods on top.
# Check `az vm list-usage --location <aks_location>` against your subscription's
# per-family vCPU quota before bumping this.
variable "aks_node_vm_size" {
  type    = string
  default = "Standard_D4s_v5"
}

variable "name_suffix" {
  description = "Suffix for globally-unique resource names (storage account). Leave blank to auto-generate."
  type        = string
  default     = ""
}

variable "cert_manager_version" {
  description = "cert-manager release tag - CMF's Flink Kubernetes Operator webhooks require it installed first"
  type        = string
  default     = "v1.18.2"
}

variable "flink_kubernetes_operator_chart_version" {
  type    = string
  default = "~1.150.0"
}

variable "cmf_chart_version" {
  type    = string
  default = "~2.4.0"
}

variable "flink_namespace" {
  description = "Kubernetes namespace for the Flink Kubernetes Operator + CMF + FlinkApplications"
  type        = string
  default     = "flink"
}
