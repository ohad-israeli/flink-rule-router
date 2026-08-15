resource "local_sensitive_file" "kubeconfig" {
  content  = azurerm_kubernetes_cluster.this.kube_config_raw
  filename = "${path.module}/.kubeconfig"
}

provider "kubernetes" {
  host                   = azurerm_kubernetes_cluster.this.kube_config[0].host
  client_certificate     = base64decode(azurerm_kubernetes_cluster.this.kube_config[0].client_certificate)
  client_key             = base64decode(azurerm_kubernetes_cluster.this.kube_config[0].client_key)
  cluster_ca_certificate = base64decode(azurerm_kubernetes_cluster.this.kube_config[0].cluster_ca_certificate)
}

provider "helm" {
  kubernetes {
    host                   = azurerm_kubernetes_cluster.this.kube_config[0].host
    client_certificate     = base64decode(azurerm_kubernetes_cluster.this.kube_config[0].client_certificate)
    client_key             = base64decode(azurerm_kubernetes_cluster.this.kube_config[0].client_key)
    cluster_ca_certificate = base64decode(azurerm_kubernetes_cluster.this.kube_config[0].cluster_ca_certificate)
  }
}

resource "kubernetes_namespace" "flink" {
  metadata {
    name = var.flink_namespace
  }
}

# cert-manager: applied via its raw release manifest (matching Confluent's own
# documented install path, not a helm chart) because the Flink Kubernetes
# Operator's admission webhooks require it present before the operator installs.
# docs.confluent.io/cp-flink/current/get-started/get-started-application.html
resource "null_resource" "cert_manager" {
  triggers = {
    version = var.cert_manager_version
  }

  provisioner "local-exec" {
    command = <<-EOT
      export KUBECONFIG=${local_sensitive_file.kubeconfig.filename}
      kubectl apply -f https://github.com/jetstack/cert-manager/releases/download/${var.cert_manager_version}/cert-manager.yaml
      kubectl wait --for=condition=Available --timeout=180s -n cert-manager deployment --all
    EOT
  }

  depends_on = [azurerm_kubernetes_cluster.this]
}

resource "helm_release" "flink_kubernetes_operator" {
  name       = "cp-flink-kubernetes-operator"
  repository = "https://packages.confluent.io/helm"
  chart      = "flink-kubernetes-operator"
  version    = var.flink_kubernetes_operator_chart_version
  namespace  = kubernetes_namespace.flink.metadata[0].name

  set {
    name  = "watchNamespaces"
    value = "{${var.flink_namespace}}"
  }

  depends_on = [null_resource.cert_manager]
}

resource "helm_release" "cmf" {
  name       = "cmf"
  repository = "https://packages.confluent.io/helm"
  chart      = "confluent-manager-for-apache-flink"
  version    = var.cmf_chart_version
  namespace  = kubernetes_namespace.flink.metadata[0].name

  set {
    name  = "encryption.enabled"
    value = "false"
  }

  # No license.secretRef set -> CMF auto-generates a trial license, per
  # docs.confluent.io/cp-flink/current/installation/helm.html

  depends_on = [helm_release.flink_kubernetes_operator]
}

# Azure Blob connection string, for whatever FlinkApplication/connector config
# ends up reading from the source-events container. Key name is a placeholder -
# match it to however the Flink Azure filesystem connector (flink-azure-fs-hadoop)
# ends up configured (core-site.xml style key vs. a plain env var) when that
# FlinkApplication gets built - this secret just makes the value available in
# the cluster ahead of that.
resource "kubernetes_secret" "azure_storage_creds" {
  metadata {
    name      = "azure-storage-creds"
    namespace = kubernetes_namespace.flink.metadata[0].name
  }

  data = {
    "connection-string.properties" = "connectionString=${azurerm_storage_account.this.primary_connection_string}"
  }

  type = "Opaque"
}
