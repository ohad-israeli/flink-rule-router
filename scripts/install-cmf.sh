#!/usr/bin/env bash
# Installs cert-manager, the Confluent Flink Kubernetes Operator, and CMF
# (Confluent Manager for Apache Flink) onto whatever Kubernetes cluster your
# *current* kubectl context points at. Cluster-agnostic on purpose - works the
# same against the AKS cluster from ../terraform or a local Colima/minikube/kind
# cluster, so it's a manual-fallback alternative to terraform/cmf.tf, not a
# replacement for it. Re-running is safe (helm upgrade --install is idempotent).
#
# Prerequisites: kubectl context already pointing at the target cluster,
# helm 3, and a cluster version in the 1.25-1.36 range.
#
# Usage: ./install-cmf.sh [namespace]

set -euo pipefail

NAMESPACE="${1:-flink}"
CERT_MANAGER_VERSION="v1.18.2"
OPERATOR_CHART_VERSION="~1.150.0"
CMF_CHART_VERSION="~2.4.0"

echo "== Target context: $(kubectl config current-context) =="
echo "== Namespace: ${NAMESPACE} =="
read -r -p "Continue? [y/N] " confirm
[[ "${confirm}" == "y" || "${confirm}" == "Y" ]] || exit 1

kubectl create namespace "${NAMESPACE}" --dry-run=client -o yaml | kubectl apply -f -

echo "-- Installing cert-manager ${CERT_MANAGER_VERSION} (required by the Flink Kubernetes Operator's webhooks) --"
kubectl apply -f "https://github.com/jetstack/cert-manager/releases/download/${CERT_MANAGER_VERSION}/cert-manager.yaml"
kubectl wait --for=condition=Available --timeout=180s -n cert-manager deployment --all

echo "-- Adding the Confluent helm repo --"
helm repo add confluentinc https://packages.confluent.io/helm
helm repo update

echo "-- Installing the Flink Kubernetes Operator --"
helm upgrade --install cp-flink-kubernetes-operator \
  --version "${OPERATOR_CHART_VERSION}" \
  confluentinc/flink-kubernetes-operator \
  --namespace "${NAMESPACE}" \
  --set watchNamespaces="{${NAMESPACE}}"

echo "-- Installing CMF (no license set -> auto trial license) --"
helm upgrade --install cmf \
  --version "${CMF_CHART_VERSION}" \
  confluentinc/confluent-manager-for-apache-flink \
  --namespace "${NAMESPACE}" \
  --set encryption.enabled=false

echo "-- Waiting for pods in ${NAMESPACE} --"
kubectl wait --for=condition=Ready --timeout=300s -n "${NAMESPACE}" pods --all

kubectl get pods -n "${NAMESPACE}"

cat <<EOF

Done. Next:
  kubectl port-forward -n ${NAMESPACE} svc/cmf-service 8080:80 &
  confluent flink environment create env1 --url http://localhost:8080 --kubernetes-namespace ${NAMESPACE}
EOF
