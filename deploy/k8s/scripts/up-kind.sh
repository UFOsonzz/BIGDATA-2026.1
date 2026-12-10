#!/usr/bin/env bash
# Local smoke environment: kind cluster + metrics-server + images + manifests.
source "$(dirname "$0")/common.sh"
if ! kind get clusters | grep -qx "$KIND_CLUSTER"; then
  data_dir="${FINSTREAM_DATA:-$ROOT/data}"   # host directory mounted as the dataset; may be outside the repository
  mkdir -p "$data_dir"
  sed "s#HOST_DATA#$data_dir#" "$K8S/overlays/kind/cluster.yaml" > "$ROOT/.tmp-kind-cluster.yaml"
  kind create cluster --name "$KIND_CLUSTER" --config "$ROOT/.tmp-kind-cluster.yaml"
  rm -f "$ROOT/.tmp-kind-cluster.yaml"
fi
kubectl config use-context "kind-$KIND_CLUSTER"
# metrics-server provides `kubectl top` (resource evidence); kind kubelets use self-signed certificates.
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.7.2/components.yaml
kubectl -n kube-system patch deployment metrics-server --type=json \
  -p '[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]' || true
"$(dirname "$0")/build.sh" kind
"$(dirname "$0")/apply.sh" kind
