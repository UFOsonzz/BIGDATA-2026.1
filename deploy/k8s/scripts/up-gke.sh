#!/usr/bin/env bash
# Remote benchmark environment on GKE (zonal cluster, three node pools). Requires gcloud auth and a billing-enabled
# project whose CPU quota in $GCP_REGION covers INFRA + RUNNER + FLINK_NODES_MAX nodes.
source "$(dirname "$0")/common.sh"
[[ -n "$GCP_PROJECT" ]] || { echo "set GCP_PROJECT"; exit 2; }
gcloud config set project "$GCP_PROJECT" >/dev/null
gcloud services enable container.googleapis.com artifactregistry.googleapis.com compute.googleapis.com

cpus() { gcloud compute machine-types describe "$1" --zone "$GCP_ZONE" --format='value(guestCpus)'; }
need=$(( $(cpus "$INFRA_MACHINE")*INFRA_NODES + $(cpus "$RUNNER_MACHINE") + $(cpus "$FLINK_MACHINE")*FLINK_NODES_MAX ))
limit=$(gcloud compute regions describe "$GCP_REGION" --format=json | python3 -c \
  "import json,sys; q=[x for x in json.load(sys.stdin)['quotas'] if x['metric'] in ('CPUS','E2_CPUS')]; print(int(min(x['limit'] for x in q)))")
echo "vCPU needed at full scale-out: $need; regional quota: $limit"
if (( need > limit )); then
  echo "Quota too small: lower FLINK_NODES_MAX / machine sizes or request a CPUS quota increase." >&2; exit 2
fi

gcloud artifacts repositories describe finstream --location "$GCP_REGION" >/dev/null 2>&1 || \
  gcloud artifacts repositories create finstream --repository-format=docker --location "$GCP_REGION"

if ! gcloud container clusters describe "$GKE_CLUSTER" --zone "$GCP_ZONE" >/dev/null 2>&1; then
  gcloud container clusters create "$GKE_CLUSTER" --zone "$GCP_ZONE" --release-channel regular \
    --machine-type "$INFRA_MACHINE" --num-nodes "$INFRA_NODES" --node-labels finstream.io/pool=infra \
    --disk-type pd-balanced --disk-size 100 --enable-ip-alias --workload-pool "$GCP_PROJECT.svc.id.goog"
  gcloud container node-pools create runner --cluster "$GKE_CLUSTER" --zone "$GCP_ZONE" \
    --machine-type "$RUNNER_MACHINE" --num-nodes 1 --disk-type pd-ssd --disk-size 100 \
    --node-labels finstream.io/pool=runner --node-taints finstream.io/pool=runner:NoSchedule
  gcloud container node-pools create flink --cluster "$GKE_CLUSTER" --zone "$GCP_ZONE" \
    --machine-type "$FLINK_MACHINE" --num-nodes 1 --enable-autoscaling --min-nodes 1 --max-nodes "$FLINK_NODES_MAX" \
    --disk-type pd-ssd --disk-size 100 --node-labels finstream.io/pool=flink --node-taints finstream.io/pool=flink:NoSchedule
fi
gcloud container clusters get-credentials "$GKE_CLUSTER" --zone "$GCP_ZONE"
"$(dirname "$0")/build.sh" gke
kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -
"$(dirname "$0")/apply.sh" gke
kubectl -n "$NAMESPACE" patch configmap runner-env --type merge -p "{\"data\":{\"FINSTREAM_WORKER_NODES_MAX\":\"$FLINK_NODES_MAX\"}}" || true
