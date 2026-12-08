#!/usr/bin/env bash
# Deletes the GKE cluster and its disks (results must be fetched first: remote.sh fetch).
source "$(dirname "$0")/common.sh"
# --yes skips the prompt; --registry also deletes the Artifact Registry repository with the images.
yes=""; registry=""
for arg in "$@"; do case "$arg" in --yes) yes=1 ;; --registry) registry=1 ;; esac; done
if [[ -z "$yes" ]]; then
  read -r -p "Delete GKE cluster $GKE_CLUSTER in $GCP_ZONE and all its volumes? [y/N] " answer
  [[ "$answer" == y ]] || exit 1
fi
# Dynamically provisioned disks are released with their PVCs; delete the namespace first so none is orphaned.
kubectl delete namespace "$NAMESPACE" --wait=true --timeout=10m || true
gcloud container clusters delete "$GKE_CLUSTER" --zone "$GCP_ZONE" --quiet
if [[ -n "$registry" ]]; then
  gcloud artifacts repositories delete finstream --location "$GCP_REGION" --quiet
else
  echo "Artifact Registry repository 'finstream' is kept; delete it with: $0 --yes --registry"
fi
left=$(gcloud compute disks list --filter="zone:($GCP_ZONE) AND -users:*" --format='value(name)')
[[ -z "$left" ]] || echo "Unattached disks still billed (check and delete): $left"
