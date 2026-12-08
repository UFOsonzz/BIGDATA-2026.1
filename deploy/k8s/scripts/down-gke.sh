#!/usr/bin/env bash
# Deletes the GKE cluster and its disks (results must be fetched first: remote.sh fetch).
source "$(dirname "$0")/common.sh"
read -r -p "Delete GKE cluster $GKE_CLUSTER in $GCP_ZONE and all its volumes? [y/N] " answer
[[ "$answer" == y ]] || exit 1
gcloud container clusters delete "$GKE_CLUSTER" --zone "$GCP_ZONE" --quiet
echo "Artifact Registry repository 'finstream' is kept; delete it with:"
echo "  gcloud artifacts repositories delete finstream --location $GCP_REGION"
