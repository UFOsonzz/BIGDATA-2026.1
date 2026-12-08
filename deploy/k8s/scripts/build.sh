#!/usr/bin/env bash
# build.sh kind  -> build for the local architecture and load into the kind cluster
# build.sh gke   -> build linux/amd64 images and push them to Artifact Registry (prints the tag)
source "$(dirname "$0")/common.sh"
target="${1:?kind|gke}"
case "$target" in
  kind)
    for image in "${IMAGES[@]}"; do
      docker build -t "$image:local" "$(image_context "$image")"
      kind load docker-image "$image:local" --name "$KIND_CLUSTER"
    done ;;
  gke)
    gcloud auth configure-docker "${GCP_REGION}-docker.pkg.dev" --quiet
    for image in "${IMAGES[@]}"; do
      docker buildx build --platform linux/amd64 --push -t "$REGISTRY/$image:$TAG" "$(image_context "$image")"
    done
    echo "$TAG" > "$K8S/overlays/gke/.image-tag"
    echo "pushed tag $TAG" ;;
  *) echo "unknown target $target" >&2; exit 2 ;;
esac
