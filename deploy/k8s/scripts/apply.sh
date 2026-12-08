#!/usr/bin/env bash
# apply.sh kind|gke|single : render the overlay, point images at the right registry, apply and wait for readiness.
source "$(dirname "$0")/common.sh"
target="${1:?kind|gke|single}"
rendered="$(kubectl kustomize --load-restrictor LoadRestrictionsNone "$K8S/overlays/$target")"
if [[ "$target" == gke ]]; then
  tag="$(cat "$K8S/overlays/gke/.image-tag")"
  for image in "${IMAGES[@]}"; do
    rendered="${rendered//image: $image:local/image: $REGISTRY/$image:$tag}"
  done
  rendered="${rendered//imagePullPolicy: IfNotPresent/imagePullPolicy: Always}"
fi
"$(dirname "$0")/secrets.sh"
printf '%s\n' "$rendered" | kubectl apply -f -
for sts in kafka minio clickhouse; do kubectl -n "$NAMESPACE" rollout status statefulset/$sts --timeout=15m; done
for deploy in flink-jobmanager flink-taskmanager finstream-runner prometheus grafana kafka-exporter; do
  kubectl -n "$NAMESPACE" rollout status deployment/$deploy --timeout=15m
done
kubectl -n "$NAMESPACE" get pods -o wide
