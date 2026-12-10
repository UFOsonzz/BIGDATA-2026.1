#!/usr/bin/env bash
# apply.sh kind|gke|gke-demo|single : render the overlay, point images at the right registry, apply and wait for readiness.
source "$(dirname "$0")/common.sh"
target="${1:?kind|gke|gke-demo|single}"
rendered="$(kubectl kustomize --load-restrictor LoadRestrictionsNone "$K8S/overlays/$target")"
if [[ "$target" == gke* ]]; then
  tag="$(cat "$K8S/overlays/gke/.image-tag")"
  # sed, not ${var//}: bash pattern substitution is quadratic on the multi-MB manifest (dashboards).
  script="s#imagePullPolicy: IfNotPresent#imagePullPolicy: Always#g"
  for image in "${IMAGES[@]}"; do script+=";s#image: $image:local#image: $REGISTRY/$image:$tag#g"; done
  rendered="$(printf '%s\n' "$rendered" | sed "$script")"
fi
"$(dirname "$0")/secrets.sh"
printf '%s\n' "$rendered" | kubectl apply -f -
for sts in kafka minio clickhouse; do kubectl -n "$NAMESPACE" rollout status statefulset/$sts --timeout=15m; done
for deploy in flink-jobmanager flink-taskmanager finstream-runner prometheus grafana kafka-exporter; do
  kubectl -n "$NAMESPACE" rollout status deployment/$deploy --timeout=15m
done
kubectl -n "$NAMESPACE" get pods -o wide
