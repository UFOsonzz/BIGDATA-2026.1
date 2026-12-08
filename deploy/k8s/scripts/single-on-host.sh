#!/usr/bin/env bash
# Runs ON the single host from the synced source tree: size the overlay/suite from this machine, build images into
# k3s containerd, apply manifests. Re-run after any source change.
source "$(dirname "$0")/common.sh"
cd "$ROOT"
cpus=$(nproc); mem=$(awk '/MemTotal/{printf "%.1f", $2/1048576}' /proc/meminfo); disk=$(df -BG --output=size /var/lib/rancher 2>/dev/null | tail -1 | tr -dc 0-9)
for image in "${IMAGES[@]}"; do
  docker build -q -t "$image:local" "$(image_context "$image")"
  docker save "$image:local" | k3s ctr images import - >/dev/null
done
docker run --rm -v "$ROOT:/w" -w /w finstream-app:local python deploy/k8s/scripts/size_single.py "$cpus" "$mem" "${disk:-200}"
"$(dirname "$0")/apply.sh" single
