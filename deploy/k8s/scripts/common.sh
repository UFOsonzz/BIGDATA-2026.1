# Shared settings for the deploy scripts. Override any of them in the environment.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
K8S="$ROOT/deploy/k8s"
NAMESPACE="${FINSTREAM_NAMESPACE:-finstream}"
TAG="${FINSTREAM_TAG:-$(git -C "$ROOT" rev-parse --short HEAD 2>/dev/null || echo dev)-$(date +%Y%m%d%H%M)}"
KIND_CLUSTER="${KIND_CLUSTER:-finstream}"
# GKE
GCP_PROJECT="${GCP_PROJECT:-$(command -v gcloud >/dev/null && gcloud config get-value project 2>/dev/null || true)}"
GCP_REGION="${GCP_REGION:-asia-southeast1}"
GCP_ZONE="${GCP_ZONE:-${GCP_REGION}-b}"
GKE_CLUSTER="${GKE_CLUSTER:-finstream}"
REGISTRY="${REGISTRY:-${GCP_REGION}-docker.pkg.dev/${GCP_PROJECT}/finstream}"
# One infra node (Kafka, MinIO, ClickHouse, JobManager, runner, monitoring) + FLINK_NODES worker nodes.
INFRA_MACHINE="${INFRA_MACHINE:-n2-highmem-16}"; INFRA_DISK_GB="${INFRA_DISK_GB:-100}"
FLINK_MACHINE="${FLINK_MACHINE:-e2-standard-4}"; FLINK_NODES="${FLINK_NODES:-4}"; FLINK_DISK_GB="${FLINK_DISK_GB:-48}"
IMAGES=(finstream-app finstream-flink finstream-minio)

image_context() {
  case "$1" in
    finstream-app) echo "$ROOT" ;;
    finstream-flink) echo "$ROOT/streaming" ;;
    finstream-minio) echo "$ROOT/deploy/minio" ;;
  esac
}

# Remote single host: FINSTREAM_SSH=root@HOST (optional FINSTREAM_SSH_KEY) runs kubectl on the host over SSH.
SSH_TARGET="${FINSTREAM_SSH:-}"
SSH_OPTS=(-o ServerAliveInterval=30 -o ServerAliveCountMax=10 -o StrictHostKeyChecking=accept-new)
[[ -n "${FINSTREAM_SSH_KEY:-}" ]] && SSH_OPTS+=(-i "$FINSTREAM_SSH_KEY")
REMOTE_ROOT="${FINSTREAM_REMOTE_ROOT:-/opt/finstream}"
on_host() { ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "$@"; }
kc() {
  if [[ -n "$SSH_TARGET" ]]; then on_host "kubectl $(printf '%q ' "$@")"; else kubectl "$@"; fi
}
runner() { kc -n "$NAMESPACE" exec -i deploy/finstream-runner -c runner -- "$@"; }
