#!/usr/bin/env bash
# Runs ON the single host (Ubuntu/Debian) as root: Docker (image builds), k3s with the static CPU manager
# (exclusive cores for Guaranteed TaskManager pods), kernel limits for many containers. Idempotent.
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
if ! command -v docker >/dev/null || ! command -v rsync >/dev/null; then
  apt-get update -q
  apt-get install -y -q docker.io rsync curl ca-certificates
fi
systemctl enable --now docker
cat > /etc/sysctl.d/90-finstream.conf <<'SYS'
fs.inotify.max_user_instances = 8192
fs.inotify.max_user_watches = 1048576
vm.max_map_count = 1048576
fs.file-max = 2097152
SYS
sysctl --system >/dev/null
if ! command -v k3s >/dev/null; then
  # Official installer (get.k3s.io). Traefik is not needed: nothing is exposed publicly.
  curl -sfL https://get.k3s.io | INSTALL_K3S_EXEC="server --disable traefik --write-kubeconfig-mode 600 \
    --kubelet-arg=cpu-manager-policy=static --kubelet-arg=kube-reserved=cpu=500m,memory=1Gi \
    --kubelet-arg=system-reserved=cpu=500m,memory=1Gi" sh -
fi
until kubectl get nodes 2>/dev/null | grep -q ' Ready'; do sleep 3; done
node=$(kubectl get nodes -o jsonpath='{.items[0].metadata.name}')
kubectl label node "$node" finstream.io/pool=flink --overwrite
# Host firewall: only SSH from outside; k3s API and services stay internal (port-forward over SSH).
if command -v ufw >/dev/null && ufw status | grep -q active; then
  ufw allow 22/tcp >/dev/null
fi
kubectl get nodes -o wide
