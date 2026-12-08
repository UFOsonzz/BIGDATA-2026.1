#!/usr/bin/env bash
# Deploy on one remote VPS over SSH:  FINSTREAM_SSH=root@HOST [FINSTREAM_SSH_KEY=~/.ssh/key] up-single.sh
# 1) Docker + k3s on the host, 2) rsync this source tree (no data, results, secrets), 3) build + apply there.
source "$(dirname "$0")/common.sh"
[[ -n "$SSH_TARGET" ]] || { echo "set FINSTREAM_SSH=root@HOST"; exit 2; }
on_host 'bash -s' < "$(dirname "$0")/host-setup.sh"
on_host "mkdir -p $REMOTE_ROOT"
rsync -az --delete -e "ssh ${SSH_OPTS[*]}" \
  --exclude .git --exclude .venv --exclude .tools --exclude data --exclude results --exclude artifacts --exclude doc \
  --exclude remote-results --exclude streaming/target --exclude '__pycache__' --exclude .pytest_cache --exclude .ruff_cache \
  --exclude .DS_Store --exclude .env --exclude deploy/k8s/overlays/single/sizes.yaml --exclude configs/single.yaml \
  "$ROOT/" "$SSH_TARGET:$REMOTE_ROOT/"
on_host "cd $REMOTE_ROOT && deploy/k8s/scripts/single-on-host.sh"
