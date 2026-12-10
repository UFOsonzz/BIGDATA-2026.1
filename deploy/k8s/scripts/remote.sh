#!/usr/bin/env bash
# Operate the deployed stack from a workstation. Long jobs run detached inside the runner pod (nohup) so a dropped
# connection does not stop them; follow them with `remote.sh logs NAME`.
#
#   remote.sh upload               stream local data/raw + data/manifest.json to the runner PVC, then restore
#                                  (same archives and manifest hash as the local dataset; ~raw ZIP size of traffic)
#   remote.sh download             alternative: download the dataset inside the cluster (new manifest)
#   remote.sh prepare              prepare -> audit -> research -> lake-load (whole dataset; SKIP_RESEARCH=1 skips research)
#   remote.sh model DIR            install DIR/models.json + protocol.json as the online model
#   remote.sh preflight [CONFIG]   service health, worker budget, partitions, free disk
#   remote.sh suite [CONFIG] [ARGS]  benchmark suite (e.g. --only 'scale_*' --resume)
#   remote.sh gold RUN_ID          Gold tables for a verified run
#   remote.sh logs NAME            follow results/NAME.log (restore|download|prepare|suite|gold)
#   remote.sh status               pods, Flink overview, latest suite summary
#   remote.sh pipeline [CONFIG]     download (if needed) -> prepare -> audit -> research -> lake-load -> preflight -> smoke -> suite
#   remote.sh fetch [DIR]          copy results/ and artifacts/ from the runner PVC to DIR (default ./remote-results)
#   remote.sh ui                   port-forward API :8000, Grafana :3000, Prometheus :9090, Flink :8081
#   remote.sh shell                interactive shell in the runner
source "$(dirname "$0")/common.sh"
cmd="${1:-status}"; shift || true
detach() { # name, command... (written to a script in the pod, then started with nohup)
  local name="$1"; shift
  printf 'set -e\ncd /app\n%s\n' "$*" | runner sh -c "cat > /app/results/$name.sh"
  runner sh -c "nohup sh /app/results/$name.sh > /app/results/$name.log 2>&1 & echo started $name, log: results/$name.log"
}
case "$cmd" in
  upload)
    [[ -f "$ROOT/data/manifest.json" ]] || { echo "no local data/manifest.json"; exit 2; }
    tar -C "$ROOT/data" -cf - manifest.json raw | runner tar -C /app/data -xf -
    detach restore "python scripts/restore_data.py --root data" ;;
  download)
    detach download "finstream download --target-gb ${TARGET_GB:-24} --start ${START:-2025-06-01} --workers ${DOWNLOAD_WORKERS:-10}" ;;
  prepare)
    research="finstream research &&"; [[ -n "${SKIP_RESEARCH:-}" ]] && research=""
    detach prepare "finstream prepare && finstream audit && $research finstream lake-load --workers ${LAKE_WORKERS:-8}" ;;
  model)
    # Install a trained model (models.json + protocol.json from DIR) as the one the streaming job applies online.
    dir="${1:?DIR with models.json and protocol.json}"
    runner mkdir -p /app/artifacts/research
    for f in models.json protocol.json; do runner sh -c "cat > /app/artifacts/research/$f" < "$dir/$f"; done
    echo "model installed from $dir" ;;
  pipeline)
    # Everything after deployment in one detached job: acquisition -> Silver/audit/research -> verified lake-load ->
    # preflight -> smoke suite (wiring) -> full suite. Each stage prints a STAGE marker; set -e stops at a failure.
    config="${1:-configs/remote.yaml}"
    detach pipeline "
stage() { echo \"STAGE \$1 \$(date -u +%FT%TZ)\"; }
[ -f data/manifest.json ] || { stage download; finstream download --target-gb ${TARGET_GB:-24} --workers ${DOWNLOAD_WORKERS:-10}; }
stage prepare; finstream prepare
stage audit; finstream audit
stage research; finstream research
stage lake-load; finstream lake-load --workers ${LAKE_WORKERS:-8}
stage preflight; finstream preflight --config $config
stage smoke; finstream suite --config configs/smoke.yaml
stage suite; finstream suite --config $config
stage done" ;;
  preflight)
    runner finstream preflight --config "${1:-configs/remote.yaml}" ;;
  suite)
    config="${1:-configs/remote.yaml}"; shift || true
    detach suite "finstream suite --config $config $*" ;;
  gold)
    detach gold "finstream gold ${1:?RUN_ID}" ;;
  logs)
    runner tail -n 200 -f "/app/results/${1:-suite}.log" ;;
  status)
    kc -n "$NAMESPACE" get pods -o wide
    runner python -c 'import os,requests; print(requests.get(os.environ["FLINK_URL"]+"/overview",timeout=10).text)'
    runner sh -c 'ls -t /app/results/suite_*/summary.csv 2>/dev/null | head -1 | xargs -r cat' ;;
  fetch)
    out="${1:-$ROOT/remote-results}"; mkdir -p "$out"
    # Frozen input slices and oracle caches are reproducible from the dataset and are left on the volume.
    runner tar -C /app --exclude='results/slices' --exclude='*/oracle/*.parquet' --exclude='*.part' \
      -cf - results artifacts | tar -C "$out" -xf -
    echo "copied to $out" ;;
  ui)
    forwards="kubectl -n $NAMESPACE port-forward svc/finstream-api 8000:8000 & kubectl -n $NAMESPACE port-forward svc/grafana 3000:3000 &
      kubectl -n $NAMESPACE port-forward svc/prometheus 9090:9090 & kubectl -n $NAMESPACE port-forward svc/flink-jobmanager 8081:8081 & wait"
    if [[ -n "$SSH_TARGET" ]]; then
      ssh "${SSH_OPTS[@]}" -L 8000:127.0.0.1:8000 -L 3000:127.0.0.1:3000 -L 9090:127.0.0.1:9090 -L 8081:127.0.0.1:8081 "$SSH_TARGET" "$forwards"
    else
      bash -c "$forwards"
    fi ;;
  shell)
    if [[ -n "$SSH_TARGET" ]]; then ssh -t "${SSH_OPTS[@]}" "$SSH_TARGET" kubectl -n "$NAMESPACE" exec -it deploy/finstream-runner -c runner -- bash
    else kubectl -n "$NAMESPACE" exec -it deploy/finstream-runner -c runner -- bash; fi ;;
  *) sed -n '2,20p' "$0"; exit 2 ;;
esac
