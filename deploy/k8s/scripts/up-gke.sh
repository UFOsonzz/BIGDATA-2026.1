#!/usr/bin/env bash
# Remote benchmark environment on GKE: one zonal cluster, one infra node + FLINK_NODES dedicated worker nodes.
# Images are built on Cloud Build, so the workstation only needs gcloud and kubectl.
# Auto-repair and surge upgrades are off and a maintenance exclusion blocks node/minor upgrades for
# BENCH_DAYS (default 10), so a multi-hour benchmark is never drained mid-run (new GKE clusters must use a channel).
source "$(dirname "$0")/common.sh"
[[ -n "$GCP_PROJECT" ]] || { echo "set GCP_PROJECT"; exit 2; }
gcloud config set project "$GCP_PROJECT" >/dev/null
gcloud services enable container.googleapis.com artifactregistry.googleapis.com compute.googleapis.com cloudbuild.googleapis.com

cpus() { gcloud compute machine-types describe "$1" --zone "$GCP_ZONE" --format='value(guestCpus)'; }
infra_cpus=$(cpus "$INFRA_MACHINE"); flink_cpus=$(( $(cpus "$FLINK_MACHINE") * FLINK_NODES ))
ssd_gb=$(( FLINK_DISK_GB * FLINK_NODES + 3 * 100 ))     # worker boot disks + three Kafka volumes (pd-balanced)
python3 - "$infra_cpus" "$flink_cpus" "$ssd_gb" "$INFRA_MACHINE" "$FLINK_MACHINE" "$GCP_REGION" <<'PY'
import json, subprocess, sys
infra, flink, ssd = map(int, sys.argv[1:4]); infra_m, flink_m, region = sys.argv[4:7]
def free(*args):
    return {q['metric']: q['limit'] - q['usage'] for q in json.loads(subprocess.check_output(['gcloud', 'compute', *args, '--format=json']))['quotas']}
regional, project = free('regions', 'describe', region), free('project-info', 'describe')
need = {'CPUS': infra + flink, 'SSD_TOTAL_GB': ssd}
for machine, n in ((infra_m, infra), (flink_m, flink)):
    family = machine.split('-')[0].upper() + '_CPUS'
    need[family] = need.get(family, 0) + n
rows = [(m, n, regional.get(m)) for m, n in need.items()] + [('CPUS_ALL_REGIONS', infra + flink, project.get('CPUS_ALL_REGIONS'))]
print('quota (need/free):', ', '.join(f'{m} {n}/{f}' for m, n, f in rows))
bad = [m for m, n, f in rows if f is not None and f < n]
sys.exit(f'quota too small: {bad}; lower FLINK_NODES or machine sizes, or request an increase' if bad else 0)
PY

gcloud artifacts repositories describe finstream --location "$GCP_REGION" >/dev/null 2>&1 || \
  gcloud artifacts repositories create finstream --repository-format=docker --location "$GCP_REGION"

if ! gcloud container clusters describe "$GKE_CLUSTER" --zone "$GCP_ZONE" >/dev/null 2>&1; then
  start=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  end=$(python3 -c "import datetime as d; print((d.datetime.now(d.timezone.utc)+d.timedelta(days=${BENCH_DAYS:-10})).strftime('%Y-%m-%dT%H:%M:%SZ'))")
  gcloud container clusters create "$GKE_CLUSTER" --zone "$GCP_ZONE" --release-channel stable \
    --no-enable-autorepair --max-surge-upgrade 0 --max-unavailable-upgrade 1 \
    --machine-type "$INFRA_MACHINE" --num-nodes 1 --node-labels finstream.io/pool=infra \
    --disk-type pd-standard --disk-size "$INFRA_DISK_GB" --enable-ip-alias --logging SYSTEM --monitoring SYSTEM
  gcloud container clusters update "$GKE_CLUSTER" --zone "$GCP_ZONE" \
    --add-maintenance-exclusion-name benchmark --add-maintenance-exclusion-start "$start" \
    --add-maintenance-exclusion-end "$end" --add-maintenance-exclusion-scope no_minor_or_node_upgrades
fi
if ! gcloud container node-pools describe flink --cluster "$GKE_CLUSTER" --zone "$GCP_ZONE" >/dev/null 2>&1; then
  gcloud container node-pools create flink --cluster "$GKE_CLUSTER" --zone "$GCP_ZONE" \
    --machine-type "$FLINK_MACHINE" --num-nodes "$FLINK_NODES" \
    --no-enable-autorepair --max-surge-upgrade 0 --max-unavailable-upgrade 1 \
    --disk-type pd-balanced --disk-size "$FLINK_DISK_GB" \
    --node-labels finstream.io/pool=flink --node-taints finstream.io/pool=flink:NoSchedule
fi
gcloud container clusters get-credentials "$GKE_CLUSTER" --zone "$GCP_ZONE"
[[ -n "${FINSTREAM_SKIP_BUILD:-}" && -f "$K8S/overlays/gke/.image-tag" ]] || "$(dirname "$0")/build.sh" gke
kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -
"$(dirname "$0")/apply.sh" "${GKE_OVERLAY:-gke}"   # gke-demo: smaller sizes for the live demo
