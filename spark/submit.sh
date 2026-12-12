#!/usr/bin/env bash
# Run the Spark job on a Dataproc cluster in us-east1: create the cluster, run the unit tests and the
# build, delete the cluster. Run from repo/ (or anywhere: the script moves there).
#
#   spark/submit.sh create                   create the cluster (settings: D-029)
#   spark/submit.sh test                     unit tests on hand-made data (spark/tests/), on the cluster
#   spark/submit.sh run FIRST LAST OUT       build silver + gold for months FIRST..LAST (YYYY-MM) into OUT
#   spark/submit.sh checks OUT               step 10's checks (run_checks.py): EDA profile over OUT's silver,
#                                            the yellow payment-type check over all raw yellow files, and
#                                            the Spark side of ask it twice; CSVs to OUT/checks/
#   spark/submit.sh delete                   delete the cluster
#   spark/submit.sh all FIRST LAST OUT       create -> test -> run -> delete (the cluster is deleted even
#                                            if a step fails)
#   OUT is a Cloud Storage folder, e.g. gs://BUCKET/test for a trial run, gs://BUCKET for the real one.
#
# Example (step 6, one month):  spark/submit.sh run 2025-01 2025-01 gs://who-switched-afbc-data/test
#
# Reads GCP_PROJECT, GCP_REGION and GCS_BUCKET from .env (and nothing else from it).
# Optional overrides: CLUSTER (ws-spark), MACHINE (n2-standard-4), WORKERS (2), IMAGE (2.2-debian12),
# DISK_GB (80 per node: 3 x 80 GB pd-balanced fits the 250 GB of SSD quota the free trial allows).
#
# Cost: 3 x n2-standard-4 is about $0.75/hour. The cluster deletes itself after 30 idle minutes and
# after 4 hours at most, as a safety net; delete it yourself when done.
# The nodes get internal IP addresses only (not reachable from the internet). They reach Cloud
# Storage through Private Google Access on the region's default subnet, which `create` turns on if
# it is off (a free network setting).
set -euo pipefail
cd "$(dirname "$0")/.."

env_get() { sed -n "s/^$1=\"\{0,1\}\([^\"]*\)\"\{0,1\}[[:space:]]*$/\1/p" .env | head -1; }
PROJECT="$(env_get GCP_PROJECT)"
REGION="$(env_get GCP_REGION)"
BUCKET="$(env_get GCS_BUCKET)"
[[ -n "$PROJECT" && -n "$REGION" && -n "$BUCKET" ]] || { echo "Set GCP_PROJECT, GCP_REGION, GCS_BUCKET in .env" >&2; exit 1; }

CLUSTER="${CLUSTER:-ws-spark}"
MACHINE="${MACHINE:-n2-standard-4}"
WORKERS="${WORKERS:-2}"
IMAGE="${IMAGE:-2.2-debian12}"
DISK_GB="${DISK_GB:-80}"
G=(--project="$PROJECT" --region="$REGION")

sync_code() {   # the job reads its SQL files from Cloud Storage
  gcloud storage rsync spark/sql "gs://$BUCKET/code/sql" --delete-unmatched-destination-objects --quiet
}

create() {
  if [[ "$(gcloud compute networks subnets describe default "${G[@]}" --format='value(privateIpGoogleAccess)')" != "True" ]]; then
    echo "Turning on Private Google Access on the default subnet in $REGION (free; lets nodes without public IPs reach Cloud Storage)"
    gcloud compute networks subnets update default "${G[@]}" --enable-private-ip-google-access
  fi
  gcloud dataproc clusters create "$CLUSTER" "${G[@]}" \
    --image-version="$IMAGE" \
    --master-machine-type="$MACHINE" --worker-machine-type="$MACHINE" --num-workers="$WORKERS" \
    --master-boot-disk-type=pd-balanced --master-boot-disk-size="${DISK_GB}GB" \
    --worker-boot-disk-type=pd-balanced --worker-boot-disk-size="${DISK_GB}GB" \
    --no-address \
    --bucket="$BUCKET" --temp-bucket="$BUCKET" \
    --delete-max-idle=30m --delete-max-age=4h \
    --enable-component-gateway
}

test_job() {
  sync_code
  gcloud dataproc jobs submit pyspark spark/tests/test_build_tables.py "${G[@]}" --cluster="$CLUSTER" \
    --py-files=spark/build_tables.py \
    -- --sql "gs://$BUCKET/code/sql" --ref "gs://$BUCKET/ref"
  gcloud dataproc jobs submit pyspark spark/tests/test_run_checks.py "${G[@]}" --cluster="$CLUSTER" \
    --py-files=spark/build_tables.py,spark/run_checks.py \
    -- --sql "gs://$BUCKET/code/sql" --ref "gs://$BUCKET/ref"
}

run_job() {
  local first="$1" last="$2" out="$3"
  [[ "$out" == gs://* ]] || { echo "OUT must be a gs:// folder, got: $out" >&2; exit 1; }
  sync_code
  gcloud dataproc jobs submit pyspark spark/build_tables.py "${G[@]}" --cluster="$CLUSTER" \
    -- --raw "gs://$BUCKET/raw" --ref "gs://$BUCKET/ref" --sql "gs://$BUCKET/code/sql" \
       --out "$out" --first "$first" --last "$last"
}

checks_job() {
  local out="$1"
  [[ "$out" == gs://* ]] || { echo "OUT must be a gs:// folder, got: $out" >&2; exit 1; }
  sync_code
  gcloud dataproc jobs submit pyspark spark/run_checks.py "${G[@]}" --cluster="$CLUSTER" \
    --py-files=spark/build_tables.py \
    -- --raw "gs://$BUCKET/raw" --ref "gs://$BUCKET/ref" --sql "gs://$BUCKET/code/sql" \
       --out "$out" --first 2022-01 --last 2026-08
}

delete() {
  gcloud dataproc clusters delete "$CLUSTER" "${G[@]}" --quiet
}

case "${1:-}" in
  create) create ;;
  test)   test_job ;;
  run)    [[ $# -eq 4 ]] || { echo "usage: $0 run FIRST LAST OUT" >&2; exit 1; }; run_job "$2" "$3" "$4" ;;
  checks) [[ $# -eq 2 ]] || { echo "usage: $0 checks OUT" >&2; exit 1; }; checks_job "$2" ;;
  delete) delete ;;
  all)    [[ $# -eq 4 ]] || { echo "usage: $0 all FIRST LAST OUT" >&2; exit 1; }
          create
          trap 'echo "Deleting cluster $CLUSTER"; delete' EXIT
          test_job
          run_job "$2" "$3" "$4" ;;
  *)      sed -n '2,16p' "$0" >&2; exit 1 ;;
esac
