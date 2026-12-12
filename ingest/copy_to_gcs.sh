#!/usr/bin/env bash
# Copy the NYC TLC trip files (yellow taxis + Uber/Lyft "fhvhv") into Cloud Storage.
#
# Where to run it: a small VM in the bucket's region. Cloud Shell also works, but its upload to
# Cloud Storage is capped at about 1.5 MB/s (about 5.5 hours for all 112 files). On Dec 10 an
# e2-standard-2 VM in us-east1 copied all 112 files (30.36 GB) in 24 minutes, about 30 MB/s:
#   gcloud compute instances create ingest-vm --zone=us-east1-b --machine-type=e2-standard-2 \
#       --image-family=debian-12 --image-project=debian-cloud --scopes=storage-rw
#   gcloud compute scp ingest/copy_to_gcs.sh ingest-vm:~/ --zone=us-east1-b
#   gcloud compute ssh ingest-vm --zone=us-east1-b \
#       --command='setsid nohup ~/copy_to_gcs.sh BUCKET > ~/ingest.log 2>&1 < /dev/null &'
#   gcloud compute ssh ingest-vm --zone=us-east1-b --command='tail ~/ingest.log'   # until "files complete"
#   gcloud compute instances delete ingest-vm --zone=us-east1-b --quiet
#
# One file at a time: the TLC's file server (CloudFront) blocks an IP that sends
# too many requests (HTTP 403, seen on Nov 16), so this never downloads two files at once.
#
# Each file streams from the TLC straight into the bucket, with nothing written to local disk.
# The object's size in the bucket is then compared with the size the TLC reports:
#   - sizes match:  the copy is complete. A rerun skips it.
#   - sizes differ, or curl/upload failed: the object is deleted and the file is tried again,
#     after a wait (TRIES tries in all). A rerun of the script redoes only what is missing.
#
# Usage:  ./copy_to_gcs.sh BUCKET [FIRST_MONTH LAST_MONTH]
#   ./copy_to_gcs.sh my-bucket                    all 112 files, 2022-01 .. 2026-08
#   ./copy_to_gcs.sh my-bucket 2025-01 2025-01    one month (2 files): a quick first test
#
# Objects land at  gs://BUCKET/raw/<service>/<service>_tripdata_<YYYY-MM>.parquet
# (the TLC's own file names, so the Spark job can read the month from the path).
#
# Optional environment overrides: TRIES, WAIT_MIN, PAUSE_SEC, and TLC_BASE (used by the local test).

set -euo pipefail

BUCKET="${1:?usage: $0 BUCKET [FIRST_MONTH LAST_MONTH]}"
FIRST="${2:-2022-01}"
LAST="${3:-2026-08}"

BASE="${TLC_BASE:-https://d37ci6vzurychx.cloudfront.net/trip-data}"
SERVICES="yellow fhvhv"
REGION="US-EAST1"
TRIES="${TRIES:-4}"           # tries per file
WAIT_MIN="${WAIT_MIN:-5}"     # minutes to wait before another try (the Nov 16 block lifted within minutes)
PAUSE_SEC="${PAUSE_SEC:-2}"   # pause between files, to stay well under the TLC's rate limit

# curl: fail on HTTP errors; retry only transient network errors (403 is handled by the wait loop);
# give up on a transfer that stays under 100 KB/s for 2 minutes.
CURL=(curl --fail --silent --show-error --location --connect-timeout 30
      --retry 3 --retry-delay 10 --speed-limit 100000 --speed-time 120)

for ym in "$FIRST" "$LAST"; do
  [[ "$ym" =~ ^20[0-9]{2}-(0[1-9]|1[0-2])$ ]] || { echo "Not a month (YYYY-MM): $ym" >&2; exit 1; }
done
[[ ! "$FIRST" > "$LAST" ]] || { echo "FIRST_MONTH $FIRST is after LAST_MONTH $LAST" >&2; exit 1; }
command -v gcloud >/dev/null && command -v curl >/dev/null || { echo "Needs gcloud and curl (Cloud Shell has both)." >&2; exit 1; }

gb() { awk -v b="${1:-0}" 'BEGIN { printf "%.2f GB (%.2f GiB)", b / 1e9, b / 2^30 }'; }
mb() { awk -v b="${1:-0}" 'BEGIN { printf "%.0f MB", b / 1e6 }'; }
rate() { awk -v b="$1" -v s="$2" 'BEGIN { if (s < 1) s = 1; printf "%.0f MB/s", b / 1e6 / s }'; }

months() {  # every YYYY-MM from FIRST to LAST
  local y m
  for y in $(seq "${FIRST%-*}" "${LAST%-*}"); do
    for m in 01 02 03 04 05 06 07 08 09 10 11 12; do
      if [[ ! "$y-$m" < "$FIRST" && ! "$y-$m" > "$LAST" ]]; then echo "$y-$m"; fi
    done
  done
}

remote_size() {  # bytes, from the TLC's response headers (one HEAD request); fails if refused
  "${CURL[@]}" --head "$1" | tr -d '\r' | awk 'tolower($1) == "content-length:" { n = $2 } END { print n }'
}

object_size() {  # bytes, or empty if the object isn't there
  gcloud storage objects describe "$1" --format='value(size)' 2>/dev/null || true
}

copy_one() {  # copy one TLC file into the bucket; returns non-zero after TRIES failed tries
  local service=$1 ym=$2
  local name="${service}_tripdata_${ym}.parquet"
  local src="$BASE/$name" dest="gs://$BUCKET/raw/$service/$name"
  local attempt want have t0

  for attempt in $(seq 1 "$TRIES"); do
    if [[ $attempt -gt 1 ]]; then
      echo "  waiting $WAIT_MIN min before try $attempt of $TRIES"
      sleep $((WAIT_MIN * 60))
    fi

    if ! want=$(remote_size "$src") || [[ ! "$want" =~ ^[0-9]+$ ]]; then
      echo "$name: the TLC refused the size request (try $attempt of $TRIES)"
      continue
    fi

    have=$(object_size "$dest")
    if [[ "$have" == "$want" ]]; then
      echo "$name: already there, $(mb "$want")"
      return 0
    fi

    echo "$name: copying $(mb "$want")$( [[ $attempt -gt 1 ]] && echo " (try $attempt of $TRIES)" )"
    t0=$SECONDS
    if "${CURL[@]}" "$src" | gcloud storage cp - "$dest" --quiet; then
      have=$(object_size "$dest")
      if [[ "$have" == "$want" ]]; then
        echo "  done in $((SECONDS - t0)) s, $(rate "$want" $((SECONDS - t0)))"
        return 0
      fi
      echo "  size mismatch: the bucket has ${have:-nothing}, the TLC reports $want bytes"
    else
      echo "  failed: download or upload error (see the message above)"
    fi
    gcloud storage rm "$dest" --quiet --no-user-output-enabled 2>/dev/null || true  # never leave a short copy behind
  done

  echo "$name: FAILED after $TRIES tries"
  return 1
}

# --- Before copying: the bucket exists, in the right project and region
project=$(gcloud config get project 2>/dev/null)
location=$(gcloud storage buckets describe "gs://$BUCKET" --format='value(location)' 2>/dev/null) || {
  echo "Bucket gs://$BUCKET not found, or no access to it, from project '$project'." >&2; exit 1; }
[[ "$location" == "$REGION" ]] || { echo "gs://$BUCKET is in $location, expected $REGION." >&2; exit 1; }

n_months=$(months | wc -l | tr -d ' ')
n_expected=$((n_months * $(wc -w <<<"$SERVICES")))
echo "Project $project | gs://$BUCKET ($location) | $FIRST .. $LAST: $n_expected files"
echo "Started $(date '+%Y-%m-%d %H:%M:%S %Z')"
echo

# --- Copy, month by month (yellow, then Uber/Lyft), so a cut-off run leaves whole months
failed=()
start=$SECONDS
for ym in $(months); do
  for service in $SERVICES; do
    copy_one "$service" "$ym" || failed+=("${service}_tripdata_${ym}.parquet")
    sleep "$PAUSE_SEC"
  done
done

# --- Check: objects and sizes per service, for the whole bucket folder
echo
echo "Finished $(date '+%Y-%m-%d %H:%M:%S %Z') after $(( (SECONDS - start) / 60 )) min"
echo "In the bucket now (whole raw/ folder, not only this run's months):"
total=0
for service in $SERVICES; do
  n=$({ gcloud storage ls "gs://$BUCKET/raw/$service/${service}_tripdata_*.parquet" 2>/dev/null || true; } | wc -l | tr -d ' ')
  bytes=$({ gcloud storage du -s "gs://$BUCKET/raw/$service/" 2>/dev/null || echo 0; } | awk '{ print $1 }')
  total=$((total + n))
  printf "  %-7s %3d objects  %14s bytes  %s\n" "$service" "$n" "$bytes" "$(gb "$bytes")"
done
echo "  total   $total objects (the full window is 112: 56 yellow + 56 fhvhv)"
echo "  measured Nov 16 for the full window: fhvhv 27.1 GB, yellow 3.3 GB"

if [[ ${#failed[@]} -gt 0 ]]; then
  echo
  echo "Not copied (${#failed[@]}): ${failed[*]}"
  echo "Rerun the same command later; it skips every file already complete."
  exit 1
fi
echo "This run: $n_expected of $n_expected files complete."
