#!/usr/bin/env bash
# Fetch the MTA's daily ridership and traffic, the project's second data source (D-035, D-038).
#
# Source: "MTA Daily Ridership and Traffic: Beginning 2020", published by the Metropolitan
# Transportation Authority on New York State's open data portal (data.ny.gov, dataset sayj-mze2),
# https://data.ny.gov/Transportation/MTA-Daily-Ridership-and-Traffic-Beginning-2020/sayj-mze2
# One row per day per mode: date, mode, count (estimated riders, or vehicles for the road modes).
# Modes: Subway (incl. Staten Island Railway in the MTA's systemwide figure), Bus, LIRR, MNR (Metro-North),
# SIR, AAR (Access-A-Ride trips), BT (Bridges and Tunnels vehicles), and from Jan 5, 2025:
# CRZ Entries and CBD Entries (vehicles entering the congestion pricing zone).
# Daily since Mar 1, 2020; the MTA notes these next-day figures can differ slightly from its official totals.
#
# The table is small (about 19,000 rows, under 1 MB), so it is fetched whole in one request through
# the portal's API and read by DuckDB (notebooks/02_analysis.ipynb, from the bucket), joined to the
# TLC data on date. (The older "MTA Daily Ridership Data: 2020 - 2025", vxuj-8kew, stopped in Jan 2025.)
#
# Usage (from repo/ or anywhere):  ingest/fetch_mta_ridership.sh [OUT_CSV]
#   default OUT_CSV: data/mta/mta_daily_ridership.csv (git-ignored, like all data)
# Check: the rows written must equal the portal's own row count at the time of the request;
# otherwise nothing is kept and it tries again (3 tries).
#
# Then, if GCS_BUCKET is set in .env, the file is copied into the bronze layer next to the TLC files,
# gs://GCS_BUCKET/raw/mta/mta_daily_ridership.csv, and the copy's size is checked against the local
# file (D-042). The analysis notebook reads it from there, so every source sits in Cloud Storage.
set -euo pipefail
cd "$(dirname "$0")/.."

OUT="${1:-data/mta/mta_daily_ridership.csv}"
API="https://data.ny.gov/resource/sayj-mze2"
TRIES=3
CURL=(curl --fail --silent --show-error --location --connect-timeout 30 --max-time 300
      --retry 3 --retry-delay 10 -G)

env_get() { [[ -f .env ]] && sed -n "s/^$1=\"\{0,1\}\([^\"]*\)\"\{0,1\}[[:space:]]*$/\1/p" .env | head -1 || true; }

to_bronze() {   # copy the fetched file into gs://GCS_BUCKET/raw/mta/ and check its size
  local bucket dest local_size remote_size
  bucket="$(env_get GCS_BUCKET)"
  if [[ -z "$bucket" ]]; then
    echo "GCS_BUCKET not set in .env: kept the local copy only"
    return 0
  fi
  dest="gs://$bucket/raw/mta/$(basename "$OUT")"
  gcloud storage cp "$OUT" "$dest" --quiet
  local_size=$(wc -c < "$OUT" | tr -d ' ')
  remote_size=$(gcloud storage objects describe "$dest" --format='value(size)')
  if [[ "$remote_size" != "$local_size" ]]; then
    echo "copy to $dest is $remote_size bytes, the local file is $local_size bytes" >&2
    return 1
  fi
  echo "copied to $dest: $remote_size bytes = the local file"
}

mkdir -p "$(dirname "$OUT")"
for attempt in $(seq 1 "$TRIES"); do
  [[ $attempt -gt 1 ]] && { echo "  trying again in 30 s (try $attempt of $TRIES)"; sleep 30; }

  expected=$("${CURL[@]}" "$API.json" --data-urlencode '$query=SELECT count(*) AS n' \
             | sed -n 's/.*"n" *: *"\([0-9]*\)".*/\1/p')
  [[ "$expected" =~ ^[0-9]+$ ]] || { echo "the portal did not return a row count"; continue; }

  # LIMIT well above the table's size: without it the API returns only the first 1,000 rows.
  "${CURL[@]}" "$API.csv" -o "$OUT.part" \
    --data-urlencode '$query=SELECT date, mode, count ORDER BY date, mode LIMIT 1000000' || continue
  got=$(( $(wc -l < "$OUT.part") - 1 ))
  if [[ "$got" == "$expected" ]]; then
    mv "$OUT.part" "$OUT"
    echo "$OUT: $got rows = the portal's count ($expected), $(wc -c < "$OUT" | tr -d ' ') bytes"
    echo "rows per mode (first day .. last day):"
    awk -F',' 'NR > 1 { gsub(/"/, ""); d = substr($1, 1, 10); m = $2; n[m]++
                        if (!(m in lo) || d < lo[m]) lo[m] = d; if (d > hi[m]) hi[m] = d }
               END { for (m in n) printf "  %-12s %6d  %s .. %s\n", m, n[m], lo[m], hi[m] }' "$OUT" | sort
    to_bronze
    exit 0
  fi
  echo "row count mismatch: wrote $got rows, the portal reports $expected"
  rm -f "$OUT.part"
done
echo "FAILED after $TRIES tries" >&2
exit 1
