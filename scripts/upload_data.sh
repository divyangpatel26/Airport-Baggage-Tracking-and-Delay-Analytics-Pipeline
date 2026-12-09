#!/usr/bin/env bash
set -euo pipefail
: "${BUCKET:?Export your S3 bucket name}"
DAY="${1:?Usage: scripts/upload_data.sh YYYY-MM-DD}"
ROOT="${DATA_DIR:-generated_data}"
[[ "$DAY" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || exit 2
for kind in flights baggage scan_events; do
  test -d "$ROOT/$kind/ingest_date=$DAY"
done
# AWS CLI uses the current profile/SSO session; no credentials in source.
aws s3 sync "$ROOT/airports/" "s3://$BUCKET/landing/airports/" --no-progress
for kind in flights baggage scan_events; do
  aws s3 sync "$ROOT/$kind/ingest_date=$DAY/" "s3://$BUCKET/landing/$kind/ingest_date=$DAY/" --no-progress
done
# Only launch the pipeline after successful completion (no marker file is created).
printf 'Uploaded closed batch %s\n' "$DAY"
