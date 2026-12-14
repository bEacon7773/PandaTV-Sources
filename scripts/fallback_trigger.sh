#!/bin/zsh
set -euo pipefail

export PATH="/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"

REPO="bEacon7773/PandaTV-Sources"
WORKFLOW="update.yml"
MAX_AGE_SECONDS=$((19 * 60 * 60))

now=$(date -u +%s)
last_success=$(gh run list \
  --repo "$REPO" \
  --workflow "$WORKFLOW" \
  --limit 20 \
  --json createdAt,conclusion,status \
  --jq '[.[] | select(.status == "completed" and .conclusion == "success")][0].createdAt // empty')

if [[ -n "$last_success" ]]; then
  last_success_ts=$(date -u -j -f "%Y-%m-%dT%H:%M:%SZ" "$last_success" +%s 2>/dev/null || true)
  if [[ -n "$last_success_ts" ]] && (( now - last_success_ts < MAX_AGE_SECONDS )); then
    echo "$(date '+%Y-%m-%d %H:%M:%S') fresh: last success $last_success"
    exit 0
  fi
fi

running=$(gh run list \
  --repo "$REPO" \
  --workflow "$WORKFLOW" \
  --limit 10 \
  --json status \
  --jq '[.[] | select(.status == "queued" or .status == "in_progress" or .status == "waiting")] | length')

if (( running > 0 )); then
  echo "$(date '+%Y-%m-%d %H:%M:%S') already running: $running"
  exit 0
fi

echo "$(date '+%Y-%m-%d %H:%M:%S') stale: last success ${last_success:-none}; triggering $WORKFLOW"
gh workflow run "$WORKFLOW" --repo "$REPO" --ref main
