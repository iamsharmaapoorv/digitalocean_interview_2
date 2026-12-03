#!/usr/bin/env bash
# A five-step demo of the job queue. Needs curl and jq.
#
#   scripts/demo.sh            # all steps, against the local stack (make up)
#   scripts/demo.sh 3          # only step 3
#   PAUSE=0 scripts/demo.sh    # do not wait for Enter between steps
#
# For the deployed app, first:
#   export JOBQ_URL=https://<app>.ondigitalocean.app JOBQ_API_KEY=<key>
#
# Steps: 1 one job and its status, 2 fifty jobs and their statuses, 3 a delayed job,
#        4 five thousand jobs and the queue depth, 5 the dead-letter store.
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/demo-lib.sh
export JOBQ_URL JOBQ_API_KEY

step() { printf '\n\033[1m== %s ==\033[0m\n' "$*"; }
run() { printf '\033[2m$ %s\033[0m\n' "$*"; }
pause() {
  if [ -t 0 ] && [ "${PAUSE:-1}" != 0 ]; then read -r -p "(Enter to continue) " _; fi
}

# submit_many COUNT JSON_BODY: submit in parallel. Prints each response body.
submit_many() {
  seq "$1" | BODY="$2" xargs -P 32 -I{} sh -c 'curl -sS -X POST "$JOBQ_URL/v1/jobs" \
    -H "X-API-Key: $JOBQ_API_KEY" -H "Content-Type: application/json" -d "$BODY" -w "\n"'
}

# statuses FILE_OF_IDS: fetch every job in parallel. Prints each response body.
statuses() {
  xargs -P 16 -I{} curl -sS "$JOBQ_URL/v1/jobs/{}" -H "X-API-Key: $JOBQ_API_KEY" -w '\n' <"$1"
}

count_by_status() { jq -r '.status' | sort | uniq -c; }

one_job() {
  step "1. Submit one job, then fetch its status"
  run 'POST /v1/jobs {"type":"echo","payload":{"message":"Hello from DigitalOcean"}}'
  id=$(submit '{"type":"echo","payload":{"message":"Hello from DigitalOcean"}}')
  echo "202 Accepted, job id: $id"
  run "GET /v1/jobs/$id"
  show "$id"
  sleep 2
  run "GET /v1/jobs/$id   (two seconds later)"
  show "$id"
}

fifty_jobs() {
  step "2. Submit 50 jobs, then fetch the status of each"
  ids=$(mktemp)
  run 'POST /v1/jobs {"type":"sleep","payload":{"seconds":1}}   x 50'
  submit_many 50 '{"type":"sleep","payload":{"seconds":1}}' | jq -r '.id' >"$ids"
  echo "accepted: $(wc -l <"$ids" | tr -d ' ') jobs"
  for wait in 0 3 4 4; do
    sleep "$wait"
    run "GET /v1/jobs/{id}   x 50"
    statuses "$ids" | count_by_status
    if ! statuses "$ids" | jq -e 'select(.status != "succeeded")' >/dev/null; then break; fi
  done
  echo "the first five:"
  head -5 "$ids" | while read -r id; do show "$id"; done
  rm -f "$ids"
}

delayed_job() {
  step "3. Submit a delayed job, then fetch its status"
  # BSD date (macOS) first, GNU date second.
  at=$(date -u -v+8S +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d '+8 seconds' +%Y-%m-%dT%H:%M:%SZ)
  run "POST /v1/jobs {\"type\":\"echo\",\"payload\":{\"message\":\"later\"},\"run_at\":\"$at\"}"
  id=$(submit "{\"type\":\"echo\",\"payload\":{\"message\":\"later\"},\"run_at\":\"$at\"}")
  echo "now: $(date -u +%H:%M:%SZ)   due: ${at#*T}"
  run "GET /v1/jobs/$id"
  show "$id"
  echo "waiting 10 seconds..."
  sleep 10
  run "GET /v1/jobs/$id"
  show "$id"
}

five_thousand_jobs() {
  step "4. Submit 5000 jobs, then fetch the queue depth"
  run 'POST /v1/jobs {"type":"sleep","payload":{"seconds":0.1}}   x 5000'
  started=$(date +%s)
  submit_many 5000 '{"type":"sleep","payload":{"seconds":0.1}}' |
    jq -r 'if .id then "accepted (202)" else "refused: \(.detail)" end' | sort | uniq -c
  echo "submitted in $(($(date +%s) - started)) s"
  run "GET /v1/queue/depth   (every 3 s until the queue is empty)"
  for _ in $(seq 60); do
    now=$(call GET /v1/queue/depth)
    jq -c '{ready, scheduled, running, oldest_ready_age_seconds}' <<<"$now"
    if [ "$(jq '.ready + .running' <<<"$now")" = 0 ]; then break; fi
    sleep 3
  done
  run "GET /v1/queue/stats"
  call GET /v1/queue/stats |
    jq -c '{workers: .workers.count, slots: .workers.slots, latency_seconds, jobs_succeeded}'
}

dead_letters() {
  step "5. Fetch the dead-letter store"
  echo "first, two jobs that end up there: one fails for good, one times out twice"
  run 'POST /v1/jobs {"type":"fail","payload":{"permanent":true}}'
  submit '{"type":"fail","payload":{"permanent":true}}' >/dev/null
  run 'POST /v1/jobs {"type":"sleep","payload":{"seconds":10},"timeout_seconds":1,"max_retries":1,"backoff":{"base_seconds":0.5}}'
  submit '{"type":"sleep","payload":{"seconds":10},"timeout_seconds":1,"max_retries":1,"backoff":{"base_seconds":0.5}}' >/dev/null
  sleep 5
  run "GET /v1/dead-letters?limit=5"
  call GET '/v1/dead-letters?limit=5' |
    jq -c '.items[] | {job: .job.id, type: .job.type, reason, attempts, error}'
  run "GET /v1/queue/depth"
  call GET /v1/queue/depth | jq -c '{dead_lettered}'
  echo "to run one again, paste this with a job id from the list above:"
  echo "  curl -X POST $JOBQ_URL/v1/dead-letters/<job id>/requeue -H 'X-API-Key: $JOBQ_API_KEY'"
}

echo "target: $JOBQ_URL"
case "${1:-all}" in
  1) one_job ;;
  2) fifty_jobs ;;
  3) delayed_job ;;
  4) five_thousand_jobs ;;
  5) dead_letters ;;
  all)
    one_job && pause
    fifty_jobs && pause
    delayed_job && pause
    five_thousand_jobs && pause
    dead_letters
    ;;
  *)
    echo "usage: scripts/demo.sh [1|2|3|4|5]" >&2
    exit 2
    ;;
esac
