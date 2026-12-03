#!/usr/bin/env bash
# A demo of the job queue, one scenario per step. Needs curl and jq.
#
#   scripts/demo.sh            # every step, against the local stack (make up)
#   scripts/demo.sh 3          # only step 3
#   scripts/demo.sh 6 7 8      # several steps
#   PAUSE=0 scripts/demo.sh    # do not wait for Enter between steps
#
# For the deployed app, first:
#   export JOBQ_URL=https://<app>.ondigitalocean.app JOBQ_API_KEY=<key>
#
# Steps:
#    1 one job and its status            7 a job that fails twice, then succeeds
#    2 fifty jobs and their statuses     8 the same submission sent twice
#    3 a delayed job                     9 priority: submitted last, finished first
#    4 5000 jobs and the queue depth    10 pause, drain and resume
#    5 the dead-letter store            11 metrics
#    6 cancelling a job                 12 a worker killed mid-job (local stack only)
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

# accepted_span FILE_OF_RESPONSES: when the first and the last job of a batch were accepted.
accepted_span() {
  jq -rs 'map(.created_at // empty) | sort | if length == 0 then empty
    else "first accepted: \(first)   last accepted: \(last)" end' "$1"
}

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
  responses=$(mktemp)
  run 'POST /v1/jobs {"type":"sleep","payload":{"seconds":1}}   x 50'
  submit_many 50 '{"type":"sleep","payload":{"seconds":1}}' >"$responses"
  jq -r '.id' "$responses" >"$ids"
  echo "accepted: $(wc -l <"$ids" | tr -d ' ') jobs"
  accepted_span "$responses"
  rm -f "$responses"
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
  responses=$(mktemp)
  started=$(date +%s)
  submit_many 5000 '{"type":"sleep","payload":{"seconds":0.1}}' >"$responses"
  echo "submitted in $(($(date +%s) - started)) s"
  jq -r 'if .id then "accepted (202)" else "refused: \(.detail)" end' "$responses" | sort | uniq -c
  accepted_span "$responses"
  rm -f "$responses"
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

# post PATH: POST without a body. Prints the response body, then the HTTP status.
post() {
  curl -sS -X POST "$JOBQ_URL$1" -H "X-API-Key: $JOBQ_API_KEY" -w '\n%{http_code}\n'
}

# cancel JOB_ID: prints the HTTP status, then the job's status or the reason for refusing.
cancel() {
  run "POST /v1/jobs/$1/cancel"
  post "/v1/jobs/$1/cancel" | jq -rs '"HTTP \(.[1]): \(.[0] | .detail // "status \(.status)")"'
}

# wait_for_status JOB_ID STATUS [SECONDS]: poll until the job reaches the status.
wait_for_status() {
  for _ in $(seq $((${3:-20} * 2))); do
    if [ "$(call GET "/v1/jobs/$1" | jq -r .status)" = "$2" ]; then return 0; fi
    sleep 0.5
  done
  return 1
}

cancel_job() {
  step "6. Cancel a job"
  echo "a job that has not started yet (due in an hour) can be cancelled:"
  at=$(date -u -v+1H +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d '+1 hour' +%Y-%m-%dT%H:%M:%SZ)
  run "POST /v1/jobs {\"type\":\"echo\",\"run_at\":\"$at\"}"
  id=$(submit "{\"type\":\"echo\",\"run_at\":\"$at\"}")
  show "$id"
  cancel "$id"
  show "$id"
  echo "cancelling it again is harmless:"
  cancel "$id"

  echo "a job that is already running cannot be cancelled:"
  run 'POST /v1/jobs {"type":"sleep","payload":{"seconds":8}}'
  id=$(submit '{"type":"sleep","payload":{"seconds":8}}')
  wait_for_status "$id" running
  show "$id"
  cancel "$id"
  echo "it carries on and finishes:"
  wait_for_status "$id" succeeded
  show "$id"
}

retries() {
  step "7. A job that fails twice, then succeeds on the third attempt"
  run 'POST /v1/jobs {"type":"flaky","payload":{"fail_times":2},"max_retries":3,"backoff":{"base_seconds":2,"jitter":false}}'
  id=$(submit '{"type":"flaky","payload":{"fail_times":2},"max_retries":3,"backoff":{"base_seconds":2,"jitter":false}}')
  echo "backoff without jitter: 2 s after the first failure, 4 s after the second"
  for _ in 1 2 3 4 5; do
    sleep 2
    run "GET /v1/jobs/$id"
    show "$id"
    if [ "$(call GET "/v1/jobs/$id" | jq -r .status)" = succeeded ]; then break; fi
  done
  echo '("failed" means the last attempt failed and a retry is scheduled)'
}

duplicate_submit() {
  step "8. The same submission sent twice creates one job"
  key="demo-$(date +%s)-$RANDOM"
  body='{"type":"echo","payload":{"order":"A-1001"}}'
  for n in first second; do
    run "POST /v1/jobs $body   with header Idempotency-Key: $key   ($n time)"
    curl -sS -D - -o /tmp/jobq_demo_body -X POST "$JOBQ_URL/v1/jobs" -H "X-API-Key: $JOBQ_API_KEY" \
      -H "Content-Type: application/json" -H "Idempotency-Key: $key" -d "$body" |
      grep -i -E '^(HTTP|idempotent-replayed)' | tr -d '\r'
    jq -r '"job id: \(.id)   accepted: \(.created_at)"' /tmp/jobq_demo_body
  done
  echo "same id and accepted time both times: a client that retries a timed-out request does not run the work twice"
}

priority() {
  step "9. Priority: submitted last, finished first"
  ids=$(mktemp)
  run 'POST /v1/jobs {"type":"sleep","payload":{"seconds":1},"priority":1}   x 150'
  submit_many 150 '{"type":"sleep","payload":{"seconds":1},"priority":1}' | jq -r '.id' >"$ids"
  run 'POST /v1/jobs {"type":"echo","payload":{"vip":true},"priority":9}'
  vip=$(submit '{"type":"echo","payload":{"vip":true},"priority":9}')
  wait_for_status "$vip" succeeded
  echo "the priority 9 job, submitted after all the others:"
  show "$vip"
  echo "the 150 priority 1 jobs at that moment:"
  statuses "$ids" | count_by_status
  rm -f "$ids"
}

pause_drain_resume() {
  step "10. Pause, drain and resume"
  run "POST /v1/queue/pause"
  post /v1/queue/pause | head -1
  run 'POST /v1/jobs {"type":"echo","payload":{"batch":"bad"}}   x 5'
  ids=$(mktemp)
  submit_many 5 '{"type":"echo","payload":{"batch":"bad"}}' | jq -r '.id' >"$ids"
  sleep 3
  echo "submissions are still accepted while paused, but nothing starts:"
  statuses "$ids" | count_by_status
  run "GET /v1/queue/depth"
  depth
  run "POST /v1/queue/drain?type=echo   (cancel everything of that type that has not started)"
  post '/v1/queue/drain?type=echo' | head -1
  statuses "$ids" | count_by_status
  run "POST /v1/queue/resume"
  post /v1/queue/resume | head -1
  rm -f "$ids"
}

metrics() {
  step "11. Metrics"
  run "GET /metrics   (Prometheus text; the same figures as JSON at /v1/queue/stats)"
  call GET /metrics | grep -E '^jobq_(queue_jobs|queue_oldest|workers|worker_slots|worker_utilization|job_latency_seconds|attempts|dead_letter_ratio|stale_settles)'
}

worker_crash() {
  step "12. Kill the workers mid-job"
  case "$JOBQ_URL" in
    http://localhost* | http://127.0.0.1*) ;;
    *)
      echo "skipped: this step kills Docker containers, so it only runs against the local stack"
      return 0
      ;;
  esac
  run 'POST /v1/jobs {"type":"sleep","payload":{"seconds":4},"timeout_seconds":5}'
  id=$(submit '{"type":"sleep","payload":{"seconds":4},"timeout_seconds":5}')
  wait_for_status "$id" running
  show "$id"
  run "docker compose kill worker   (SIGKILL: no chance to hand the job back)"
  docker compose kill worker >/dev/null 2>&1
  sleep 2
  echo "the job still says running: nobody knows its worker is gone"
  show "$id"
  run "docker compose start worker"
  docker compose start worker >/dev/null 2>&1
  echo "its lease (timeout 5 s + grace 15 s) has to run out before anyone may take it over..."
  wait_for_status "$id" succeeded 60
  show "$id"
  run "GET /metrics   (the lost attempt is counted)"
  sleep 5
  call GET /metrics | grep -E '^jobq_attempts\{outcome="lease_expired"\}' || true
}

STEPS=(one_job fifty_jobs delayed_job five_thousand_jobs dead_letters cancel_job retries
  duplicate_submit priority pause_drain_resume metrics worker_crash)

echo "target: $JOBQ_URL"
if [ $# -eq 0 ]; then set -- $(seq ${#STEPS[@]}); fi
for n in "$@"; do
  if ! [[ "$n" =~ ^[0-9]+$ ]] || [ "$n" -lt 1 ] || [ "$n" -gt ${#STEPS[@]} ]; then
    echo "usage: scripts/demo.sh [step ...]   steps are 1 to ${#STEPS[@]}" >&2
    exit 2
  fi
done
last="${*: -1}"
for n in "$@"; do
  "${STEPS[$((n - 1))]}"
  if [ "$n" != "$last" ]; then pause; fi
done
