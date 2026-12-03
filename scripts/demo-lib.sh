# Shell helpers for the demo in docs/WALKTHROUGH.md. Needs curl and jq.
#
#   source scripts/demo-lib.sh        # local stack: http://localhost:8080, key dev-key
#
# For the deployed app, first:
#   export JOBQ_URL=https://<app>.ondigitalocean.app JOBQ_API_KEY=<key>

JOBQ_URL="${JOBQ_URL:-http://localhost:8080}"
JOBQ_API_KEY="${JOBQ_API_KEY:-dev-key}"

# call METHOD PATH [JSON_BODY] [EXTRA_HEADER]: prints the response body.
call() {
  local args=(-sS -X "$1" "$JOBQ_URL$2" -H "X-API-Key: $JOBQ_API_KEY" -H "Content-Type: application/json")
  if [ -n "${3:-}" ]; then args+=(-d "$3"); fi
  if [ -n "${4:-}" ]; then args+=(-H "$4"); fi
  curl "${args[@]}"
}

# code METHOD PATH [JSON_BODY]: prints only the HTTP status.
code() {
  local args=(-s -o /dev/null -w '%{http_code}\n' -X "$1" "$JOBQ_URL$2" -H "X-API-Key: $JOBQ_API_KEY" -H "Content-Type: application/json")
  if [ -n "${3:-}" ]; then args+=(-d "$3"); fi
  curl "${args[@]}"
}

# submit JSON_BODY [IDEMPOTENCY_KEY]: prints the new job's id.
submit() {
  call POST /v1/jobs "$1" "${2:+Idempotency-Key: $2}" | jq -r .id
}

# show JOB_ID: one line with the fields that matter. `accepted` is the job's created_at:
# the moment the API committed it, just before answering 202.
show() {
  call GET "/v1/jobs/$1" |
    jq -c '{type, status, attempt, accepted: .created_at, result, last_error}'
}

# depth: the queue at a glance.
depth() {
  call GET /v1/queue/depth | jq -c .
}
