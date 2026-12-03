#!/usr/bin/env bash
# Deploy .do/app.yaml to the existing App Platform app and wait for the result.
#
# Talks to the DigitalOcean API directly: the official deploy action predates
# request-based autoscaling and drops that field from the spec.
#
# Needs DIGITALOCEAN_ACCESS_TOKEN and JOBQ_API_KEY. Uses curl, jq and ruby (for YAML),
# all present on GitHub's runners. Prints the app's URL on the last line.
set -euo pipefail

APP_NAME="${DO_APP_NAME:-apoorv-jobq}"
API="https://api.digitalocean.com/v2"

api() {
  curl -fsS --max-time 60 -H "Authorization: Bearer $DIGITALOCEAN_ACCESS_TOKEN" \
    -H "Content-Type: application/json" "$@"
}

app_id=$(api "$API/apps?per_page=200" |
  jq -r --arg name "$APP_NAME" '[.apps[]? | select(.spec.name == $name) | .id][0] // empty')
if [ -z "$app_id" ]; then
  echo "no app named $APP_NAME" >&2
  exit 1
fi

# The spec refers to the API key as ${JOBQ_API_KEY}. App Platform encrypts it on receipt.
body=$(ruby -ryaml -rjson -e \
  'puts JSON.generate({"spec" => YAML.load(STDIN.read.gsub("${JOBQ_API_KEY}", ENV.fetch("JOBQ_API_KEY")))})' \
  <.do/app.yaml)

# A changed spec starts a deployment by itself. An unchanged one does not, and the new
# commit on the release branch still has to be built, so ask for a build explicitly.
deployment=$(api -X PUT "$API/apps/$app_id" -d "$body" |
  jq -r '.app.pending_deployment.id // .app.in_progress_deployment.id // empty')
if [ -z "$deployment" ]; then
  deployment=$(api -X POST "$API/apps/$app_id/deployments" -d '{"force_build": true}' |
    jq -r '.deployment.id')
fi
echo "deployment $deployment started" >&2

while true; do
  phase=$(api "$API/apps/$app_id/deployments/$deployment" | jq -r '.deployment.phase')
  echo "  $phase" >&2
  case "$phase" in
    ACTIVE) break ;;
    ERROR | CANCELED | SUPERSEDED)
      echo "deployment ended as $phase; App Platform keeps the previous one running" >&2
      exit 1
      ;;
  esac
  sleep 15
done

api "$API/apps/$app_id" | jq -r '.app.default_ingress'
