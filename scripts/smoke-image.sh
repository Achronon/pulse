#!/usr/bin/env bash
# Starts a built server image and proves the main journey: a check-in is accepted,
# and what the late and failed alerts read appears on /metrics.
#
#   scripts/smoke-image.sh IMAGE [REVISION]
#
# With REVISION, the server must also report that commit.
set -euo pipefail
image=${1:?usage: scripts/smoke-image.sh IMAGE [REVISION]}
revision=${2:-}

# Same limits as production: non-root user, only /data is writable.
id=$(docker run --detach --read-only --tmpfs /data --publish 127.0.0.1::8080 \
  --env PULSE_TOKENS=smoke:smoke-token "$image")
finish() {
  status=$?
  [ "$status" -eq 0 ] || docker logs "$id" >&2 || true
  docker rm --force "$id" >/dev/null
  exit "$status"
}
trap finish EXIT

url="http://$(docker port "$id" 8080/tcp | head -n 1)"
# -f makes curl fail on an HTTP error, and set -e then stops the script.
curl -fsS --max-time 5 --retry 20 --retry-delay 1 --retry-all-errors "$url/healthz"
curl -fsS --max-time 5 "$url/readyz"

checkin() { # token, JSON body; prints the HTTP status
  curl -sS --max-time 5 --output /dev/null --write-out '%{http_code}' \
    -H "Authorization: Bearer $1" -H 'content-type: application/json' \
    -d "$2" "$url/v1/checkin/smoke-job"
}
expect() { # want, got, what
  [ "$1" = "$2" ] || { echo "smoke: $3: want '$1', got '$2'" >&2; exit 1; }
}

expect 401 "$(checkin wrong-token '{"status":"ok"}')" "check-in with a wrong token"
expect 204 "$(checkin smoke-token '{"status":"ok","interval_seconds":60,"grace_seconds":5}')" "ok check-in"
expect 204 "$(checkin smoke-token '{"status":"fail","interval_seconds":60}')" "fail check-in"

metrics=$(curl -fsS --max-time 5 "$url/metrics")
for line in \
  "pulse_build_info{revision=\"$revision" \
  'pulse_last_successful_sweep_timestamp_seconds 1' \
  'pulse_store_unreadable_rows 0' \
  'pulse_monitor_failing{monitor="smoke-job",project="smoke"} ' \
  'pulse_checkins_total{outcome="unauthorized"} 1' \
  'pulse_monitor_info{monitor="smoke-job",project="smoke",severity="warning"} 1' \
  'pulse_grace_seconds{monitor="smoke-job",project="smoke"} 5' \
  'pulse_next_expected_timestamp_seconds{monitor="smoke-job",project="smoke"} ' \
  'pulse_runs_total{monitor="smoke-job",project="smoke",status="ok"} 1' \
  'pulse_runs_total{monitor="smoke-job",project="smoke",status="fail"} 1'; do
  case "$metrics" in
    *"$line"*) ;;
    *) echo "smoke: /metrics has no line starting with: $line" >&2; exit 1 ;;
  esac
done
echo "smoke: $image started, took check-ins and reports them on /metrics"
