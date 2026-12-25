#!/usr/bin/env bash
# Runs the CI gates. Each job in .github/workflows/ci.yml calls this script, so a
# local pass and a CI pass mean the same thing.
#
#   scripts/check.sh              every gate
#   scripts/check.sh server nest  only the named gates (server, image, go, python, nest)
#
# The image gate needs Docker.
set -euo pipefail
cd "$(dirname "$0")/.."
root=$PWD

# Lowest accepted statement coverage, in percent. Raise a floor when coverage goes
# up. Lowering one needs a reason in the PR.
server_floor=78
go_floor=80
python_floor=91
nest_floor=92

logs=$(mktemp -d)
trap 'rm -rf "$logs"' EXIT

# Every test that scripts/critical-tests.txt lists for this gate must have run and
# passed. A renamed, deleted or skipped test fails the gate.
critical() {
  local gate=$1 log=$2 action name pattern missing=0
  while IFS='|' read -r g action name; do
    [ "$g" = "$gate" ] || continue
    case "$gate" in
      server | go) pattern="--- PASS: $name (" ;;
      python) pattern="::$name PASSED" ;;
      nest) pattern="> $name" ;;
    esac
    if ! grep -F -- "$pattern" "$log" | grep -v '↓' >/dev/null; then
      echo "critical action '$action' has no passing test: $name" >&2
      missing=1
    fi
  done <"$root/scripts/critical-tests.txt"
  return "$missing"
}

go_module() {
  local gate=$1 floor=$2 log="$logs/$1.log" total
  go vet ./...
  if ! go test -race -v -coverprofile="$logs/$gate.cov" ./... >"$log" 2>&1; then
    cat "$log"
    return 1
  fi
  grep -E '^ok' "$log"
  if grep -E -- '--- SKIP' "$log"; then
    echo "skipped tests do not count as passed" >&2
    return 1
  fi
  critical "$gate" "$log"
  total=$(go tool cover -func="$logs/$gate.cov" | awk '/^total:/ { sub("%", "", $NF); print $NF }')
  echo "coverage $total%, floor $floor%"
  awk -v total="$total" -v floor="$floor" 'BEGIN { exit !(total + 0 >= floor + 0) }' || {
    echo "coverage is below the floor" >&2
    return 1
  }
}

server() (
  cd server
  go_module server "$server_floor"
)

image() (
  docker build --quiet --build-arg REVISION=check --tag pulse:check server
  scripts/smoke-image.sh pulse:check check
)

go_client() (
  cd clients/go
  go_module go "$go_floor"
)

python_client() (
  cd clients/python
  python3 -m venv .venv
  .venv/bin/python -m pip install --quiet --upgrade pip
  .venv/bin/python -m pip install --quiet -e '.[dev]'
  .venv/bin/python -m pytest -v --cov=pulse --cov-fail-under="$python_floor" | tee "$logs/python.log"
  critical python "$logs/python.log"
)

nest_client() (
  cd clients/nest
  npm ci
  npm run build
  NO_COLOR=1 npm test -- --reporter=verbose --coverage.enabled --coverage.include='src/**' \
    --coverage.reporter=text --coverage.thresholds.statements="$nest_floor" | tee "$logs/nest.log"
  critical nest "$logs/nest.log"
)

[ $# -gt 0 ] || set -- server image go python nest
for gate in "$@"; do
  echo "==> $gate"
  case "$gate" in
    server) server ;;
    image) image ;;
    go) go_client ;;
    python) python_client ;;
    nest) nest_client ;;
    *) echo "unknown gate: $gate (want server, image, go, python or nest)" >&2; exit 2 ;;
  esac
done
echo "All gates passed: $*"
