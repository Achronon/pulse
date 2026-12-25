#!/usr/bin/env bash
# Runs the CI gates. Each job in .github/workflows/ci.yml calls this script, so a
# local pass and a CI pass mean the same thing.
#
#   scripts/check.sh              every gate
#   scripts/check.sh server nest  only the named gates (server, go, python, nest)
set -euo pipefail
cd "$(dirname "$0")/.."

server() (
  cd server
  go vet ./...
  go test -race ./...
)

go_client() (
  cd clients/go
  go vet ./...
  go test -race ./...
)

python_client() (
  cd clients/python
  python3 -m venv .venv
  .venv/bin/python -m pip install --quiet --upgrade pip
  .venv/bin/python -m pip install --quiet -e '.[dev]'
  .venv/bin/python -m pytest
)

nest_client() (
  cd clients/nest
  npm ci
  npm run build
  npm test
)

[ $# -gt 0 ] || set -- server go python nest
for gate in "$@"; do
  echo "==> $gate"
  case "$gate" in
    server) server ;;
    go) go_client ;;
    python) python_client ;;
    nest) nest_client ;;
    *) echo "unknown gate: $gate (want server, go, python or nest)" >&2; exit 2 ;;
  esac
done
echo "All gates passed: $*"
