# AGENTS.md — pulse

Self-hosted heartbeat / cron-liveness monitoring for the Achronon stack. A **dumb
Prometheus exporter** (`server/`) + thin client decorators (`clients/{nest,go,python}/`).
Alerting, dashboards, dedup, routing, and forensics are delegated to the Ops Control
Plane (Prometheus + Alertmanager + Grafana + Loki).

## Golden rule

**The server stays dumb.** It only receives check-ins, persists last-known state
(bbolt), and exposes Prometheus metrics. It does NOT alert, parse cron expressions, or
route notifications. If a change pushes the server to grow a cron engine, a ping-log UI,
pause/resume CRUD, or projects/RBAC — stop and reconsider self-hosting Healthchecks.io
instead (see `kb/plans/active/0001-*.md`, "Re-evaluate trigger").

## Layout

```
server/          Go exporter — main.go + internal/{store,api,metrics}
clients/nest/    @Pulse decorator (TS)
clients/go/      pulse.Run wrapper
clients/python/  @pulse decorator
kb/              repo-mode knowledge base (plans/active, decisions, active.md)
```

## Conventions

- Go: module `github.com/Achronon/pulse/server`; `gofmt`; table tests; `go test ./...`
  must pass; no CGO (static binary, distroless image).
- Clients **fail open**: a failed check-in must never break the wrapped job.
- Slugs: `^[a-z0-9][a-z0-9-]{0,63}$`, namespaced per project (`empera-*`, `ops-*`, ...).
- Schedule: clients compute `next_expected_at` from their own cron expr and push it
  (server does no cron parsing). Simple jobs may push `interval_seconds` instead.

## Check before you push

```
scripts/check.sh              # every CI gate
scripts/check.sh server nest  # only the named gates
```

| Gate | CI job | What it runs |
|---|---|---|
| `server` | Go server | vet, race tests, coverage floor |
| `image` | Go server | builds the image, starts it, posts check-ins, reads `/metrics` (needs Docker) |
| `go` | Go client | vet, race tests, coverage floor |
| `python` | Python client | tests in `clients/python/.venv`, coverage floor |
| `nest` | Nest client | `npm ci`, build, tests, coverage floor |

The jobs in `.github/workflows/ci.yml` call this script. Change a gate in the script,
not in the workflow. All four jobs are required on `main`, so keep their names. CI pins
Go, Python and Node; the script uses the versions on your PATH.

**Critical actions** are check-in, late and failed. `scripts/critical-tests.txt` names
the tests that prove each one, and a gate fails if one of them is missing or skipped.
The coverage floors are at the top of `scripts/check.sh`.

## Work on one part

```
cd server && go test ./internal/store -run TestApply    # server
docker build -t pulse:dev server && scripts/smoke-image.sh pulse:dev
cd clients/go && go test ./...                          # Go client
cd clients/python && .venv/bin/python -m pytest         # Python client, after check.sh python
cd clients/nest && npm ci && npm run build && npm test  # Nest client
```

Run the server locally without a token:

```
cd server && PULSE_ALLOW_UNAUTHENTICATED=true PULSE_DB=/tmp/pulse.db go run .
```

## Release

- **Server:** a merge to `main` that touches `server/**` or
  `.github/workflows/build-server.yml` goes to production. The workflow pushes
  `ghcr.io/achronon/pulse` as `latest` and as `sha-<commit>`, and Argo CD Image Updater
  rolls out the new `latest`. There is one replica that stops before the new one starts,
  and clients do not retry, so check-ins sent in those seconds are lost. Avoid the top
  of the hour.
  `pulse_build_info` on `/metrics` shows the commit that is running.
- **Server rollback:** revert the commit on `main`. The build then ships the old code.
  Stored fields may be added but never renamed or retyped, so that an older server can
  still read `pulse.db`. An older server drops a field it does not know when it saves a
  monitor, so the code must work without the field too.
- **Nest client:** set `version` in `clients/nest/package.json` on `main`, then push the
  tag `pulse-nest-v<version>` on that commit. `publish-nest.yml` checks the package
  name, the version and that the commit is on `main`. It has not published yet; see
  HLM-506. A published version cannot be replaced, so fix a bad one with a higher
  version. The old tag `pulse-nest-v0.1.0` carries a package name that does not exist,
  so do not copy it.
- **Go client:** has no release tag. Consumers pin a commit. A first release needs the
  tag form `clients/go/v<version>`.
- **Python client:** is not on PyPI, and nobody owns the name `pulse-client` there. Do
  not write `pip install pulse-client` in any document.
- Deploy the server before a client that sends a new field. The server refuses unknown
  fields.

## Tracking and standards

- Linear team **Helheim (HLM)**, epic HLM-486 (subs HLM-487..494).
- Noema project id: `pulse`.
- Engineering standards: `Achronon/agentic-standards` (private).
- Alert rules, dashboards and the deployment live in `Achronon/k8s-gitops-helheim`.
