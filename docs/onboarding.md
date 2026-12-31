# Onboarding a job to pulse

pulse is the self-hosted heartbeat / cron-liveness monitor for the Achronon stack.
A job sends **check-ins**; pulse stores last-known state and exposes Prometheus
metrics. Alertmanager fires if a job goes late / hangs / fails — pulse itself stays
dumb. (Design: [`kb/plans/active/0001-pulse-heartbeat-monitoring-primitive.md`](../kb/plans/active/0001-pulse-heartbeat-monitoring-primitive.md).)

- **Endpoint:** `https://pulse.helhe.im/v1/checkin/<slug>` (bearer-token auth — the
  only path exposed publicly).
- `/metrics`, `/healthz` and `/readyz` are in-cluster only.
- **Fail-open:** every client swallows check-in errors so monitoring never breaks
  the job it wraps.

## 1. Pick a slug (namespacing convention)

Slugs are global and **namespaced by project**: `^[a-z0-9][a-z0-9-]{0,63}$`, prefixed
with the project name — `empera-booking-expiry`, `birrday-digest`, `ops-rule-regen`.
A scoped token may only write to monitors in its own project. It can create a new
monitor, which then belongs to that project. A monitor without a project exists only when
the wildcard token (`PULSE_TOKEN`) created it without naming one, and only the wildcard
token may write to it or give it a project. It cannot move a monitor from one project to
another. A refused write gets `403`.

## 2. Get a token

Each project gets a bearer token, stored as the `pulse-tokens` SealedSecret
(`PULSE_TOKENS=project:token,...`). To add a project:

```bash
# in k8s-gitops-helheim, re-seal with the new project appended:
kubectl create secret generic pulse-tokens -n pulse \
  --from-literal=PULSE_TOKENS='empera:<tok>,ops:<tok>,birrday:<tok>' \
  --dry-run=client -o yaml \
| kubeseal --cert infrastructure/sealed-secrets/pub-cert.pem --format yaml \
    --scope strict --namespace pulse --name pulse-tokens \
> services/pulse/pulse-tokens.sealedsecret.yaml
```

Give the job `PULSE_URL=https://pulse.helhe.im`, `PULSE_TOKEN=<its project token>`,
`PULSE_PROJECT=<project>` as env.

## 3. Wrap the job

### NestJS / TypeScript — drop-in for `@SentryCron`

```ts
// npm install @achrononlimited/pulse-nest
import { Cron } from '@nestjs/schedule';
import { Pulse } from '@achrononlimited/pulse-nest';

@Cron('*/5 * * * *')
@Pulse('empera-booking-expiry', { schedule: '*/5 * * * *', grace: '2m', maxRuntime: '4m' })
async expireStaleBookings() { /* ... */ }
```

The Nest client preserves `@Cron` metadata in either decorator order; the order
shown above is recommended. Pulse check-ins fail open and stop waiting after the
default 10-second request timeout (`timeoutMs` can override it at configuration).

### Go

```go
import pulse "github.com/Achronon/pulse/clients/go"

pulse.Run(ctx, "limesindex-refresh",
  pulse.Opts{Schedule: "0 * * * *", Grace: 2*time.Minute, MaxRuntime: 10*time.Minute},
  func(ctx context.Context) error { return refresh(ctx) })
```

### Python

```python
import pulse  # env: PULSE_URL, PULSE_TOKEN, PULSE_PROJECT

@pulse.pulse("ingest-nightly", schedule="0 3 * * *", grace="10m", max_runtime="1h")
def run_ingest(): ...
```

### Shell / anything (curl)

```bash
T="$PULSE_TOKEN"; U=https://pulse.helhe.im
post(){ curl -fsS -H "Authorization: Bearer $T" -H 'content-type: application/json' \
  -d "$2" "$U/v1/checkin/$1" ; }
post my-cron '{"status":"start","interval_seconds":3600,"grace_seconds":120}'
# ... do work ...
post my-cron '{"status":"ok","interval_seconds":3600}'   # or {"status":"fail"}
```

## 4. Check-in protocol

`POST /v1/checkin/<slug>` with JSON:

| field | meaning |
|---|---|
| `status` | `register` \| `start` \| `ok` \| `fail` |
| `severity` | optional `warning` (default) \| `critical`; emitted only on `pulse_monitor_info` |
| `next_expected_at` | unix secs of the next due run (client-computed from cron — full precision) |
| `interval_seconds` | alternative to `next_expected_at`; server uses `now + interval` |
| `grace_seconds` | tolerance after `next_expected` before "late" |
| `max_runtime_seconds` | enables hung detection; omit to opt out |
| `duration_seconds` | on `ok`/`fail` |

`register` is authoritative — send it at process start so a job that never fires is
still detectable, and to clear stale schedule fields. `start` advances `next_expected`
to the following run, so a long-but-punctual run isn't flagged late (that's `hung`).

Severity is a server-first rollout contract. A registration may declare
`"severity":"critical"`; registrations that omit it and all existing monitors
default to `warning`. Check-ins without a severity preserve the registered value.
The server validates the closed enum and exposes it only on
`pulse_monitor_info{severity=...}` so the high-churn metrics do not gain another
cardinality dimension. Do not update clients to send this field until the server
change has been deployed and the deployed binary has been explicitly confirmed to
accept it; the current clients intentionally continue sending the seven-field
payload.

## 5. What alerts you get

Generic over the `monitor` label (no new rule per job):

- **PulseMonitorLate** — `time() > next_expected + grace` (also the dead-man's-switch).
- **PulseMonitorHung** — started, exceeded `max_runtime`, no terminal status.
- **PulseMonitorFailed** — a `fail` was reported.

Day-1 severity is `warning`; raise to `critical`/paging once a monitor has soaked.

A failed run also moves `next_expected`, so a job that fails every time never becomes
late. `pulse_monitor_failing` is 1 from a failure until the next success. For a monitor
that has not finished a run since this server version was deployed, the two timestamps
decide, and a tie counts as failing.

### Metrics about pulse itself

| metric | meaning |
|---|---|
| `pulse_checkins_total{outcome}` | requests by outcome: `ok`, `unauthorized`, `invalid`, `forbidden`, `store_error` |
| `pulse_store_write_errors_total` | check-ins lost because the store could not save them |
| `pulse_store_unreadable_rows` | stored monitors that cannot be read, so nothing watches them |
| `pulse_monitors_expired_total` | monitors removed by the expiry sweep; the log names each one |
| `pulse_last_successful_sweep_timestamp_seconds` | last expiry sweep that worked; it runs at start and every hour |
| `pulse_build_info{revision}` | commit the running server was built from |

### A damaged monitor row

- **The project is readable:** the next check-in with that project's token repairs it.
  If the schedule, grace, max runtime or severity is damaged, the check-in must carry
  that value or be a `register`; otherwise it gets `500`. This way no alert is switched
  off quietly.
- **The project is not readable:** project tokens get `403`, because nobody can prove
  whose monitor it is. Set `PULSE_TOKEN`, send one `register` that names the `project`
  and the whole schedule, and remove the token again.
- The expiry sweep never deletes a row whose age it cannot read. It logs the slug every
  hour.

## 6. Decommissioning

Stop sending check-ins. pulse auto-expires a monitor after its TTL (default 30d,
measured from when it was last due), so dead crons stop alerting on their own.
