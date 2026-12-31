# pulse

Self-hosted, low-footprint heartbeat / cron-liveness monitoring for the Achronon stack.
Replaces per-monitor SaaS cron monitoring (e.g. Sentry crons) with a **dumb Prometheus
exporter** + thin client decorators for **NestJS, Go, and Python** (+ a `curl` path).

Alerting, dashboards, dedup, routing, and forensics are delegated to the existing Ops
Control Plane (**Prometheus + Alertmanager + Grafana + Loki**) — `pulse` only remembers
check-in state and exposes it as metrics.

> **Status: LIVE** at `pulse.helhe.im`. **[Onboard a job →
> `docs/onboarding.md`](docs/onboarding.md)** · full design in
> [`kb/plans/active/0001-pulse-heartbeat-monitoring-primitive.md`](kb/plans/active/0001-pulse-heartbeat-monitoring-primitive.md).
>
> Generated alerts (`PulseMonitorLate` / `PulseMonitorHung` / `PulseMonitorFailed`)
> and a Grafana dashboard ship via the Helheim ops-control-plane.
> Tracked under Linear team **Helheim (HLM)**, epic HLM-486.

## How it works (one screen)

```
job + @Pulse/pulse.Run/@pulse  ──register/start/ok/fail──▶  pulse server (Go, bbolt)
                                                                   │ /metrics
   Prometheus ◀───── scrape ──────────────────────────────────────┘
       │
       ├─▶ Alertmanager  (3 generic rules: Late / Hung / Failed → tiered routing)
       └─▶ Grafana       (status + duration dashboards)
```

The client computes `next_expected_at` from its own cron expression, so complex
schedules work without a server-side cron engine. The server stays dumb on purpose.

## Server shutdown

Use `GET /healthz` for liveness and `GET /readyz` for readiness. Both are
unauthenticated. Readiness returns 503 if bbolt cannot be read or as soon as
Pulse receives SIGTERM or SIGINT. Liveness stays at 200 during the drain.

Pulse keeps accepting check-ins for `PULSE_SHUTDOWN_DRAIN` (default `0s`), then
stops listening and gives active requests `PULSE_SHUTDOWN_TIMEOUT` (default
`10s`) to finish before closing bbolt. Both settings accept Go durations up to
`5m`. Negative durations, a zero timeout and invalid values use the defaults.

For Kubernetes, allow time for endpoint changes to propagate (for example,
`PULSE_SHUTDOWN_DRAIN=5s`) and set `terminationGracePeriodSeconds` above the
combined drain and timeout. A single-replica rollout can still lose check-ins
between the old listener closing and its replacement becoming ready.

## Layout (planned)

```
server/          Go dumb exporter (check-in API, bbolt state, /metrics, TTL expiry)
clients/nest/    @Pulse decorator (TS)
clients/go/      pulse.Run wrapper
clients/python/  @pulse decorator
```
