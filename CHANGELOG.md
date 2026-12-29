# Changelog

## Unreleased

### Durable jobs

- Enable [shared PostgreSQL admission](docs/durable-jobs.md) with
  `SVINCOLO_DATABASE_URL` for synchronous and asynchronous requests. Use a
  dedicated database over a private socket or encrypted proxy. Treat stored
  prompts and responses as sensitive. Configure stable caller identities.
- Before rollback stop new submissions, drain queued and running jobs, and
  retrieve needed results. Remove the database setting and durable-only TOML
  fields before restoring the previous release. Preserve the database for
  reconciliation of interrupted provider requests.

- Durable requests and streams reach the caller as soon as the worker records
  them instead of waiting for the next poll. Streamed chunks no longer force a
  disk flush each. The completing commit still flushes the whole result, and a
  database crash before it leaves the job uncertain, as before. No schema change.
- Short provider overloads (529, or 503 with Retry-After), failed connections
  and this gateway's own rate limits now delay a durable job instead of failing
  it. One throttling event halves shared concurrency once. Retries and provider
  switches no longer use up the caller's request allowance.
- Provider timeouts return the recorded 504 or 502 instead of 409
  `outcome_unknown`. Interrupted jobs keep the 409. Clients that branch on 409
  should also check `x-svincolo-provider-reached: unknown`.
- Submissions are refused at once with 429 `upstream_cooldown` when the
  provider's pause outlasts their deadline. Invalid idempotency keys and zero
  waits name the header at fault.
- `/readyz` returns 503 and the process exits when the database stops
  answering. Database errors name the operation and cause. New gauges show the
  oldest queued job, failures, completions and the shared throttle. No schema
  or configuration change.

### Operator migration

- Review `[[caller]]` grants before upgrading. An omitted `routes` now grants every configured route, including future additions. An explicit list keeps the previous restriction. For compatibility across older and newer versions use `routes = ["*"]` only when every route is intended.
- Run `svincolo check --config PATH` and inspect the caller matrix before rollout. The systemd unit and the isolated canary now include startup and sizing guidance.
- Review model discovery consumers for pagination support, in particular clients that reject `has_more`. Conflicting managed output-token limits are rejected locally.
- Upgrade the collector and reporting tools **before** the router. Older collectors discard new fields and ignore raw Chat. Raw Chat usage now contributes to recorded spend. The new readers retain legacy events. Back up policies, prices, SQLite and retained logs before changing the ledger. Verify coverage and caps with a synthetic call before allowing paid workloads.
- Releases include revision identity, signed checksum coverage of a release manifest, attributions, license, collector bundle and operator notes. The dashboard and alias editor support system, light and dark appearances plus the original and blue backgrounds.

### Migration example

For callers with unrestricted access, both forms below grant future routes.
The first form requires this release. The second works with earlier routers
too and avoids an implicit wildcard warning.

```toml
# Before a rollback
[[caller]]
name = "demo"
key_file = "demo.key"
```

```toml
# After making the grant explicit
[[caller]]
name = "demo"
key_file = "demo.key"
routes = ["*"]
```

### Rollback

Restore the previous router release and compatible TOML with explicit caller grants.
Keep the upgraded collector and new logs for reconciliation. Restore
a database backup into a separate directory if an older collector cannot
use the updated schema, and replay missing periods with compatible tools.
Verify readiness, route pins, cap state and a synthetic request before
restoring caller traffic.
