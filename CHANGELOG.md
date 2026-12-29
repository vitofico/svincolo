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
- Restarts no longer wait for synchronous callers of queued jobs. They receive
  503 `draining` with the job ID, and the job stays queued.
- Invalid Managed Chat requests are refused before they take a queue place. A
  request larger than the whole token budget returns 413 `token_limit` instead
  of 429, without Retry-After.
- A job whose outcome could not be recorded no longer holds its slot until a
  restart. New `job_uncertain`, `job_expired`, `job_requeued`, `job_retry` and
  `job_fallback` events name the affected jobs.
- Errors of a stored job carry its ID as `x-svincolo-request-id`, and polling
  one no longer raises the rejection count.
- Startup fails after ten seconds without an answer from the database and stops
  on SIGTERM. Reloads that need a database are rejected when it is not open.
- The [OpenAPI document](docs/tools-openapi.json) describes asynchronous jobs.
- Long streamed answers are no longer cut after 65,536 pieces. Fast streams
  store the pieces of up to 25 ms together. The first piece is still sent at
  once, and only the 64 MiB limit remains. Results stored by earlier releases
  replay unchanged, and those releases can read new ones.
- An idle replica looks for jobs once a second instead of ten times, and
  callers waiting in a queue cost about a tenth of the queries. Jobs of other
  replicas can start up to a second later. Fetching a stored result again takes
  one query per 256 chunks or 256 KiB.
- The `svincolo_durable_*` gauges are refreshed every 15 seconds. The other
  metrics still change every second.

### Managed chat, usage records and connections

- Managed Chat sends schemas with the caller's property order, so reasoning
  fields placed first are generated first. Structured answers keep the
  provider's order. Route and capability revisions do not change.
- Null message fields such as `refusal` are ignored, so an answer can be
  replayed as history. Missing or null cache counters no longer discard an
  answer or its usage. A stalled answer returns 504 `upstream_timeout`.
- Usage is read from streamed Responses with large outputs, and flat-rate
  images with escaped URLs are counted. Spending that was unknown before can
  now count toward caps. `observation_skipped` names more causes of unknown
  usage. `destination` and `response_end` have a new `dispatch_id`.
- A caller waiting for its own limit no longer keeps others from free upstream
  slots. A client that accepts no data for 120 seconds is disconnected.
- Managed Chat treats optional parameters set to null as omitted. Anthropic
  routes drop and report `seed` and both penalties instead of refusing them, so
  a fallback to Anthropic no longer fails on them. OpenAI schemas with numeric
  limits, `minItems`, `maxItems` or a documented `format` stay in native mode.
- Audio uploads may have `Content-Length` and `Content-Transfer-Encoding` on
  their parts, as OkHttp sends them.
- Usage is read from large base64 embeddings and long JSON answers, and text
  and subtitle transcripts are priced by the uploaded duration. Many small
  streams no longer exhaust the observation memory. This too can make spending
  count toward caps that was unknown before.
- Requests cut by a shutdown keep their usage records.
- Streamed pieces leave without waiting for the client's acknowledgement, which
  could hold one back for about 40 ms.
- A background request keeps its age when it queues again after its upload. A
  spending snapshot up to five seconds ahead of the router's clock is accepted.

### Logs, metrics and planning

- New `request_refused` events cover 401, 402, 403 and 503 refusals.
  `admission_refused` names the caller, route and provider. `destination` adds
  `error_code` and `queue_ms`.
- New metrics: `svincolo_submissions`, `svincolo_queued_bytes`,
  `svincolo_connections` and `svincolo_connections_refused_total`. Reaching the
  connection limit and failing to accept connections are logged.
- Configuration warnings are printed when serving starts and after each reload.
- `check`, `matrix` and `plan` show automatic fallbacks. The text matrix has an
  extra column only when a fallback is configured.

- `anthropic_error` events describe failed Anthropic calls like `openai_error`,
  and `connection_failed` names why a provider could not be reached.
  `response_end` tells `idle_timeout` and `deadline` from `read_error`.
- Stderr says why the spending ledger is unavailable, answers every SIGHUP and
  reports an unwritable metrics or status file once instead of every second.
  `svincolo_rejections_by_code_total` splits rejections by error code. A cap that
  is only held by requests in progress has its own message.
- Client address headers that a proxy adds, such as `x-real-ip` and
  `cf-connecting-ip`, and `via` and `origin` no longer reach providers.

### Alias editor

- OpenAI and Anthropic models can be selected without the verification worker.
  An alias that is the primary of an automatic fallback cannot be removed.
- Comments and family markers after an edited alias are kept.
- `ALIAS_ORIGIN` accepts spaces and a trailing slash, is checked at startup and
  shown by `--check`. A value that is not an origin now stops the editor.
- The page shows rejected configurations with their reason, a stopped worker,
  outdated usage figures, and caps left by renamed or removed applications.
  Without a matching `ALIAS_CALLER` it lists the aliases and application names.
- Errors name the field and link to its card. The confirmation of a saved cap or
  key appears in its card. The review of a cap compares old and new values with
  the recorded usage and says until when new calls would be refused.
- Budget cards show the amount reserved per call. Clearing the hard cap, which
  also removes the reservation, asks for confirmation.
- A double click no longer reports a conflict after a successful save. Error
  pages link back to the editor.
- The log records old and new settings of saved aliases and caps, failures as
  `editor_error` and rejected logins as `login_failed`.

### Collector and dashboard

- `collector.py issues` lists the ledger issues that keep hard caps unavailable
  and resolves them after a reconciliation.
- An evicted router pod whose log is gone no longer makes hard caps refuse every
  request. The gap is shown. Warnings about missing logs start at the creation
  of the pod and no longer affect earlier dates.
- Price table errors name the provider, model and date or the line in the
  collector log. Failed date ranges are logged with their cause.
- An invalid or busy date range keeps the dashboard and the entered dates. The
  snapshot age is shown once, in seconds, minutes, hours or days.
- The dashboard cannot be framed by other sites, and links to external sites do
  not send its address. The dashboard and the editor close connections that are
  silent for 30 seconds. Both stop at once on SIGTERM, after a running save.
- An invalid price table no longer makes hard caps refuse calls. The running
  collector keeps the last valid rates and shows the problem on the dashboard.
  Repeated keys are now an error, because the second entry replaced the first.
  Check your table before updating, since a restart needs a valid one.
- The dashboard shows why a collection failed, that a hard cap refuses calls
  and until when, and that records of the chosen dates were pruned.
- Costs are rounded on the page. The exact value is in the tooltip and in the
  TSV. New links select this month and last month, lead from the coverage
  figure to the pricing gaps and copy a rate template.
- `import-jsonl` and `prune` print the cause of a failure. The price preflight
  reports routes on a disabled provider as `disabled` instead of `missing`.
  `reconcile` and `what-if` name the log line they cannot read.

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
