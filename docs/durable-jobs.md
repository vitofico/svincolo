# Durable requests

Set `SVINCOLO_DATABASE_URL` on every gateway replica to enable one shared
PostgreSQL queue for all inference endpoints. Model discovery and health checks
stay direct. Leave the variable unset to keep the original synchronous behavior.
Asynchronous requests then return 503. There is no automatic fallback on
database failure.

## Operator setup

Use a dedicated database and role with permission to create tables and indexes.
Run all replicas with identical configuration and the same database role. Use a
direct session or session pooling. Transaction pooling breaks worker ownership.
Use a private Unix socket or an encrypted local proxy. This driver uses NoTls.
For a local socket, set the connection string in the service environment.

```sh
export SVINCOLO_DATABASE_URL='host=/run/postgresql dbname=svincolo user=svincolo'
svincolo serve --config svincolo.toml
```

The gateway initializes the tables at startup. Configure a process supervisor to
restart it if its database session closes. Startup fails if the database does not
answer within ten seconds. A database that stops answering turns
`/readyz` to 503 after ten seconds and ends the process after twenty. TCP
keepalives and `tcp_user_timeout` are set unless the connection string has its
own. Startup and runtime errors name the operation with a SQLSTATE or an error
class. The database log holds the full text. Enable durable storage and backups
on the database. Restrict database access, encrypt volumes and backups, and
budget space for a day of results. Job data includes prompts, uploads, query
strings, selected headers and responses. Never place secrets in a query string.
Caller authorization and upstream credentials are resolved separately. Submitted
bodies are cleared on terminal transitions. Jobs, results and idempotency
records are removed in batches from 24 hours after completion. Database logs and
backups may retain data longer.

Give each application its own stable caller name and credentials. All tokens of
one caller can read its jobs. Avoid reusing a name during retention.
Authentication is required. Add settings to the existing blocks as needed.

```toml
# In [[upstream]]
max_concurrent = 8
requests_per_minute = 120
tokens_per_minute = 120000
queue_limit = 100
durable_wait_ms = 300000
background_aging_ms = 5000

# In [[caller]]
max_concurrent = 3
requests_per_minute = 40
durable_queue_limit = 20
```

The durable queue accepts fully buffered requests. Managed Chat requests that
no worker could send, such as those with tools, are refused before queueing. Existing upload and memory
limits still apply before acceptance. A zero or omitted upstream queue limit
selects 100 waiting jobs. The optional caller limit applies per upstream. A full
queue returns 429 `queue_full`. The message and the `admission_refused` event
tell whether the caller's share (`caller_queue_slots`) or the upstream limit
(`queue_slots`) is exhausted. Both response modes wait for shared caller and
upstream capacity. The in-memory `over_limit` and `max_wait_ms` settings do not
control durable waiting. `durable_wait_ms` defaults to five minutes and allows 1
through 86400000 ms. A positive `x-svincolo-max-wait-ms` or
`x-svincolo-timeout-ms` can shorten it. Zero is refused with 400. Downtime
counts toward the deadline. Size this interval to cover expected restart times.

Interactive requests run first. Background work joins that priority after five
seconds by default. Ties favor callers with fewer running jobs on the upstream,
then older submissions. A replica starts its own submissions at once and looks
once a second for jobs that others could not start. Each configured concurrency
limit applies across replicas. Unset caps default to the server's
max_in_flight. Per-process upload, burst and dispatch limits still apply. The
shared scheduler applies rolling 60-second request and estimated token budgets.
The token estimate uses one token per four request bytes rounded up plus the
largest declared output limit times n. This approximation is especially coarse
for binary uploads and requests without output limits. A request estimated
above the whole minute's budget returns 413 `token_limit`. Each retry, provider
switch or managed repair consumes another upstream allowance. The caller pays
for one request per job. Limits are recorded at submission. Workers recheck
route revision, caller grants and locality before forwarding. Keep policies
aligned during rollouts.

## Submit and retrieve

Use an idempotency key before the first attempt so that a lost connection can
be recovered. Keys are scoped to a caller and limited to 256 bytes.

```sh
curl -i "$GATEWAY/v1/chat/completions" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: report-42' -H 'Prefer: respond-async' \
  -d '{"model":"writing","messages":[{"role":"user","content":"Draft a title"}]}'
```

A pending job returns 202 with a JSON ID and a Location header. Poll the
location with the same caller credentials. `Retry-After` gives the seconds until
the job can start, at most 30. The status includes the attempt
count, HTTP status when available and a result path.

```sh
curl -i -H "Authorization: Bearer $TOKEN" "$GATEWAY/v1/jobs/$ID"
curl -i -H "Authorization: Bearer $TOKEN" "$GATEWAY/v1/jobs/$ID/result"
```

The result endpoint returns 202 while pending, then the original response. Omit
`Prefer` to wait synchronously and receive the live response with
`x-svincolo-job-id`. Both modes persist response chunks, including SSE. Pieces
that arrive within 25 ms of the last stored one share a chunk, so a fast stream
can reach the caller up to that much later. The first piece never waits. Replay
starts at the beginning. Keep responses below 64 MiB. Exceeding that cap
interrupts the stream. Durable mode retains Content-Type, Accept,
Anthropic-Version, Anthropic-Beta, OpenAI-Beta, locality, timeout and retry
preferences. Custom provider headers outside that list are omitted.

Reposting with the same key and identical body, path, query, retained headers
and route revision joins the same job. Changing the response mode is allowed.
Conflicting reuse returns 409. Without a key, repeating a POST creates new work.
Disconnecting after acceptance leaves work running.

## Failure handling

- Queued jobs survive restarts until their deadline. Expired jobs return 429.
  A gateway that shuts down answers synchronous callers of queued jobs with 503
  `draining` and `x-svincolo-job-id`. The job stays queued. Fetch its result
  with that ID, or post again with the same idempotency key.
- Workers record dispatch before contacting the provider. A lost session before
  that step allows another worker to claim the job. A lost session after that
  step can leave an uncertain outcome. Check provider records before submitting
  a new key. The same applies to a call whose outcome could not be recorded.
  The result endpoint returns 409 for interrupted jobs. After a
  provider timeout or broken connection it returns the recorded gateway error,
  such as 504 `upstream_timeout`, with `x-svincolo-provider-reached: unknown`.
- Provider 429 responses halve shared concurrency down to one, once per
  cooldown. Successful completions after cooldown restore one slot each.
  Provider 529 responses, and 503 with a numeric Retry-After, pause the
  upstream without halving it. All of these and a failure to connect can retry
  up to three times within the queue deadline, with 1, 2 and 4 second delays
  extended by numeric Retry-After. A job that starts on a fallback provider has
  the same retries. A job switched there has none.
- A 429 or 503 from this gateway's own limits, before anything was sent, puts
  the job back in the queue until its deadline. It uses no retry or attempt.
- When a provider asks for a pause that outlasts the job's deadline, a new
  submission without a fallback returns 429 `upstream_cooldown` at once, with
  the remaining seconds in Retry-After.
- The first dispatch uses the job ID as its usage record ID. Later dispatches
  append the attempt number (for example `-2`) so each can be priced and
  reconciled independently. The public job ID stays the same.
  Set `x-svincolo-no-retry: true` to disable these retries and requeues.
- Terminal states are completed, failed, expired and uncertain. An interrupted
  HTTP connection cannot survive a restart. Use the job ID or the original key.

The event log names each job by `request_id`, with its caller and upstream:
`job_requeued` (its worker vanished before sending), `job_uncertain`,
`job_expired`, `job_retry` with the provider status and delay, and
`job_fallback` with both providers. Look up the provider records of every
`job_uncertain`. A wait caused by this gateway's own limits appears as
`admission_refused`.

With `SVINCOLO_METRICS_FILE`, monitor the shared `svincolo_durable_queued`,
`running`, `completed`, `failed`, `expired`, `uncertain`, `mean_wait_seconds`,
`oldest_queued_seconds` and `cooldown_seconds` gauges under the same prefix per
upstream. `capacity` shows the shared concurrency once a provider has asked for
a pause. Alert on the oldest queued age to notice a stuck queue. Counts and mean
wait through the last claim cover retained jobs. These gauges are read every 15
seconds, the rest of the file every second. Avoid summing identical
database gauges from multiple replicas.

For the integration test, build with `cargo build --locked`, point
`SVINCOLO_TEST_DATABASE_URL` at a disposable database, then run
`python3 -B -m unittest discover -s tests -p test_durable.py`.

## Automatic Managed Chat fallback

Set an optional destination per public route in the existing server table.
For example, where all six named routes are already configured:

```toml
[server]
chat_fallbacks = { low = "gpt-6-luna", medium = "claude-sonnet-5-6", high = "gpt-6.3-astra" }
```

This authorizes sending the original Managed Chat input to the second
provider for every app allowed to use that alias. Review both providers'
data handling, prices and output limits before enabling it. Both routes
must support managed chat, use distinct provider labels and have equal
locality. Access to the alias does not grant direct access to the other
model. Remove a mapping to turn it off. This feature requires PostgreSQL.

The worker makes at most one switch on HTTP 402, 429, 503 or 529 from
the provider, failure to connect, or a provider spending cap. A disabled
primary can start on the alternate. The alternate must be enabled and
pass its own admission checks. Queue time counts against the original
deadline. A primary in rate-limit cooldown can delay admission.
Each new job starts on the primary if enabled. No health probes run.

Native APIs, explicit route revision pins, no-retry requests, application
caps, uncertain transport outcomes and failed repair sequences never
trigger a switch. Responses keep the public route and expose the selected
provider, model and revision. A switch adds X-Svincolo-Fallback: true.
Usage events for each dispatch keep separate identifiers.
