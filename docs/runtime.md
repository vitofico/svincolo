# Runtime settings

Use `svincolo check --config svincolo.toml --json` before updating a running gateway.
See [catalog and planning](catalog-and-planning.md) for effective grants, media
policies and contracts. Keep settings in the existing TOML tables. The lines
below illustrate individual fields, not complete tables.

| Scope | Optional field | Behavior |
|---|---|---|
| server | `incremental_uploads = true` | Unknown-length bodies reserve space as frames arrive, rounded to the next power of two and capped at the request limit. The default reserves the full limit up front. Declared lengths still reserve up front. |
| upstream | `request_timeout_ms = 300000` | Shared budget from request start through queueing, egress, reads and managed retries. Accepts 1 through 3600000. |
| upstream | `max_concurrent_retries = 2` | At most two running calls per upstream may enter a managed repeat phase together. Zero refuses repeats. Omission uses only the regular concurrency gate. |
| upstream | `background_aging_ms = 5000` | Promote waiting background tasks to interactive priority after this interval. Omission retains strict priority. Requires a queue and sufficient caller wait time to take effect. |
| upstream or caller | `requests_per_minute = 60` and `burst = 3` | Start with three credits and refill at one per second. Without burst, capacity matches the configured rate. |

In [durable mode](durable-jobs.md), `durable_wait_ms` covers the queue.
The upstream request timeout starts at worker execution. A caller timeout
also limits waiting and is reduced by the time since job submission. Background
priority ages after five seconds by default. Ingress and execution have
separate slot counts bounded by `max_in_flight` and share the byte budget.

The optional request header `x-svincolo-timeout-ms` can shorten the route budget.
It also limits the total lifetime of a streaming response. Without that header,
a successful upstream SSE or NDJSON stream keeps its 120-second idle timeout.
An upload has its own 30-second input limit. A shorter route timeout can expire
before the model is known. Backpressure from a downstream reader can delay when
a body timeout is observed. A client that accepts no data for 120 seconds while
an answer is waiting is disconnected, which frees its slots.

Keep `x-svincolo-no-retry: true` for operations that must not repeat. A local
refusal before sending releases pending rate credit. After an attempt starts,
transport failure or cancellation can leave provider billing uncertain.
Do not replay automatically. For a managed repeat, the attempt count and
attempt usage retain earlier calls. A retry limit refusal is a 429 and does
not erase earlier attempts.

Queue ordering considers upload phase, priority, running calls per caller
and the original ticket. Aging improves eligibility at the next selection.
It counts from the first wait, including a wait during the upload.
It cannot guarantee service while a slot or rate credit is unavailable.
The byte budget covers retained payloads and managed workspace. Transport
frames, allocation overhead, observer memory and transient copies also use
memory. With incremental uploads a later frame can be refused, even after
the prefix has been queued. No upstream request starts before final validation.

## Optional spending controls

A standalone installation needs a fresh [usage ledger](cost-report.md) and
`SVINCOLO_SPEND_DIR` to enforce limits. The following limits.json fragment
illustrates a one-dollar daily hard limit, a ten-cent estimate per attempt
and a separate application token ceiling.

```json
{"app":{"example":{"period":"day","hard":1000000,"reserve_micro_usd":100000,"token_hard":50000}},"provider":{}}
```

Choose the estimate from a conservative maximum request size and output limit.
The estimate is a policy input. The gateway does not predict actual charges.
It considers the estimate only with a hard monetary cap, for both application
and provider scopes. Each admitted attempt adds its estimate. An observed
total at the cap blocks new work. Hard caps require a snapshot no older than
120 seconds, and at most five seconds ahead of the router's clock, covering
the active period. A missing required count fails closed. Stderr names the
file or period and the reason once, for example `usage.json is older than 120
seconds`, and says when it is available again.
A 402 whose message says that requests in progress reserve the remaining budget
clears when those are priced, or ten minutes after they finish. Its
`Retry-After` is at most 30 seconds.
Reported token totals can omit unmeasured usage.

A process-local table holds at most 32768 outstanding request IDs. Priced IDs
retire the estimate against the collector's actual aggregate. An unreconciled
entry expires ten minutes after completion when next checked. A restart loses
pending estimates and fresh rate buckets can refill immediately. Separate
replicas cannot share these reservations. During recovery, keep new work
paused until the collector catches up and review any unknown charges. Allow
for pricing gaps, log rotation, crash loss, delayed events and requests that
exceed the selected estimate. These controls do not guarantee a provider bill.

## Optional operational files and logs

Set these environment variables at process start. Output directories must
exist and support creating and renaming files. Use different paths per writer.
Keep the router's configuration and spend mounts read-only.

| Variable | Output |
|---|---|
| `SVINCOLO_STATUS_FILE` | JSON with last attempt and success epoch seconds, process generation, applied and rejected TOML SHA-256 values and rejection reason. Mount the same file read-only for the editor. |
| `SVINCOLO_METRICS_FILE` | Prometheus text about once per second. Prefer a local temporary filesystem. Gauges cover active and queued requests, open connections, requests being received in durable mode (`submissions`), buffered bytes, bytes held in the queue (`queued_bytes`) and observation memory. Counters track attempts, unknown usage, rejections, rejections per error code (`svincolo_rejections_by_code_total{code="..."}`, present once a code occurred), refused connections, response outcomes, log pressure and first-byte timing. |
| `SVINCOLO_BUFFER_LOGS=1` | Dedicated stdout writer, bounded to 1024 records plus the active write. Default logging is synchronous. |

The generation starts again at process startup. A digest identifies TOML
content and does not attest to credential freshness. A status file can outlive
its writer. Check process health and timestamps. Rejected reloads preserve
the prior configuration. A signal or the next poll retries rejected inputs.
Each SIGHUP is answered on stderr: reloaded, `configuration unchanged` or
rejected. A repeated rejection found by the poll is printed once. A status or
metrics file that cannot be written is reported once, and again when it recovers.
The database is opened only at startup. A reload that adds `tokens_per_minute`
or `chat_fallbacks` without it, or removes every caller with it, is rejected.
The warnings of `svincolo check` are also printed to stderr when serving starts
and after each reload.

With buffered logging the gateway reserves a usage record before allowing
dispatch. On saturation, new calls receive 503 `accounting_backpressure`.
Diagnostics can be dropped as headroom shrinks. Watch `svincolo_log_dropped_total`,
`svincolo_log_refused_total` and `svincolo_log_write_errors_total`.
Stop accepting traffic if a sink fails. The shutdown grace bounds normal
flushing. Requests that are cut when the grace expires, on a second signal or
when the database session is lost get up to one more second to write their
usage records. A failed pipe, forced stop or process crash may still lose records.
No persistent spool is created.

For a 429, match `admission_refused` to the request ID. The constraint separates
active slots, queue slots, queued bytes, request bytes and managed work bytes.
The caller, route and provider are null when the refusal came before they were
known. `request_refused` names the status, code, caller and route of a 401, 402,
403 or 503 that the router answered without calling a provider. It omits
refusals while draining and readiness probes. Refused keys are logged at most
once per minute, with the number left out in between as `suppressed`. When
`max_connections` is reached, stderr says so at most once per minute and
`svincolo_connections_refused_total` counts every refused connection.

`destination` describes the response head. Its `error_code` is the router's own
error, such as `upstream_unreachable` or `invalid_output`, and null for an
answer from the provider. `queue_ms` is the part of `duration_ms` spent waiting
in the in-memory queue. It excludes the time a durable job was stored. `response_end` describes the
observed body lifecycle, including protocol errors, a local-only cut or an
incomplete drop. `idle_timeout` means that the provider sent nothing for 120
seconds, `deadline` that the request or route timeout ended the answer, and
`read_error` that the provider or the network broke it off. Completion means transport completion with no
observed failure. It does not certify a valid answer or delivery to the user.
The shutdown event distinguishes normal drain, second signal and grace expiry.
Set the supervisor's grace above drain delay plus router grace.

For upstreams labeled `provider = "openai"` (or named `openai` by default),
look for `openai_error` on stdout. Join its `request_id` with the `dispatch_id`
of `destination` for the route, model and final outcome. Usage records carry
the same value as `request_id`. It differs from the public `request_id` of
`destination` and `response_end` only for repeated dispatches of a durable job,
which append the attempt number. Each HTTP error with a completed
error-body read has its own one-based `attempt`, including intermediate
format refusals. Router refusals and transport failures are separate.
A failed connection has a `connection_failed` event with the same `request_id`,
the `attempt`, `provider` and a `cause`: `dns`, `refused`, `tls`, `timeout`,
`reset` or `other`. It holds no address.

Use `status`, `error_type`, `error_code` and `error_param` to identify
the failure. `message_hint` is a matched phrase such as `slow down`, not
a diagnosis. Unknown strings become `other`. Missing or null fields are
null. Unrecognized, empty or oversized bodies have a `body` label instead.
Diagnostics skip parsing bodies larger than 16 KiB. The event excludes
prompts, free-form messages and raw responses.

When available, `openai_request_id` (req_ and 32 hex digits) lets support
trace the exact request. Numeric retry delays (`retry_after_s`,
`retry_after_ms`), boolean `should_retry`, and request and token limits
and remaining counts reflect the response headers. A missing counter
does not establish that capacity was available.

Upstreams labeled `provider = "anthropic"` (or named `anthropic` by default)
have the same event as `anthropic_error`. It has `error_type`, an `error_code`
for the monthly spend cap, `anthropic_request_id`, `retry_after_s`,
`should_retry`, and remaining counts and reset times (`remaining_requests`,
`reset_input_tokens` and so on). Error messages are never read into it.

A `native_usage` record without known usage or an image count names the cause
in `observation_skipped`:

| Value | Cause |
|---|---|
| `provider_status` | The provider returned an error. |
| `content_encoding`, `format_or_length` | The answer is compressed or in a form that is not inspected. |
| `observation_budget` | The answers inspected at once held too much memory. |
| `too_large` | The answer outgrew the inspection buffer. |
| `length_mismatch`, `incomplete_stream` | The answer ended early or did not match its declared length. |
| `invalid_usage` | The usage block was malformed or inconsistent. |
| `not_reported` | The answer was complete but had no usage. For Chat streams, clients must set `stream_options.include_usage`. |

Upgrade the usage collector before the router. If the router must roll back,
keep the v2-aware collector running so that replay can still classify newer
events. Do not reset the ledger to clear a conflict.
