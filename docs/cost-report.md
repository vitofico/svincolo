# Monthly API cost estimate

Export the router's stdout as JSONL and run the report locally with Python 3.11 or later.
It reads `managed_chat_usage` events for managed Chat Completions and
`native_usage` events for raw Chat Completions, Anthropic Messages, OpenAI Responses, embeddings,
audio transcriptions and image generation. Requests rejected before dispatch
do not generate usage events.

Managed Chat Completions may make several attempts, such as structured output
repairs. Native usage comes from successful uncompressed JSON or SSE responses.
A native attempt counts as unknown when a failed, encoded, or interrupted
response prevents observation of final usage, or when observation memory is
unavailable. Retained JSON for inspection is capped at 512 KiB, or 1 MiB for embeddings.
The embedding observer skips vector data while looking for usage.
SSE inspection caps each line and each event's data at 512 KiB. These limits
apply to usage inspection. The router continues forwarding the upstream body
to the client. For image generation, inspection keeps only the start of each
long string, so base64 image data does not count toward the cap.

Estimates cover token, duration and explicitly priced per-image charges. Provider-hosted tools, storage,
and other per-use fees are billed separately.

The event timestamp determines the UTC month. Detailed managed attempts use
the price in effect at each attempt timestamp.
Keep all router log partitions for the month to capture every recorded request.
Historical managed events continue to work. Older builds only contribute
events they emitted, so an empty report means the input contained no matching
events for that month.

Create a price table using the exact `provider` and `upstream_model` labels
shown in the usage events. Under each model, key each set of prices by its
first effective UTC day. The report applies the latest entry effective on
or before the event's UTC day. The four rates are USD per million tokens
and accept decimal strings or JSON numbers. These rates are examples.

```json
{
  "cloud": {
    "example-model": {
      "2026-11-01": {
        "input_tokens": "2",
        "cache_read_input_tokens": "0.2",
        "cache_creation_input_tokens": "2.5",
        "output_tokens": "8"
      }
    }
  },
  "local": {
    "example-local-model": {
      "2026-11-01": {
        "input_tokens": "0",
        "cache_read_input_tokens": "0",
        "cache_creation_input_tokens": "0",
        "output_tokens": "0"
      }
    }
  }
}
```

Price uncached input, cache reads, cache creation, and output separately.
For a model with a higher rate above a prompt length threshold, add
`long_context` to the dated price row. It takes a positive integer
`input_tokens_over` threshold and the same four token rates. For example,
Claude Haiku 5.5 uses `"input_tokens_over": 100000`. The report compares
the threshold with uncached input, cache reads, and cache writes combined.
It uses the standard rates at or below the threshold. Above the threshold
it uses the higher rates when exactly one attempt has known usage. For a legacy aggregate without per-attempt counts, multiple known attempts
above the combined threshold are unpriced. It still includes their token totals.

The basic table accepts one cache-write rate per prompt length tier. Use the
rate for the cache lifetime your requests use, or a blended estimate when
they use different lifetimes. The basic dated price row assumes one
processing tier and region. Traffic billed at a different speed, region,
or cache lifetime can differ from the estimate. Enter zero rates explicitly for a model with no provider
fee. A zero provider rate for local execution excludes compute, storage,
and operating costs.

Save that table as `prices.json`. For example, a November router log might
contain the following usage event. One of the two attempts returned usage.

```json
{"event":"managed_chat_usage","request_id":"ae6df818-8483-4506-ab32-f99b743f4d77","timestamp_s":1793491200,"caller":"editor","provider":"cloud","upstream_model":"example-model","attempts":2,"known_attempts":1,"input_tokens":100,"cache_read_input_tokens":80,"cache_creation_input_tokens":20,"output_tokens":25}
```

```sh
python3 scripts/cost-report.py --month 2026-11 --prices prices.json router.jsonl
```

Native events use the same accounting fields, with `"event":"native_usage"`
and a `surface` of `chat`, `messages`, `responses`, `embeddings`,
`transcriptions`, or `images`. Embeddings record input tokens. Token-billed
transcriptions record text input and output separately from
`audio_input_tokens`. Add an `audio_input_tokens` price in USD per million
audio input tokens to the standard four-rate row.

Use a dated row containing only `audio_duration_usd_per_minute` for a
duration-billed transcription model. The report uses provider-reported
`audio_duration_ms` when available. When a successful transcription lacks
provider duration, it can use `uploaded_audio_duration_ms` measured from a
validated WAV or Ogg Opus upload. This includes plain text and subtitle
answers, which never contain usage. Rates are prorated to milliseconds. The
dashboard identifies models for which the estimate used uploaded duration.
If the only measurement is token usage, a duration-priced attempt is
unpriced. OpenAI lists GPT-Transcribe at $0.0045 per minute. [OpenAI model
pricing](https://developers.openai.com/api/docs/models/gpt-transcribe)

Image generation events with `"surface":"images"` record the text input and
text output tokens from the provider's `usage` in `input_tokens` and
`output_tokens`, and its image tokens in `image_input_tokens` and
`image_output_tokens`. When the provider does not split output tokens, the
router counts them all as image output. Without an input breakdown, it counts
all input as text. OpenAI does not report cached tokens for image generation,
so the router records none, and any cached input is priced at the full input
rate. Add `image_input_tokens` and
`image_output_tokens` rates in USD per million tokens to the standard
four-rate row. An image attempt is unpriced when its model has no image
rates. Without token usage or an observed image count, the attempt is unknown.

Pass zero or more log paths. With no paths, the report reads stdin, and
`-` reads stdin alongside files. Input can contain other router events.
Matching usage events are counted once per request ID across all input
files. Conflicting usage records for a request in the selected month stop
the report. Skipped non-JSON lines and duplicates are reported on stderr.

The tab-separated output has one row per caller, provider, and upstream
model across all covered APIs, followed by a total. The example yields one request, two attempts,
one unknown usage attempt, zero unpriced attempts, and a
`known_cost_usd` subtotal of `0.000466`.

- `unknown_usage_attempts` counts attempts without usable measurements.
  Explicit zero measurements count as known.
- `unpriced_attempts` counts attempts without an applicable dated price,
  recorded attempts whose prompt-length tier is ambiguous, and measured
  usage incompatible with the rate's billing unit. It can overlap with
  `unknown_usage_attempts` when there is no applicable dated price.
- `known_cost_usd` sums priced usage. Treat it as a partial estimate whenever
  either count is positive, even when it displays zero.
- The appended audio fields show separate totals and attempt counts for
  audio input tokens, provider-reported duration, and uploaded duration.
  `upload_duration_priced_attempts` counts attempts priced using measured
  uploaded duration.
- The final `image_input_tokens` and `image_output_tokens` fields total the
  image token counts.

The report uses operator-supplied rates and usage seen by the router.
Provider invoices may include additional charges, discounts, or requests
whose usage was unavailable in the logs.

## View in a browser

Generate a standalone HTML snapshot from the same logs and price table.

```sh
python3 scripts/cost-report.py --html --month 2026-11 --prices prices.json router.jsonl > cost-report.html
```

Open `cost-report.html` in a browser to see monthly totals for known spend,
recorded usage, and coverage. The API breakdown shows recorded managed and
native traffic. Callers are ranked by known spend. Expand a caller to see
its usage and coverage by model and API. Generate it again to incorporate new log events or
rate changes. The dashboard’s Export TSV link downloads the same monthly totals as the CLI. Keep the sibling cost-dashboard.css file next to the report script when installing it. The exported HTML is self-contained. The file includes caller and model labels, so give it the same
access controls as your usage logs.

## Live operator view

The optional [Kubernetes collector](../deploy/cost-ui/collector.py) renders the current UTC month every 30 seconds. It reads router pod logs, persists managed and native usage events by request ID in SQLite, and serves the dashboard on port 8081. The listener defaults to pod loopback. Set `DASHBOARD_BIND_ADDRESS` to the pod IP to serve it through a Service with restricted ingress. Expand a caller to see its provider, models, token counts, audio duration, and estimated costs. Refresh the browser for the latest snapshot.

Use the [matching collector bundle](../deploy/cost-ui/README.md), including
`/app/collector.py` and `/app/spend.py` even with caps disabled.
Run the collector with the report script at `/app/cost-report.py`, its stylesheet and favicon at `/app/cost-dashboard.css` and `/app/favicon.ico`, rates at `/config/prices.json`, and persistent storage at `/data`. Its service account needs pod list and pod log read permissions in the router namespace. Connect through an authorized Kubernetes port-forward. The page shows the last refresh time and returns HTTP 503 when collection is unavailable or stale.
Use a separate transport readiness probe if operators need to see the
explanation through a Service while the report returns 503. Monitor the HTTP
status independently for collection failures.

The dashboard date fields select an inclusive UTC range. The same range can be exported from the CLI using `--dates YYYY-MM-DD YYYY-MM-DD` in place of `--month`.

To enable spending limits, mount a persistent spending directory. Set `SVINCOLO_SPEND_DIR` on the collector, operator editor and router. Mount the directory read-only on the router. Each application and provider may have a soft dashboard warning and a hard threshold for a UTC day, week or month. The router checks recorded, priced spend before dispatch and returns HTTP 402 at the hard threshold. In-flight work can finish and usage collection can lag. Keep the operator editor behind authenticated HTTPS on a restricted network.

## Current event formats

The same report accepts historical usage rows and schema version 2. Version 2
may carry `route`, `route_revision`, `region` and `service_tier`. Add
`--by-route` to group totals by requested alias and revision. Use the same
time window to compare these totals with the standard report. Repricing a
managed response uses the measurement and effective date of each entry in
`attempt_usage` when available. Legacy aggregates that span a pricing
threshold stay unpriced.

A token-priced image event includes separate text and image counts.

```json
{"event":"native_usage","request_id":"image-known","timestamp_s":1793491200,"caller":"quinio","provider":"mock","upstream_model":"cover-v1","surface":"images","attempts":1,"known_attempts":1,"input_tokens":8,"cache_read_input_tokens":0,"cache_creation_input_tokens":0,"output_tokens":0,"image_input_tokens":0,"image_output_tokens":30}
```

An interrupted or unmeasured image has an unknown attempt. Zero here is
a placeholder for an absent measurement.

```json
{"event":"native_usage","request_id":"image-unknown","timestamp_s":1793491201,"caller":"quinio","provider":"mock","upstream_model":"cover-v1","surface":"images","attempts":1,"known_attempts":0,"input_tokens":0,"cache_read_input_tokens":0,"cache_creation_input_tokens":0,"output_tokens":0}
```

For an observed, complete non-token image response, `image_count` can be
priced against an exact `image_size` and `image_quality`. Supply a dated row
such as `{"image_usd_per_unit":[{"size":"1024x1024","quality":"high","usd":"0.012"}]}`.
Never count a requested number as a delivered quantity. Missing dimensions or
rates remain unpriced. Use the optional cache creation rate pair
`cache_creation_5m_input_tokens` and `cache_creation_1h_input_tokens` for
measurements with matching lifetime splits. A dated row can instead use
`variants`, an array of objects with `region`, `service_tier` and `rates`.
Each rates object uses the billing units above. Missing matches remain
unpriced. Optional `source` and `reviewed` fields on the dated row record
where the rates came from and the ISO review date.

## Offline ledger operations

Use the [versioned collector bundle](../deploy/cost-ui/README.md) with
Python 3.11 or later. These equivalent commands run from a source checkout.
The preflight reports routes of an upstream with `disabled = true` as
`disabled`. Add that category to `--fail-on` to reject them as well.
Keep a single writer per ledger. Import complete, unmodified router JSONL,
including the current and previous file across a log rotation.

```sh
python3 scripts/cost-report.py --preflight svincolo.toml --prices prices.json --fail-on missing,future,incompatible
python3 deploy/cost-ui/collector.py import-jsonl --data-dir data --spend-dir spend --prices prices.json previous.jsonl current.jsonl
python3 deploy/cost-ui/collector.py prune --data-dir data --retain-days 90
```

The prune command previews removals unless `--apply` is supplied. Export
closed periods to your own retention store before pruning if later replay
is needed. The dashboard then shows a notice for dates before the last
removal. The current budget windows are protected. The importer sets
freshness from observed events, so repeatedly importing an idle or old file
cannot keep hard caps available indefinitely. Prefer live collection for a
low-traffic service with hard limits. Keep application token quotas in
`token_soft` and `token_hard` on the application policy. They use the same
UTC period as USD caps. Inspect unknown measurements alongside the recorded
token count and allow for publication lag.

## Diagnosing spending limits

```text
router stdout → collector → SQLite → effective prices → usage.json
                               ↘ rendered HTML
limits.json + usage.json → router admission decision
```

The live collector polls approximately every 30 seconds. The browser
snapshot age and the router ledger age use **different timestamps**.
For a successful complete refresh and a ledger recorded at the same instant,
within an active period, the expected states are as follows.

| Age in seconds | Dashboard at request time | Applicable hard limit | Only soft limits |
| --- | --- | --- | --- |
| 90 | Current | Check recorded totals | No cap rejection |
| 91 or 120 | Stale, HTTP 503 | Check recorded totals | No cap rejection |
| 121 | Stale, HTTP 503 | Refuse before dispatch, HTTP 503 | No cap rejection |

- **Missing or malformed limits.json** blocks requests when `SVINCOLO_SPEND_DIR`
  is configured. Verify the mount, reader permissions and policy format first.
- **Stale or unavailable ledger** returns `spend_state_unavailable` with
  `Retry-After: 30` for applicable hard caps. Check the collector, clock,
  current period and whether any recognized usage rows are invalid or
  conflicting. At a calendar boundary a snapshot for the previous window
  can cause this response even if freshly recorded.
- **HTTP 402** reports an active USD or token limit. Check recorded app and
  provider totals, pending reservations, the UTC reset and Retry-After.
  Correct rate coverage or adjust the intended policy through the operator
  workflow. Avoid retrying every second.
- **Invalid price table** keeps the last valid rates of the running collector
  in use, so hard caps stay available. The dashboard and the collector log
  name the faulty entry. After a restart with an invalid table there are no
  rates, and hard caps refuse calls until the file is repaired.
- **Incomplete collection** needs investigation even if the gateway still
  has a recent ledger. Exact duplicate IDs are harmless. Conflicting
  measurements require reconciliation against retained logs. Historical
  gap notices can survive recovery of current collection.

An invalid, conflicting or skipped record stops the ledger from being
published until its day, week and month have ended. List the open issues
with their dates, reconcile them against the retained logs, then resolve
each one by its digest.

```sh
python3 deploy/cost-ui/collector.py issues --data-dir data
python3 deploy/cost-ui/collector.py issues --data-dir data --resolve DIGEST
```

Resolving accepts the recorded totals as they are and does not add missing
spending. Hard caps then rely on these totals from the next poll. In the
collector container use `/app/collector.py` and `/data`.
