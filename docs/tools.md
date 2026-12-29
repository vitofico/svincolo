# Local evaluation and consumer contracts

Use these optional Python 3.11+ tools from the repository root. They use the standard library. The gateway runs independently of them. All commands below use synthetic data.

## Try a client against a loopback mock

Build and run the [four-application example](../deploy/examples/four-apps/svincolo.toml) with the [versioned fixture bundle](../tests/fixtures/clients.json).

```sh
# Terminal 1
python3 scripts/mock-clients.py --port 11435
# Terminal 2
cargo run --locked -- serve --config deploy/examples/four-apps/svincolo.toml
# Terminal 3
curl -fsS http://127.0.0.1:8080/v1/models -H 'Authorization: Bearer example-quinio'
curl -fsS http://127.0.0.1:8080/v1/chat/completions \
  -H 'Authorization: Bearer example-quinio' -H 'Content-Type: application/json' \
  -d '{"model":"writing","messages":[{"role":"user","content":"Synthetic input"}]}'
```

The mock binds to loopback and responds with canned data. It does no inference. Use only synthetic callers and payloads. Select one scenario with `--scenario`.

| Scenario | Behavior |
| --- | --- |
| `success` | Returns fixed chat, Messages, Responses, embeddings, transcription and image results |
| `format-refusal` | Rejects a native JSON schema and accepts the subsequent prompt fallback |
| `url-only` | Returns a URL instead of base64 image data |
| `late-error` | Sends a Responses text delta followed by an SSE error |
| `no-usage` | Omits embedding measurements |
| `timeout` | Returns an upstream 504 |
| `cap` | Returns a synthetic 402 from the upstream. The gateway preserves the upstream origin |
| `repin` | The mock model list advertises search-v2. Changing a gateway pin still requires a configuration edit and reload |

Run all four app-shaped checks against an isolated gateway instance and its own loopback mock. The tests extend the example configuration in a temporary directory, including a dual-surface Anthropic tier, managed Chat and a cloud-labeled embedding destination. No installed application, real provider or cluster is needed.

```sh
cargo build --locked
SVINCOLO_TEST_BIN="$PWD/target/debug/svincolo" python3 -B -m unittest discover -s tests -p test_client_contracts.py -v
python3 -B -m unittest discover -s tests -p test_evaluate.py -v
```

Without a binary the socket tests are skipped. The reload scenario needs Unix signals. For downstream CI, keep the fixture bundle and mock at their original relative paths. The bundle format version is 1.

## Gateway contract

The [OpenAPI 3.1 document](tools-openapi.json) describes Svincolo's paths, request headers, model discovery, multipart upload, [asynchronous jobs](durable-jobs.md#submit-and-retrieve), response metadata and local errors. Provider-specific properties and stream formats remain open. The example uses explicit caller grants. Discovery can omit a callable route, as shown by Quinio's `legacy` alias.

Fetch a page using `?limit=128`. If `svincolo.partial` is true, percent-encode `svincolo.next_after_id` as `after_id` on the next request. Start again if the catalog revision changes or the cursor becomes invalid. Use `before_id` alone to walk backwards. Both model lists support a direct lookup by appending the encoded route ID. Native Messages discovery also returns `has_more`. Older Spunto clients may reject a paged result. Keep visible Messages routes within one page for those clients until their inventory adapter follows cursors.

For a consent-sensitive selection, send `x-svincolo-expect-route-revision` with the approved revision. After a 409 refresh inventory and confirm the new destination before submitting a fresh request. A disconnect, uncertain reach, an upstream timeout or an error after the first response byte can still incur charges. Never reroute automatically in these cases.

### Client recipes

| Consumer | Integration choices |
| --- | --- |
| Quinio | Use the `/v1` base, enable upstream model display and keep a separate `cover` alias requiring `b64_json`. The expanded test uses managed `strict` with `x-svincolo-no-retry: true`, leaving one schema fallback to the client. If the gateway owns fallback, disable format step-down and automatic retries in the client. For a 120-second caller budget, use an upstream timeout below it, e.g. `x-svincolo-timeout-ms: 110000`, or raise the caller timeout above the chosen gateway deadline. |
| Spunto | Merge Chat and Messages rows by ID and revision. Select local routes with `x-svincolo-require-locality: local` on discovery and requests. Sort embeddings by their explicit index after checking the expected indices. For transcription, send named multipart parts `model` and `file` with a filename. |
| Usuals | Use raw vision-capable Chat for image input, separate from `images/generations`. A 1,200,000-character data URL can exceed the 1 MiB managed request ceiling. If managed validation is needed, resize before encoding and check total UTF-8 bytes including base64, text and JSON framing. Keep the gateway deadline inside the 30-second web abort budget. |
| Accapo | Prefer raw Responses, raw Chat or native Messages for agent calls. Keep the image-generation alias and local embedding selection separate. A 409 on embeddings invalidates the selection. Check the embedding space before reusing an existing index. |

A small same-origin browser relay for Usuals can live behind the application's existing authenticated location. This nginx example uses a fixed destination and accepts the calling application's bearer header. The example endpoint in the browser settings is `https://app.example.invalid/ai/v1`.

```nginx
location = /ai/v1/chat/completions {
    client_max_body_size 4m;
    proxy_pass http://127.0.0.1:8080/v1/chat/completions;
    proxy_set_header Authorization $http_authorization;
    proxy_set_header X-Svincolo-Timeout-Ms 25000;
    proxy_set_header Cookie "";
    proxy_next_upstream off;
    proxy_read_timeout 28s;
}
```

## Offline decisions and health

`scripts/evaluate.py` reads one local JSON document from a file or stdin. Output is JSON on stdout. Only the billing commands read additional files, whose paths resolve from the working directory. Use trusted local inputs. This tool cannot submit requests, write router configuration or change live selection.

```sh
python3 scripts/evaluate.py plan tests/fixtures/plan.json
python3 scripts/evaluate.py health tests/fixtures/plan.json
```

Start from the [sample](../tests/fixtures/plan.json). Capture a caller's effective grants, permitted surface, required capabilities and approved revisions. Insert actual model rows from that caller's catalog under the ordered candidates. Supply explicit per-candidate availability and spending decisions and an estimated cost in integer micro-USD. A declared zero is a known free rate. Omit the price when unknown.

* A plan requires `phase="before_send"` and zero attempts. The caller's ordered first eligible model becomes `decision`. Use its ID and exact route revision together for a single call. No decision returns exit 1. Malformed input returns exit 2. A snapshot with a future timestamp or an age beyond `max_age_s` is ineligible.
* A candidate must pass the caller, locality, consent, mode, surface, capability, availability and spending checks. Unknown capabilities never satisfy a required feature. Unknown cost is excluded if weighted or required. Latency and failure weights require fresh observations.
* The advisory `shadow` order uses the weighted sum of estimated micro-USD, mean latency in integer milliseconds and failure rate in basis points. Smaller wins. Equal scores retain operator order. Compare the sample's desktop decision against the lab suggestion. Changing a weight only changes the advisory order among eligible routes.
* Import chronological `at_s`, `latency_ms` and `outcome` per upstream. The last 100 samples within `window_s` (default 300 seconds) drive scoring. A run of `threshold` transport or overload failures (default five) inside that interval opens a cooldown for `cooldown_s` (default 30). Client and input errors are ignored. A success clears the run. The default observes cooldowns only. Set `respect_cooldown` to true to exclude affected candidates. After expiry use a single operator-selected request to verify recovery and import its result. The tool has no distributed recovery lock or synthetic probe.

## Optional application-side routing

Import [RouteClient](../scripts/route_client.py) from the repository root in a Python application. It shares the eligibility checks in `evaluate.plan`. The gateway continues to dispatch explicitly pinned aliases. Installing the gateway alone never enables application routing.

Create one client per caller, ordered group, surface and mode. Retain the instance across requests and share it across worker threads. Configure each alias with an **operator-approved** route revision and an upstream label. Aliases on the same upstream must share the same label. Labels are not URLs or credentials. Read revisions from the caller catalog during operator review and store the approved set separately from live discovery. Copying an updated revision into the approved set automatically would remove the consent check.

The example uses a synchronous embedding request. The application supplies the approved revisions, current discovery rows keyed by alias, integer Unix time of that discovery, availability and budget decisions. `post_once` represents the application's authenticated HTTP adapter for this caller. Disable redirects and SDK or proxy retries and pass the supplied model and headers unchanged. Read the entire response before reporting success.

```python
from scripts.route_client import RouteClient, classify

# Construct once. Both aliases must be explicitly approved for this workload.
routes = RouteClient("reader", {
    "desk": (desk_revision, "desktop"),
    "lab": (lab_revision, "lab-host"),
}, surface="embeddings", mode="raw", locality="local", enforce=True)

def embed(text, catalog, captured_s, available_aliases, affordable_aliases):
    def send(alias, headers):
        status, response_headers, body = post_once(
            "/v1/embeddings", {"model": alias, "input": text}, headers)
        code = body.get("error", {}).get("code") if isinstance(body, dict) else None
        return classify(status, response_headers, code), (status, body)

    return routes.dispatch("reader", catalog=catalog, recorded_at_s=captured_s,
                           available=set(available_aliases),
                           spend_allowed=set(affordable_aliases), send=send)
```

* Use catalog rows visible to the same caller and surface, including every page. The default catalog age limit is 60 seconds. A stale snapshot, changed approved revision, caller mismatch or empty eligible set raises `NoRoute` before invoking the callback. Missing aliases are ineligible. An optional `requires=["vision"]` or similar array rejects unknown and unsupported features. Locality defaults to `local`. Explicit `any` permits approved cloud aliases too.
* Selection happens once, in operator order. The callback receives the selected alias, `x-svincolo-expect-route-revision`, `x-svincolo-no-retry: true` and the local-only header when applicable. Svincolo rechecks caller grants, revision, locality and live caps. A 409 from a racing reload, 402, timeout or any callback exception ends that call. No automatic replay occurs. A later invocation is a new application request.
* `classify` expects case-insensitive or lowercase response headers. A callback returns an outcome and any application result. Use `success` for completed responses, `transport` for failed transfers, `overload` for upstream throttling or overload, or `client_error` and `input_error` for neutral refusals. For SSE, consume the stream and classify terminal failures inside the callback. A returned iterator would record health before the stream finishes. Built-in `TimeoutError` and `ConnectionError` count as transport failures and propagate. Translate other client library errors in the adapter.
* Health enforcement is off by default. Observation continues to send in configured order during cooldown. With `enforce=True`, five transport or overload failures during 300 seconds exclude the affected upstream for 30 seconds. Configure `threshold` (1–100), `window_s` and `cooldown_s` at construction. Neutral errors never count. A successful response clears the failure window. After cooldown one eligible request tests recovery while other threads choose another eligible alias or receive `NoRoute`. Failure restarts cooldown, a neutral result permits a later probe. There are no background calls.
* `routes.health()` exposes bounded, in-memory counts, cooldown reason, remaining seconds and recovery state by operator label. The helper keeps no callback, request content, credentials, response or catalog between requests. State is local to this instance and resets on process restart. It does not coordinate across processes. Application-side budget decisions supplement the gateway's spending caps.

Run `python3 -B -m unittest discover -s tests -p test_route_client.py -v` after building the gateway to exercise the loopback example and concurrent recovery.

## Offline records and simulations

### Compare destination receipts

A receipt records only selected response header values for versioned, destination-level comparison. Use synthetic values in demonstrations. The format deliberately restricts labels and excludes content, endpoint URLs, credentials and unrelated response fields. Do not put sensitive data into route or provider labels.

```sh
python3 scripts/evaluate.py receipt <<'JSON'
{"x-svincolo-route":"writing","x-svincolo-upstream-model":"writing-v1","x-svincolo-provider":"mock","x-svincolo-locality":"local","x-svincolo-route-revision":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
JSON
```

Feed `compare` a JSON object with `old` and `new` receipt objects to get changed fields with both values. It compares destinations only and makes no claims about provider billing.

### Check pin freshness

```sh
python3 scripts/evaluate.py inventory <<'JSON'
{"routes":[{"id":"writing","provider":"mock","upstream_model":"v1"},{"id":"old","provider":"mock","upstream_model":"gone"}],"providers":{"mock":{"available":["v1","v2"],"successors":{"v1":"v2"}}}}
JSON
```

The resulting change list contains old and proposed pins for review. Suggested replacements require an explicit successor mapping and membership in the saved provider inventory. Missing providers and removed models remain visible.

### Replay queue pressure

```sh
python3 scripts/evaluate.py queue <<'JSON'
{"slots":1,"queue_limit":1,"max_wait_ms":10,"jobs":[{"caller":"a","priority":"interactive","arrival_ms":0,"service_ms":12},{"caller":"b","priority":"background","arrival_ms":1,"service_ms":4}]}
JSON
```

Repeat with two slots. The background request now starts immediately. The simulator models one upstream's validated-work queue, favoring interactive work, then fewer active jobs per caller, then arrival order. Input order resolves simultaneous arrivals and expiration wins ties. The result is exact for this discrete trace model. It has no error bound against live scheduler latency, rate or byte gates, uploads, cancellations or concurrent replicas.

### Compare recorded usage with prices and invoices

Supply a JSONL usage file, UTC month and [dated price table](cost-report.md). The tools use the same event decoder and pricing function as the report. Duplicates are counted once. Conflicting records and malformed JSON stop processing.

```sh
python3 scripts/evaluate.py reconcile <<'JSON'
{"month":"2026-12","prices":"prices.json","log":"usage.jsonl","invoice":[{"provider":"mock","model":"writing-v1","usd":"13.00"}]}
JSON
python3 scripts/evaluate.py what-if <<'JSON'
{"month":"2026-12","prices":"prices.json","log":"usage.jsonl","proposed_prices":"next.json","pins":{"writing":{"provider":"mock","model":"writing-v2","surfaces":["chat"]}}}
JSON
```

Reconciliation takes one decimal USD string per provider/model pair for the specified month. It reports billed minus known cost without assigning differences to applications. An absent invoice remains unknown. Unpriced and unknown usage counts may overlap.

What-if comparisons keep measured units and their original billing dates fixed. They separate missing routes, unchanged scope, unsupported surfaces, missing measurements and incompatible rates. Legacy managed calls use the `chat` surface. Model changes can affect tokenization, output length and quality. This comparison estimates price exposure only.
