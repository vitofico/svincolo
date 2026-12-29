# Check an application before changing routes

Use the installed binary with the candidate TOML and the key files and environment that the service will use. All three commands run locally. They read configuration inputs without opening a listener or sending model requests. Supply `--config PATH` or set `SVINCOLO_CONFIG`.

```sh
svincolo check --config svincolo.toml
svincolo matrix --config svincolo.toml --json
printf '%s\n' '{"model":"low","messages":[{"role":"user","content":"example"}],"response_format":{"type":"json_object"}}' |
  svincolo plan --config svincolo.toml --caller reader --no-retry --json
```

- **check** uses the server snapshot loader. Exit 0 means the candidate compiled. Exit 78 means the configuration or a referenced file was invalid. Check the warnings for omitted route grants, ineffective queue settings, impossible managed work reservations, unreachable structured modes and fallbacks without `SVINCOLO_DATABASE_URL`. The SHA-256 digest refers to the TOML bytes alone. It can be compared with `applied_config_sha256` in the operator status file. Credentials and listeners are separate operational checks.
- **matrix** shows one row per caller, enabled route and API. Permission includes the caller's surface grant. A callable row also passes global locality. A visible row additionally passes discovery policy. Disabled route names are listed separately. A callable row can still be refused by runtime limits or an unavailable provider. The matrix is for the operator and includes hidden model names.
- **plan** reads one JSON Chat Completions request from standard input. Specify the caller name when caller tokens are configured. It evaluates permission, locality, and managed preparation including schema eligibility. It reports the pinned destination, API, effective token field, possible modes, dropped parameters and an upper bound on attempts. A raw plan leaves validation to the provider. The plan does not evaluate dynamic credit, overload, live spend, provider readiness or actual model quality. `--no-retry` simulates the request header `x-svincolo-no-retry: true`. A rejected plan exits 65. The response omits body text and credentials.

With `chat_fallbacks` configured, all three commands name the second destination by route, provider and upstream model. `check --json` lists them in `chat_fallbacks`. `fallback` appears in the matrix rows of the primary route's chat API and in a plan without `--no-retry`.

Use `--json` on any of these commands for machine-readable output. Syntax errors exit 64. Use `svincolo --version` for the Cargo version and embedded build revision. Local builds without `SVINCOLO_REVISION` at compile time report `unknown`.

## Route grants and migration

The release containing these commands and the earlier default-route deployment revision `265b1ab` interpret an omitted caller route list as permission to use every present and future route. In contrast, the earlier main revision `f08f504` required the field. For a portable configuration, write the intended grants explicitly.

| Caller setting | Earlier main | Current behavior |
| --- | --- | --- |
| Omitted | Invalid | All, with a check warning |
| `routes = []` | Invalid | Invalid |
| `routes = ["*"]` | All | All |
| `routes = ["*", "low"]` | Invalid | Invalid |
| `routes = ["low"]` | Low only | Low only |

To keep an application on a subset of a shared route's endpoints, add `surface_grants` to that caller. Each entry must name a permitted route and a nonempty subset of its enabled surfaces. A grant cannot create a route. Omit a route's entry to keep all its enabled surfaces. A hidden route remains callable when permitted.

## Example with a compatible server

Save the following as `svincolo.toml` and create `reader.key` beside it with a synthetic token for offline checks. The provider and model names are examples. Replace them before serving real requests.

```toml
version = 1

[server]
local_only = true

[[upstream]]
name = "local"
kind = "openai_compatible"
base_url = "http://127.0.0.1:9000/v1"
managed_profile = "prompt"
max_token_field = "max_tokens"

[[route]]
name = "low"
upstream = "local"
upstream_model = "example-small"
locality = "local"
surfaces = { chat = "managed", responses = "raw" }
capabilities = { chat = { vision = false }, responses = { stateful = false, hosted_tools = false } }

[[route]]
name = "high"
upstream = "local"
upstream_model = "example-large"
locality = "local"
surfaces = { chat = "managed" }
capabilities = { chat = { vision = true } }

[[route]]
name = "search"
upstream = "local"
upstream_model = "example-embedding"
locality = "local"
surfaces = { embeddings = "raw" }
embedding = { dimensions = 384, metric = "cosine", space_id = "notes-v1" }

[[caller]]
name = "reader"
key_file = "reader.key"
routes = ["low", "high", "search"]
surface_grants = { low = ["chat"] }

[[contract]]
routes = ["low", "high"]
surface = "chat"
mode = "managed"
requires = ["structured_output"]
```

An optional `[[contract]]` is a startup and reload assertion across active routes. Omit `mode` if either mode is acceptable. Every named capability in `requires` must be explicitly true or derived as true by Svincolo. A missing, disabled or incompatible tier fails the check. Contracts do not change routing or grants.

**Compatible chat.** Raw OpenAI-compatible servers continue to work without a profile. Set `managed_profile = "prompt"` on the upstream to opt into nonstreaming managed chat on selected routes. This profile requires a Chat Completions response with one text choice. It uses standard prompt and completion token usage fields when available. Choose `max_tokens` (default) or `max_completion_tokens` for `max_token_field`. Native structured output is disabled for this profile. For other managed profiles use `["native"]`, `["prompt"]` or `["native", "prompt"]` where supported. Prompt-first ordering cannot fall back to native and is normalized to prompt-only with a warning.

## Model discovery

Both `GET /v1/models` and `GET /anthropic/v1/models` support an optional `limit` from 1 to 128, default 128. Use one of `after_id` or `before_id` to continue in sorted ID order. Cursors must be visible to this caller with the same locality and API filters. Multiple cursors, invalid limits and unknown cursors return 400 `invalid_catalog_page`. Pass IDs as URL-encoded parameter values. A direct `GET /v1/models/{id}` or `GET /anthropic/v1/models/{id}` returns just the model record. Missing, hidden, unauthorized and locality-filtered IDs all return 404 `model_not_found`.

1. Begin with `?limit=128`. Keep the same caller and locality on every page.
2. While `svincolo.partial` is true, use `svincolo.next_after_id` for the next `after_id` query. For reverse traversal, start with `before_id` and use `svincolo.previous_before_id`. These extensions have `svincolo.pagination_version = 1`. The native Messages catalog also exposes `first_id`, `last_id` and `has_more` in the selected traversal direction.
3. Restart from the beginning if `svincolo.revision` changes or a cursor becomes invalid after reload. Stop after a bounded number of restarts. On older builds without continuation fields, mark a partial result as incomplete.

Older Spunto clients that reject `has_more = true` need a caller-visible Messages inventory of at most 128 entries until they can page. Check the matrix before upgrading. Keep `svincolo.api_version = 1` consumers tolerant of additional fields.

Each row retains `surfaces` and `route_revision`. The new `capabilities` object is keyed by visible surface, with true for supported, false for unavailable, and null for unknown or inapplicable. Use `vision`, `tools` and `structured_output` for chat, Messages or Responses. Use `streaming` on any surface except embeddings. Managed chat reports no tools or streaming and supports validated structured output by default. Image generation reports no streaming. Operators can declare model-specific limits and cannot advertise features disabled by the gateway.

On raw Responses routes, explicitly setting `stateful = false` refuses conversation IDs, previous response IDs and `store = true`. Setting `hosted_tools = false` permits only caller-executed function or custom tool types. Omitted constraints preserve passthrough. Other optional capability declarations describe operator expectations for clients and contract checks. They do not transform raw payloads.

For embedding routes, the optional `embedding` table requires positive `dimensions`, a `metric` of `cosine`, `dot_product` or `euclidean`, and an operator-defined `space_id`. Use the same ID only for compatible representations. A change to this declaration updates `capability_revision` independently of the destination precondition. Re-read all three embedding fields before reusing a vector index. Rebuild if any differ or if a previously known field disappears. Keep sending `x-svincolo-expect-route-revision` for consent-sensitive requests. A capability fingerprint is not a request precondition.

This example permits two aliases to share an index only when both declare the same complete embedding contract. It fails closed when an alias loses embedding access.

```python
def check_index(index_model, current_model):
    expected = index_model.get("embedding") or {}
    offered = current_model.get("embedding") or {}
    for key in ("space_id", "dimensions", "metric"):
        if not expected.get(key) or expected[key] != offered.get(key):
            raise ValueError(f"Embedding {key} missing or changed. Rebuild the index.")
```
