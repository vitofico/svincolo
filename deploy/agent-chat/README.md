# Svincolo agent chat

This optional listener gives tool-using clients one OpenAI Chat Completions
API across Svincolo tiers. It runs separately from the native router so
existing Managed Chat clients retain their original contract. The router
still owns credentials, caller authorization, route mapping, admission,
locality, spending limits and native usage accounting.

## Run

Use Python 3.12 or later. No third-party packages are required. On a
private network, run the listener in a different container from the router.
The listener binds port 8080. Set SVINCOLO_ROUTER to the trusted internal
router's host and port. The default is svincolo:8080. Keep it private,
restrict ingress to agent clients, and restrict egress to DNS and the router.

```sh
SVINCOLO_ROUTER=svincolo:8080 python3 -B server.py
```

The client supplies its own Svincolo caller token as a Bearer token. The
listener needs no keys, database access, service account or upstream
network access. Svincolo must expose each desired tier in the caller's
catalog and grant it a streaming, tool-capable native surface.

Example Hermes configuration for a service named svincolo-chat

```yaml
model:
  provider: custom:svincolo
  default: high
  base_url: http://svincolo-chat:8080/v1
custom_providers:
  - name: svincolo
    base_url: http://svincolo-chat:8080/v1
    key_env: SVINCOLO_TOKEN
    api_mode: chat_completions
    models:
      high: {}
      medium: {}
      low: {}
```

## API contract

- GET /healthz checks listener health. GET /v1/models and GET /v1/models/{tier}
  list the tiers available to the caller.
- POST /v1/chat/completions accepts one choice, text, inline user images,
  client-side function tools, tool results and optional streaming. Send JSON
  with Content-Length. The listener accepts up to 4 MiB per request, up to
  16 MiB per native event stream and six concurrent requests. Native router
  and provider limits still apply.
- The listener resolves the tier before each call and sends its route
  revision as a precondition. A confirmed revision mismatch refreshes once.
  A caller-supplied revision disables switching. The response retains the
  requested tier as model. The x-svincolo-tier and x-svincolo-fallback
  response headers describe the actual selection.
- Native Messages, Responses and raw Chat are eligible in that order.
  Managed Chat and explicitly incompatible routes are excluded. The client
  keeps the transcript and sends the full history, including each tool
  result with its original call ID. The listener discards provider-private
  reasoning and never executes a tool. Text streams immediately. Tool calls
  are emitted only after the model finishes and their arguments are complete.
- The portable subset excludes hosted tools, provider-side continuation,
  private thinking state and structured output. Sampling and reasoning hints
  are not portable. The Messages and Responses adapters use provider defaults.
  Use the main router for native options and structured Managed Chat.

## Failover

The order for high is high, medium, low. A medium request can use low and
a low request can use medium. Choose different providers for those tiers
if provider redundancy matters. Every attempt uses the caller's own token.
Use x-svincolo-no-retry: true to disable failover and revision refresh.

Only confirmed pre-dispatch failures or explicit upstream refusals
(402, 429, 503, 529) can switch tiers. Caller limits, ambiguous transport
errors, and interrupted output are never replayed by this listener. On a
stream failure the client receives an error instead of a successful DONE
marker. The service has no persistent conversation state. The listener
and the native router must both be reachable.

## Test

From the repository root, run the standard-library tests with loopback HTTP.

```sh
python3 -B -m unittest discover -s tests -p test_agent_chat.py
```
