# Operating Svincolo

Choose the smallest setup that meets your needs. All deployment examples
assume a trusted internal network or loopback.

| Profile | Required components | Persistent inputs and outputs | Capabilities |
| --- | --- | --- | --- |
| Gateway | One Rust binary or its scratch image, upstream models | TOML, optional key files | Routing, discovery, quotas by request rate, queues, structured chat, event stream on stdout |
| Gateway with offline costs | Gateway plus occasional Python 3.11+ command | Retained JSONL and a dated price table | TSV, standalone HTML, price coverage, per-app and per-alias analysis |
| Scheduled local ledger | Offline tools plus a scheduler | SQLite, limits and usage snapshots | Recorded cost and token limits on one host. Monitor freshness before enforcing hard limits |
| Live dashboard | Gateway plus the [collector](../deploy/cost-ui/README.md) in Kubernetes | Persistent SQLite, rates and optional shared spending directory | Periodic refresh, date ranges and budget alerts |
| Optional editor | Separate [editor](../deploy/alias-ui/editor.py), Kubernetes config projection and operator login | Router Secret and optional spending policies | Alias changes and budgets. Staged provider changes also require a separately operated verification worker |

The binary alone never contacts a provider for catalog discovery. Consult
[offline configuration commands](catalog-and-planning.md), [runtime limits](runtime.md)
and [offline client tools](tools.md) for additional options.

## First container on one host

Pull the matching release and use the sample below with a local Ollama
installation. Replace the model ID with an installed local model. On Docker
Desktop the host name normally resolves automatically. The host-gateway
mapping also works on Linux if the host model service listens on an address
reachable from the container. A host service bound exclusively to Linux
loopback needs a different topology, such as a private Docker network with
`base_url = "http://ollama:11434/v1"` and both services joined to that network.

```sh
image=ghcr.io/vitofico/svincolo:stable
docker pull "$image"
folder=$(mktemp -d)
chmod 755 "$folder"
cat > "$folder/svincolo.toml" <<'TOML'
version = 1
[server]
listen = "0.0.0.0:8080"
local_only = true
drain_delay_s = 1
grace_s = 5
[[upstream]]
name = "host"
kind = "ollama"
base_url = "http://host.docker.internal:11434/v1"
[[route]]
name = "low"
upstream = "host"
upstream_model = "llama3.2:3b"
locality = "local"
surfaces = { chat = "raw" }
[[caller]]
name = "demo"
key_file = "demo.key"
routes = ["low"]
TOML
printf 'synthetic-only\n' > "$folder/demo.key"
chmod 644 "$folder/svincolo.toml" "$folder/demo.key"
docker run -d --name svincolo-demo --read-only --stop-timeout 10 \
  --add-host host.docker.internal:host-gateway -p 127.0.0.1:8080:8080 \
  -v "$folder:/config:ro" "$image" serve --config /config/svincolo.toml
docker exec svincolo-demo /svincolo health --url http://127.0.0.1:8080
curl -fsS -H 'Authorization: Bearer synthetic-only' http://127.0.0.1:8080/v1/models
curl -fsS -H 'Authorization: Bearer synthetic-only' -H 'Content-Type: application/json' \
  -d '{"model":"low","messages":[{"role":"user","content":"Hello"}]}' \
  http://127.0.0.1:8080/v1/chat/completions
docker stop svincolo-demo
docker rm svincolo-demo
```

The example key is public test data. Before sharing an installation, give
the process user read access to private files, replace all demo credentials,
and pin the verified version. Mount the whole configuration directory so
atomic replacements become visible.

## systemd user service

Install the binary at `~/.local/bin/svincolo` and place the configuration in
`~/.config/svincolo/svincolo.toml`. Relative key paths use that directory.
The [unit](../deploy/systemd/svincolo.service) validates the config before
startup and stops within the default five-second drain plus 300-second
grace and a ten-second margin. Adjust TimeoutStopSec when increasing either
interval. The service runs while the user manager is active.

```sh
install -Dm644 deploy/systemd/svincolo.service ~/.config/systemd/user/svincolo.service
systemctl --user daemon-reload
systemctl --user enable --now svincolo
systemctl --user reload svincolo
journalctl --user -u svincolo -n 20
```

Reload acknowledges the signal. Check the subsequent log for acceptance or
rejection. A rejected candidate keeps the previous snapshot serving. To
roll back, restore the previous files atomically, reload and verify the
catalog revision. A listen-address change needs a restart.

## Replica sizing and front proxy

Each process owns its counters and token buckets. For a ceiling of 60 RPM,
one process can use 60, three can each use 20, and four including a surge
replica can each use 15. Use floor division against the maximum simultaneous
replicas, including old ones still receiving work. At 61 RPM and four
replicas, 15 each leaves one unused. If the result would be zero, reduce
replicas or coordinate upstream admission separately. A restart can restore
a full burst. Per-process limits and delayed usage snapshots cannot enforce
a strict cluster-wide invoice ceiling.

The [nginx location](../deploy/nginx/svincolo.conf) forwards both native
paths and the OpenAI API without a retry or buffering layer. Keep its body
limit aligned with the server, including multipart overhead. Size
proxy_read_timeout above the expected time to headers or stream idle
interval. The example uses 310 seconds for a 300-second request budget.
For long managed fallback sequences, set a total request budget below the
front proxy and application deadlines. The local nginx smoke test in
[deployment examples](../tests/test_deployment_examples.py) holds back the
second provider event, reads the first, disconnects, and reuses the only
caller slot. It runs when nginx and a test binary are present.

## Replay decisions

Pick one layer to own retries. Disable automatic SDK retries when embedding
the gateway in an application with its own strategy. For a client such as
Quinio that already falls back between schema, JSON object and plain chat,
send `x-svincolo-no-retry: true` to suppress managed format fallback and
repair, or disable the application fallback and let the gateway handle it.

| Observation | Action |
| --- | --- |
| Local 409 with `route_revision_mismatch` | Refresh the catalog and reconfirm destination consent before resubmitting |
| Local 429 or transient 503, `x-svincolo-provider-reached: false`, zero attempts | Honor Retry-After within a finite application deadline. Add jitter and stop after the configured attempt count |
| Local 402 | Check the effective cap, recorded usage, reset time and any pending reservations before resubmitting |
| Validation or capability refusal before dispatch | Correct the request or select another approved route |
| Provider reached, unknown reach, missing metadata, timeout after sending or any partial output | Stop automatic replay. Retain the request ID, verify the original result and seek explicit approval for a new paid request |

A caller disconnect can release the gateway slot while a provider still
bills accepted work. The request ID is a correlation key. Sending it again
does not establish idempotency.

## Credential operations

Use a disposable local configuration and synthetic identifiers to rehearse
these changes. Never log the submitted value. Keep the last accepted files
available to the operator until verification completes.

| Owner and source | Stage and activate | Verify | Roll back and retire |
| --- | --- | --- | --- |
| App owner and router operator, caller file | Add a second line atomically, reload, then move the app | Check discovery separately with both test callers' token versions | Restore the previous app setting if needed. After migration remove the old line and verify its retirement |
| Router operator, provider key file | Stage a replacement outside the active mount, then replace the file atomically and reload | Verify accepted config and the provider's recorded key state | Restore the previous file and reload on failure. Retire the old provider credential only after all serving instances have switched |
| Platform owner, environment key | Update the deployment input and restart the process | Check the new instance's readiness and version before routing work | Restore the previous deployment input, restart and retire the failed candidate |
| Operator and external verification worker, editor | Submit through the authenticated editor and wait for the worker result | Pending is not activation. A rejected submission leaves the previous working key in place | Confirm prior status and investigate the rejection before submitting another candidate |
| Platform owner, extra CA bundle | Stage an overlapping PEM bundle and restart | Verify the expected local TLS fixture and readiness on every replica | Restore the previous bundle and restart. Remove the retired root after migration |

## Local processing checklist

Classify every resolved pin, including the actual host behind a local
runtime. The router enforces the declared locality. Verify the hosting and
network boundary separately before making a user-facing claim.

| Profile | Request path | Metadata and storage | Verification owner |
| --- | --- | --- | --- |
| Local | App → Svincolo → locally hosted weights | Local stdout, optional local SQLite and HTML | Host operator verifies runtime model source, logs and network policy |
| Cloud | App → Svincolo → approved remote provider | Router usage metadata plus provider-side processing | App owner confirms the selected destination, provider policy and consent |
| Mixed | App → Svincolo → explicitly pinned local or cloud destination | Per-route metadata in the chosen collector and its backups | Platform owner verifies each pin and rechecks every repin |

For local-only requests send `x-svincolo-require-locality: local`. For
revision-bound consent also send the expected route revision. Recheck
forwarders, backups and any hosted option on the local runtime when changing
providers. Keep reporting data subject to the same retention policy as
the source logs.
