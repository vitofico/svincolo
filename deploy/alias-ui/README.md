# Optional Kubernetes alias editor

The editor serves `/svincolo/aliases/` on port 8082. Use Python 3.11 or
later, colocate `editor.py` with `scripts/favicon.ico`, and mount the
collector’s `spend.py` beside it when enabling budgets. Expose it only over
a trusted operator network behind HTTPS. The editor uses HTTP Basic
authentication. The digest mount contains the lowercase hex SHA-256 of
the exact UTF-8 username, a colon and the password, without a newline in
the hash input. Grant its service account get and patch on the single
router Secret, which holds `svincolo.toml` and the referenced key files.

Run `python3 editor.py --check` to print the resolved configuration
without accessing Kubernetes. Startup separately checks required mounts.

| Environment variable | Purpose and default |
| --- | --- |
| `ALIAS_NAMESPACE` | Kubernetes namespace, defaults to `svincolo` |
| `ALIAS_SECRET_NAME` | Router Secret, defaults to `svincolo-config` |
| `ALIAS_ACCOUNT_DIR` | Directory with `token` and `ca.crt`, defaults to `/var/run/secrets/kubernetes.io/serviceaccount` |
| `ALIAS_DIGEST_FILE` | Operator digest, defaults to `/run/operator/digest` |
| `ALIAS_ORIGIN` | Comma-separated browser origins permitted for submissions, each as `scheme://host[:port]`, defaults to `http://localhost:8082`. Startup stops on any other form |
| `ALIAS_CALLER` | Application to manage, defaults to the sole caller or `spunto` when several exist. An unmatched name disables alias edits. The page then lists all aliases and the available names |
| `ALIAS_OPERATOR_ID` | Optional non-secret label recorded in operator change events. This describes the instance and cannot identify individual users of a shared login |
| `DASHBOARD_URL` | Dashboard link, defaults to `/` |
| `SVINCOLO_STATUS_FILE` | Optional read-only file shared with one router reporting applied and rejected configuration fingerprints |
| `SVINCOLO_SPEND_DIR` | Optional writable directory shared with the collector for usage and policy files |
| `ALIAS_VERIFIER_ENABLED` | Set to `1` only with the separate verification worker installed. Disabled by default, in which case a key that is present counts as active and is shown as not verified |
| `ALIAS_WORKER_STATUS_FILE` | Optional read-only file containing the worker’s last check time in Unix seconds |

Omitted route lists and `["*"]` grant access to new aliases, too.
Confirm the list of affected applications and APIs in the preview.
Routes with per-API grants or contracts require a configuration edit.
Catalog models with narrowed grants cannot be copied to new aliases.
The primary of an automatic fallback can be retargeted and not removed.
Tier edits use catalog family markers provided by the catalog worker.

Caps of an application or provider that is no longer in the configuration
are listed after the others and can only be removed.

One undo is available in the process that saved the last alias change.
An intervening Secret revision or restart invalidates undo. Changes affect
only the alias, its family marker and the selected app's explicit grant.
Use a single editor replica if undo is required. Saved changes become
effective only when the router accepts a reload.

The log holds one JSON line per change, failure or series of rejected
logins. `operator_change` records the settings before and after a saved alias
or cap in `from` and `to`. `editor_error` gives the HTTP status or error type.
`login_failed` appears at most once a minute with a count and the address
of the last client, which behind a proxy is the proxy. Submitted keys and
credentials are never logged.

The manual **Dashboard browser checks** workflow generates synthetic
offline pages. To run locally with Playwright and its Chromium installed,
run `node tests/ui-browser.cjs` from the repository root.

The tier cards show automatic Managed Chat destinations from
[server.chat_fallbacks](../../docs/durable-jobs.md#automatic-managed-chat-fallback).
Their [Artificial Analysis](https://artificialanalysis.ai/models) Intelligence
Index scores at max effort and input/output list prices are a dated snapshot.
Each score links to the corresponding model page. A different release
shows as unrated until reviewed. These are public measurements and do not
predict application quality or the cost of a particular request.
