# Contributing to Svincolo

Open a pull request with a focused change and the relevant test results.
Run formatting, lint and the locked test suite before requesting review.

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

Sign off each contribution commit with `git commit -s` to certify the
[Developer Certificate of Origin 1.1](https://developercertificate.org/).
The sign-off is a statement about your right to submit the contribution.

Report suspected vulnerabilities using the private channel in
[SECURITY.md](SECURITY.md).
## Local verification

| Change | Command | Environment |
| --- | --- | --- |
| Gateway, config, networking | The three Cargo commands above | rustup with the pinned toolchain and loopback HTTP |
| Collector, dashboard, release and examples | `python3 -B -m unittest discover -s tests -p "test_*.py"` | Python 3.11+, Bash and sha256sum. Build the gateway first to enable binary smoke tests. nginx enables optional reverse-proxy coverage |
| Canary | `python3 scripts/check-canary.py` | Python 3.11+ |
| Python typing | `uv run --no-project --python 3.12 --with ty==1.3.0 python scripts/check-python.py HEAD` | Advisory. Compare a working tree with its commit, or pass a base revision for a branch. Add `--enforce` after the revision to fail on new diagnostics only |
| Local transport | `cargo build --locked --release && python3 scripts/stress-image.py target/release/svincolo` | macOS or Linux with sufficient file descriptors. Linux alone enforces startup and procfs RSS budgets |
| Release transport | Hosted image workflow | Native Linux amd64 and arm64 with Docker BuildKit. Main also runs the ignored full TLS capacity test |

CI compares type diagnostics against the first parent. A shifted line with
the same message in the same file stays in the baseline. Each additional
occurrence gets a location and the job summary shows the delta. Type
diagnostics remain advisory while the existing backlog is triaged.

## Measuring CI changes

Run Verify Svincolo on a feature branch with `gh workflow run verify.yml --ref <branch>`.
Add `-f tls_capacity=true` to exercise the full TLS capacity test on a branch
without publishing a candidate. Use a second commit on the same branch to measure
dependency reuse. Check
that BuildKit reports a cache hit for the dependency build and that the
gateway prints the new revision. Rerunning the same SHA can reuse the whole
image and overstate the improvement.

Compare elapsed time from workflow creation to completion. The Rust and
Python suites share a compiled gateway and run concurrently. Both native
image builds and the dependency checks also run in parallel. On main,
publishing waits for all checks, including TLS capacity on both architectures.
Report main and pull request times separately and exclude scheduled audits.

## Adding one provider or surface

1. Reuse an existing dialect where possible. For a compatible server start
   with `kind = "openai_compatible"`, the provider base URL and a raw chat
   route as in the four-app example. Exercise it with the synthetic upstream
   before opting into a managed profile.
2. Check `src/config.rs` and `src/config/capabilities.rs` for provider defaults,
   surface compatibility, declared capabilities and model pins. Inspect
   `src/catalog.rs` for both model-list families. Test allowed, unsupported,
   hidden and restricted cases in `tests/catalog.rs`.
3. Check `src/server.rs`, `src/upstream.rs` and the managed codecs for path,
   mode, request rewrite, deadline, cancellation and retry ownership.
   Include one successful wire example and an unsupported case that makes
   zero upstream calls. For streaming include a split terminal event and
   disconnect.
4. Update `src/native_usage.rs`, `src/usage_log.rs` and the shared decoder
   in `scripts/cost-report.py` for billing units and unknown usage. Exercise
   the same JSONL in the CLI and `deploy/cost-ui/collector.py`. Include
   pricing, malformed, missing and interrupted usage fixtures.
5. Update [configuration](docs/configuration.md), [client fixtures](docs/tools.md),
   [price examples](docs/cost-report.md) and [release notes](CHANGELOG.md).
   Include any migration and rollback steps under `Unreleased`. If a change
   only affects prose, record “No operator changes.” Keep unrelated
   historical notes under their release heading.
