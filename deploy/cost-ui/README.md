# Optional collector bundle

Each release ships `svincolo-collector.tar.gz` with its exact Python tools,
stylesheet, icon, sample inputs and license. Use the same signed release as
the router. This bundle runs with Python 3.11+ and standard-library SQLite.
It does not include or require the alias editor.

## Smoke test without Kubernetes

Extract the bundle into an empty working directory and run these commands
from the directory containing `app/`. Use fresh, disposable data directories.
The input and prices are synthetic. Expect one request, 150 tokens and a
USD 0.0002 estimate at the sample prices.

```sh
python3 -B app/cost-report.py --month 2026-11 --prices config/prices.example.json example.jsonl
python3 -B app/cost-report.py --month 2026-11 --prices config/prices.example.json --html example.jsonl > report.html
python3 -B app/collector.py import-jsonl --data-dir data --spend-dir spend --prices config/prices.example.json example.jsonl
```

Open `report.html`. Run the import a second time with the same paths. The
request ID is retained once in SQLite. An old fixture cannot establish
a fresh live ledger. Never use the sample price table for real traffic.

## Live collector

1. Mount the matching `app/` directory read-only at `/app` and your real dated
   price table at `/config/prices.json`. Mount persistent writable storage at
   `/data` for the database and rendered report. Allow temporary files in
   that directory. Use one collector writer. Keep the service account in the
   router namespace with pod list and pod log read access.
2. With caps enabled, mount a separate persistent directory at `/spend` and
   set `SVINCOLO_SPEND_DIR=/spend` on all participants. Give the collector
   and optional editor write access and mount it read-only on the router.
   Coordinate file ownership when using different containers. The storage
   must support atomic rename and advisory locking.
3. Start `python3 -B /app/collector.py` with the router logs available.
   The collector binds to loopback port 8081 by default. Forward that port
   locally. A successful GET of `/` indicates a current report. A stale or
   incomplete snapshot returns 503. Check the first refresh and
   `usage.json` before enforcing hard limits.
4. Back up the database and policies before upgrading. Keep the volume
   across restarts. Verify one known request and the total before and after
   restarting. A missing earlier kubelet log may leave historical gaps.
   Repair discrepancies from retained logs and confirmed rates, never
   by editing the generated totals.
