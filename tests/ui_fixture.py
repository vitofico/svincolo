"""Generate offline browser fixtures with only synthetic data. Run from the repository root."""
from datetime import date, datetime, timezone
from pathlib import Path
import os
import runpy
import shutil
import sys


def main(directory):
    sys.path.insert(0, str(Path("deploy/cost-ui").resolve()))
    os.environ.update(SVINCOLO_SPEND_DIR=str(directory), ALIAS_CALLER="spunto")
    os.environ.pop("SVINCOLO_STATUS_FILE", None)
    os.environ.pop("ALIAS_WORKER_STATUS_FILE", None)
    import spend
    editor_data = runpy.run_path("tests/test_alias_editor.py")
    report = runpy.run_path("tests/test_cost_report.py")
    renderer = runpy.run_path("scripts/cost-report.py")
    spend.initialize()
    spend.atomic("usage.json", {
        "periods": {p: dict(app={"spunto": i * 1_000_000}, provider={}, end=int(datetime(2026, 10, 25, 1, tzinfo=timezone.utc).timestamp()),
                            app_tokens={"spunto": i * 100}, app_unknown={})
                    for i, p in enumerate(spend.PERIODS, 1)}
    })
    editor = editor_data["editor"]
    config = editor_data["CONFIG"]
    for name in ("shopping", "notes"):
        config = editor.edit(config, "create", name, "sol")
    pages = {
        "aliases": editor.page(config, "1"),
        "error": editor.page(config, "1", draft={"action":"budget", "scope":"app", "name":"spunto",
                                                   "soft":"0,250", "period":"week"},
                             error="Ambiguous amount. Use a decimal point.", invalid="soft"),
        "saved": editor.page(config, "1", "Spending cap saved.", target="cap-app-spunto"),
    }
    test = report["CostReportTest"]()
    test.setUp()
    try:
        log = report["jsonl"](*(report["usage"](str(i), caller=f"app-{i:02}", input_tokens=1000,
                                                 provider="cloud" if i < 47 else "unpriced")
                                  for i in range(50)))
        result = test.run_report(log, html=True)
        result.check_returncode()
        pages["report"] = renderer["render_live"](
            result.stdout, date(2026, 11, 1), date(2026, 11, 30), "Last refreshed", False, [],
            "aliases.html", datetime.fromtimestamp(1793491200, timezone.utc))
        pages["stale"] = renderer["render_live"](
            result.stdout, date(2026, 11, 1), date(2026, 11, 30),
            "Collection is stale or incomplete. Snapshot refreshed 2026-11-01 00:00:00 UTC.", True,
            ["Collection problem · current log read: HTTP 403."], "aliases.html",
            datetime.fromtimestamp(1793491200, timezone.utc),
            blocked=["App app-01 reached its month hard cap of $5. New calls are refused until 2026-12-01 00:00 UTC."])
    finally:
        test.doCleanups()
    for name, body in pages.items():
        (directory / f"{name}.html").write_text(body, encoding="utf-8")
    shutil.copy("scripts/favicon.ico", directory)


if __name__ == "__main__":
    main(Path(sys.argv[1]))
