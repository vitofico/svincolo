import importlib.util
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    "spend", Path(__file__).resolve().parents[1] / "deploy/cost-ui/spend.py"
)
spend = importlib.util.module_from_spec(spec)
spec.loader.exec_module(spend)


class SpendingTest(unittest.TestCase):
    def test_calendar_boundaries(self):
        now = datetime(2027, 1, 1, 12, tzinfo=timezone.utc)
        periods = spend.windows(now)
        self.assertEqual(periods["week"][0].date().isoformat(), "2026-12-28")
        self.assertEqual(periods["week"][1].date().isoformat(), "2027-01-04")
        self.assertEqual(periods["month"][1].date().isoformat(), "2027-02-01")

    def test_zero_cap_removal_and_concurrent_edits(self):
        with TemporaryDirectory() as tmp, patch.object(spend, "DIR", Path(tmp)):
            spend.initialize()
            rev = spend.revision(spend.read("limits.json"))
            spend.save(rev, "provider", "model-provider", "day", "0", "2.01")
            saved = spend.read("limits.json")
            rule = saved["provider"]["model-provider"]
            self.assertEqual(rule, {"soft": 0, "hard": 2010000, "period": "day"})
            state = {"periods": {"day": {"provider": {"model-provider": 2010000}}}}
            text, refused = next(spend.alerts(saved, state))
            self.assertIn("hard cap", text)
            self.assertTrue(refused)
            with self.assertRaises(ValueError):
                spend.save(rev, "provider", "model-provider", "day", "", "")
            spend.save(spend.revision(saved), "provider", "model-provider", "day", "", "")
            self.assertEqual(spend.read("limits.json")["provider"], {})

    def test_hard_caps_say_until_when_calls_are_refused(self):
        window = {"app": {"quinio": 5_000_000}, "provider": {}, "app_tokens": {"quinio": 10}, "end": 1798761600}
        state = {"periods": {"month": window}}

        def alerts(**cap):
            return list(spend.alerts({"app": {"quinio": {"period": "month", **cap}}, "provider": {}}, state))
        until = "New calls are refused until 2027-01-01 00:00 UTC."
        self.assertEqual(alerts(hard=5_000_000, token_hard=10),
                         [("App quinio reached its month hard cap of $5. " + until, True),
                          ("App quinio reached its month hard token cap of 10. " + until, True)])
        self.assertEqual(alerts(soft=5_000_000), [("App quinio reached its month soft cap of $5.", False)])
        self.assertIn("refused until this cap is raised", alerts(hard=0)[0][0])
        del window["end"]
        self.assertTrue(alerts(hard=1)[0][0].endswith(" New calls are refused."))
