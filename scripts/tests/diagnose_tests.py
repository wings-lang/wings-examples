import json
import os
import unittest
from unittest.mock import patch

import diagnose


class DiagnosticTests(unittest.TestCase):
    def test_rejects_untrusted_origin_before_opening_socket(self):
        with patch.dict(os.environ, {}, clear=True):
            for origin in ("http://example.org", "https://example.org", "http://user@127.0.0.1", "http://127.0.0.1/faults"):
                with self.assertRaises(ValueError):
                    diagnose.snapshot(origin)

    def test_limits_rows_and_uses_deltas(self):
        snapshot = dict(completed_messages=4, rejected_messages=0, fault_reports_recorded=1, requests_timed_out=0,
                        queued_messages=1, host_io_inflight=0, requests_active=0, live_actors=2, handlers=[],
                        latencies={key: dict(count=1, sum_ns=20) for key in (
                            "schedule_delay", "execution_slice", "gc_pause", "ask_lifecycle")})
        rows = [dict(actor="Session", handler=str(index), samples=2, sum_ns=index, body="secret") for index in range(8)]
        report = diagnose.compare(snapshot, dict(snapshot, handlers=rows, completed_messages=10))
        self.assertEqual(report["completed_messages"], 6)
        self.assertEqual([row["sum_ns"] for row in report["handlers"]], [7, 6, 5, 4, 3])
        self.assertNotIn("secret", json.dumps(report))
        with self.assertRaises(ValueError):
            diagnose.compare(snapshot, dict(snapshot, completed_messages=0))
