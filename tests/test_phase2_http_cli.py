"""HTTP router and CLI coverage for phase-2 grade receipts, trial, and policy endpoints."""

from __future__ import annotations

import io
import json
import unittest
from contextlib import redirect_stdout

from magnesium_flux_accum.cli import main as cli_main
from magnesium_flux_accum.coordinator import SmeltingCoordinator
from magnesium_flux_accum.http_api import SmeltingRouter
from magnesium_flux_accum.alloy_grade_receipt import generate_multi_grade_taps


WM = 1_700_030_000_000


def _wire_records() -> list[dict]:
    return [r.to_dict() for r in generate_multi_grade_taps(
        count=18, watermark_ms=WM, seed=99, grades=("AZ91D", "AM60B"),
        include_purge_pads=4, include_future=2,
    )]


class TestPhase2HttpApi(unittest.TestCase):
    """Verify the new phase-2 routes and enriched /taps contract over the in-process router."""

    def setUp(self) -> None:
        self.coord = SmeltingCoordinator(":memory:")
        self.router = SmeltingRouter(self.coord)
        self.records = _wire_records()

    def tearDown(self) -> None:
        self.coord.close()

    def test_routes_list_includes_phase2_endpoints(self) -> None:
        _status, body = self.router.dispatch("GET", "/routes")
        paths = {item["path"] for item in body["routes"]}
        for path in (
            "/api/v1/smelting/trial",
            "/api/v1/smelting/grade-parity",
            "/api/v1/smelting/receipt-decision",
        ):
            self.assertIn(path, paths)

    def test_taps_receipt_carries_grades_trial_and_decision(self) -> None:
        req = {
            "commit_key": "http-phase2-001",
            "watermark_ms": WM,
            "records": self.records,
            "receipt_mode": "auto",
            "receipt_context": {
                "now_ms": WM - 120_000,
                "shift_change_at_ms": WM,
            },
            "trial": {
                "rule": {
                    "epoch_version": 2,
                    "flux_clip_norm": 1.6,
                    "oxide_alert_ceiling": 38.0,
                    "decay_factor": 0.72,
                    "step_rate": 0.055,
                    "weight_temp": 12.0,
                }
            },
        }
        status, body = self.router.dispatch(
            "POST", "/api/v1/smelting/taps", json.dumps(req).encode("utf-8")
        )
        self.assertEqual(status, 200, body)
        self.assertFalse(body["idempotent_replay"])
        self.assertTrue(body["multi_grade"])
        self.assertEqual(set(body["alloy_grades"]), {"AZ91D", "AM60B"})
        self.assertEqual(len(body["grade_receipts"]), 2)
        self.assertIn("dosing_advice", body["alloy_grades"]["AZ91D"])
        self.assertEqual(body["receipt_decision"]["decision"], "issue")
        self.assertIn("shift_change_approaching", body["receipt_decision"]["reason_codes"])
        self.assertEqual(body["trial"]["candidate_rule"]["epoch_version"], 2)
        self.assertEqual(body["trial"]["grade_count"], 2)
        self.assertTrue(body["trial"]["trial_digest"])

        # Idempotent replay after the fact returns the same pinned trial receipt.
        status2, body2 = self.router.dispatch(
            "POST", "/api/v1/smelting/taps", json.dumps(req).encode("utf-8")
        )
        self.assertEqual(status2, 200)
        self.assertTrue(body2["idempotent_replay"])
        self.assertEqual(body2["trial"]["trial_digest"], body["trial"]["trial_digest"])

    def test_trial_endpoint_is_pure_and_reproducible(self) -> None:
        req = {
            "watermark_ms": WM,
            "records": self.records,
            "trial_rule": {"epoch_version": 2, "step_rate": 0.05, "flux_clip_norm": 1.5},
        }
        raw = json.dumps(req).encode("utf-8")
        status, body = self.router.dispatch("POST", "/api/v1/smelting/trial", raw)
        self.assertEqual(status, 200, body)
        self.assertEqual(body["active_epoch_version"], 1)
        digest_a = body["trial"]["trial_digest"]

        status_b, body_b = self.router.dispatch("POST", "/api/v1/smelting/trial", raw)
        self.assertEqual(status_b, 200)
        self.assertEqual(body_b["trial"]["trial_digest"], digest_a)

        # The pure trial must not advance production state.
        state = self.coord.get_state()["grad_state"]
        self.assertEqual(state["step_index"], 0)

    def test_grade_parity_endpoint_reports_passed(self) -> None:
        req = {"watermark_ms": WM, "records": self.records}
        status, body = self.router.dispatch(
            "POST", "/api/v1/smelting/grade-parity", json.dumps(req).encode("utf-8")
        )
        self.assertEqual(status, 200, body)
        self.assertTrue(body["passed"], body)
        self.assertTrue(body["purge_digest_identical"])
        self.assertEqual(len(body["per_grade"]), 2)

    def test_receipt_decision_endpoint_scenarios(self) -> None:
        split_req = {"traceability_required": True, "now_ms": 1000, "grade_count": 2}
        status, body = self.router.dispatch(
            "POST",
            "/api/v1/smelting/receipt-decision",
            json.dumps(split_req).encode("utf-8"),
        )
        self.assertEqual(status, 200, body)
        self.assertEqual(body["mode"], "split")
        self.assertIn("split_batch_traceability", body["reason_codes"])
        self.assertIn("basis", body)

        defer_req = {
            "now_ms": 1000,
            "shift_change_at_ms": 9_000_000,
            "complete": False,
            "pending_records": 1,
        }
        status2, body2 = self.router.dispatch(
            "POST",
            "/api/v1/smelting/receipt-decision",
            json.dumps(defer_req).encode("utf-8"),
        )
        self.assertEqual(status2, 200)
        self.assertEqual(body2["decision"], "defer")

    def test_trial_endpoint_requires_records(self) -> None:
        status, body = self.router.dispatch(
            "POST", "/api/v1/smelting/trial", b'{"watermark_ms": 1}'
        )
        self.assertEqual(status, 400)
        self.assertIn("error", body)


class TestPhase2Cli(unittest.TestCase):
    """The grade-trial CLI command emits a passing structured report."""

    def test_cli_grade_trial_command_passes_and_prints_json(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(["grade-trial"])
        self.assertEqual(code, 0)
        data = json.loads(buf.getvalue())
        self.assertTrue(data["passed"], data)
        self.assertTrue(data["grade_equivalence"]["passed"])
        self.assertTrue(data["trial_reproducibility"]["reproduced_after_rollback"])
        self.assertTrue(data["grade_bench"]["linear_memory_ok"])

    def test_cli_phase2_alias_works(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(["phase2"])
        self.assertEqual(code, 0)
        data = json.loads(buf.getvalue())
        self.assertTrue(data["passed"])


if __name__ == "__main__":
    unittest.main()
