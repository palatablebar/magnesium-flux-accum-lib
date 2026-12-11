"""Phase-2 tests: multi-alloy-grade receipt isolation, mixed/separate equivalence,
pinned trial calculation with rollback reproducibility, and receipt issuance policy."""

from __future__ import annotations

import concurrent.futures
import threading
import unittest

from magnesium_flux_accum import (
    AlloyGradeReceiptService,
    BatchObservation,
    ReceiptIssuancePolicy,
    ReceiptDecisionContext,
    ShiftReceiptPlanner,
    SmeltingCoordinator,
    generate_multi_grade_taps,
)
from magnesium_flux_accum.crucible_tap_intake import CrucibleTapIntakeService, CrucibleTapRecord
from magnesium_flux_accum.hearth_shard_merge import HearthShardMergeService
from magnesium_flux_accum.smelt_epoch_db import SmeltEpochRule


WM = 1_700_030_000_000
GRADES = ("AZ91D", "AM60B", "AZ92A")
CANDIDATE_RULE = {
    "epoch_version": 2,
    "flux_clip_norm": 1.6,
    "oxide_alert_ceiling": 38.0,
    "decay_factor": 0.72,
    "step_rate": 0.055,
    "weight_temp": 12.0,
}


def _mixed_records() -> list:
    return generate_multi_grade_taps(
        count=30,
        watermark_ms=WM,
        seed=2611,
        grades=GRADES,
        include_purge_pads=6,
        include_future=3,
    )


class TestAlloyGradeEquivalence(unittest.TestCase):
    """The mixed interleaved receipt must equal each grade's separate full batch."""

    def setUp(self) -> None:
        self.service = AlloyGradeReceiptService()
        self.records = _mixed_records()

    def test_service_report_is_passing_with_exact_digest_equality(self) -> None:
        report = self.service.verify_equivalence(self.records, WM, SmeltEpochRule(epoch_version=1))
        self.assertTrue(report.passed, report.to_dict())
        self.assertEqual(report.grades, ("AM60B", "AZ91D", "AZ92A"))
        self.assertTrue(report.purge_pad_excluded)
        for grade in report.per_grade:
            self.assertTrue(grade.digests_identical, grade)
            self.assertEqual(grade.mixed_digest, grade.separate_digest)
            self.assertEqual(grade.max_mean_delta, 0.0)
            self.assertEqual(grade.max_grad_delta, 0.0)
            self.assertEqual(grade.max_weight_delta, 0.0)
            self.assertEqual(grade.mixed_active_count, grade.separate_active_count)
            self.assertGreater(grade.mixed_active_count, 0)

    def test_coordinator_mixed_receipt_matches_fresh_per_grade_coordinators(self) -> None:
        mixed = SmeltingCoordinator(":memory:")
        try:
            receipt = mixed.submit_tap_batch("mixed-interleaved-001", self.records, WM)
            self.assertTrue(receipt["multi_grade"])
            self.assertEqual(set(receipt["grade_order"]), set(GRADES))
            self.assertEqual(receipt["grade_count"], 3)

            for grade in GRADES:
                grade_records = [r for r in self.records if r.alloy_grade == grade]
                standalone = SmeltingCoordinator(":memory:")
                try:
                    separate = standalone.submit_tap_batch(f"separate-{grade}", grade_records, WM)
                    bucket = receipt["alloy_grades"][grade]
                    self.assertEqual(bucket["merged_digest"], separate["merged_digest"])
                    self.assertEqual(bucket["grad_vector"], separate["grad_vector"])
                    self.assertEqual(bucket["flux_weights"], separate["flux_weights"])
                    self.assertEqual(
                        bucket["scaler_stats"]["means"], separate["scaler_stats"]["means"]
                    )
                    self.assertEqual(
                        bucket["scaler_stats"]["stds"], separate["scaler_stats"]["stds"]
                    )
                    self.assertEqual(bucket["active_count"], separate["active_count"])
                    self.assertEqual(bucket["masked_count"], separate["masked_count"])
                    self.assertEqual(
                        bucket["future_quarantined_count"],
                        separate["future_quarantined_count"],
                    )
                    # The per-grade dosing advice is explicitly present and grade-named.
                    advice = bucket["dosing_advice"]
                    self.assertEqual(advice["alloy_grade"], grade)
                    self.assertEqual(advice["ratio_weights"], bucket["flux_weights"])
                finally:
                    standalone.close()
        finally:
            mixed.close()

    def test_purge_and_empty_crucible_rows_never_change_grade_receipts(self) -> None:
        base = self.service.build_mixed_receipts(self.records, WM, SmeltEpochRule(1))
        padded = list(self.records)
        for grade in GRADES:
            padded.append(
                CrucibleTapRecord(
                    tap_id=f"EXTRA-PAD-{grade}",
                    hearth_id="H08",
                    sample_ts_ms=WM - 5,
                    flux_ratio_ppm=1e12,
                    oxide_ppm=1e6,
                    bath_temp_c=1e9,
                    target_dross_delta=99.0,
                    is_purge_pad=True,
                    alloy_grade=grade,
                )
            )
        padded_receipts = self.service.build_mixed_receipts(padded, WM, SmeltEpochRule(1))
        for grade in GRADES:
            self.assertEqual(
                padded_receipts[grade].merged_digest, base[grade].merged_digest
            )
            self.assertEqual(padded_receipts[grade].mean_grad, base[grade].mean_grad)
            self.assertEqual(padded_receipts[grade].flux_weights, base[grade].flux_weights)
            self.assertEqual(
                padded_receipts[grade].active_count, base[grade].active_count
            )

    def test_single_default_grade_bucket_matches_legacy_top_level_receipt(self) -> None:
        single = generate_multi_grade_taps(
            count=12, watermark_ms=WM, seed=7, grades=("AZ91D",),
            include_purge_pads=2, include_future=1,
        )
        coord = SmeltingCoordinator(":memory:")
        try:
            receipt = coord.submit_tap_batch("single-grade-001", single, WM)
            self.assertFalse(receipt["multi_grade"])
            bucket = receipt["alloy_grades"]["AZ91D"]
            self.assertEqual(bucket["merged_digest"], receipt["merged_digest"])
            self.assertEqual(bucket["grad_vector"], receipt["grad_vector"])
            self.assertEqual(bucket["flux_weights"], receipt["flux_weights"])
            self.assertEqual(bucket["scaler_stats"]["means"], receipt["scaler_stats"]["means"])
        finally:
            coord.close()

    def test_exclude_isolated_flag_is_consistent_across_mixed_and_separate(self) -> None:
        records = [
            CrucibleTapRecord("X-A1", "H01", WM - 3000, 1e8 + 10.0, 18.0, 685.0, -0.2, False, "AZ91D"),
            CrucibleTapRecord("X-A2", "H04", WM - 2000, 1e8 + 11.0, 88.0, 686.0, 0.3, False, "AZ91D"),
            CrucibleTapRecord("X-B1", "H01", WM - 2900, 1e8 + 60.0, 24.0, 692.0, -0.1, False, "AM60B"),
            CrucibleTapRecord("X-B2", "H04", WM - 1900, 1e8 + 61.0, 95.0, 693.0, 0.4, False, "AM60B"),
        ]
        mixed = SmeltingCoordinator(":memory:")
        try:
            receipt = mixed.submit_tap_batch(
                "exclude-isolated-mixed", records, WM, exclude_isolated=True
            )
            self.assertEqual(receipt["alloy_grades"]["AZ91D"]["isolated_hearths"], ["H04"])
            self.assertEqual(receipt["alloy_grades"]["AM60B"]["isolated_hearths"], ["H04"])
            for grade in GRADES[:2]:
                standalone = SmeltingCoordinator(":memory:")
                try:
                    separate = standalone.submit_tap_batch(
                        f"exclude-isolated-{grade}",
                        [r for r in records if r.alloy_grade == grade],
                        WM,
                        exclude_isolated=True,
                    )
                    bucket = receipt["alloy_grades"][grade]
                    self.assertEqual(bucket["merged_digest"], separate["merged_digest"])
                    self.assertEqual(bucket["grad_vector"], separate["grad_vector"])
                    self.assertEqual(bucket["flux_weights"], separate["flux_weights"])
                    # The isolated H04 samples are excluded: only H01 contributes.
                    self.assertEqual(bucket["active_count"], 2)
                    self.assertEqual(len(bucket["hearths"]), 1)
                    self.assertEqual(bucket["hearths"][0]["hearth_id"], "H01")
                finally:
                    standalone.close()
        finally:
            mixed.close()

    def test_intake_and_merge_grade_helpers_are_deterministic(self) -> None:
        intake = CrucibleTapIntakeService()
        partitioned = intake.partition_by_alloy_grade(self.records)
        self.assertEqual(tuple(partitioned.keys()), tuple(sorted(GRADES)))
        self.assertEqual(
            intake.partition_by_grade(self.records), intake.partition_by_alloy_grade(self.records)
        )
        active = intake.ingest_batch(self.records, WM).active_records
        scaled = self.service._scaler.transform_records(  # noqa: SLF001 - white-box contract
            active, self.service._scaler.fit_stats(active)  # noqa: SLF001
        )
        verdict = self.service._gate.evaluate_batch(active, SmeltEpochRule(1))  # noqa: SLF001
        grade_maps = HearthShardMergeService().build_alloy_grade_accumulators(scaled, verdict)
        self.assertEqual(set(grade_maps), set(GRADES))
        summaries = HearthShardMergeService().summarize_alloy_grades(grade_maps, 1)
        for grade in GRADES:
            self.assertIn(grade, summaries)
            self.assertGreater(summaries[grade].total_count, 0)


class TestTrialCalculation(unittest.TestCase):
    """Trial runs under a pinned candidate rule; production advice stays unchanged."""

    def setUp(self) -> None:
        self.coord = SmeltingCoordinator(":memory:")
        self.records = _mixed_records()

    def tearDown(self) -> None:
        self.coord.close()

    def test_trial_block_is_pinned_to_candidate_and_production_advice_is_unchanged(self) -> None:
        receipt = self.coord.submit_tap_batch(
            "trial-batch-001", self.records, WM, trial_rule=CANDIDATE_RULE
        )
        trial = receipt["trial"]
        self.assertEqual(trial["candidate_rule"]["epoch_version"], 2)
        self.assertAlmostEqual(trial["candidate_rule"]["step_rate"], 0.055)
        self.assertEqual(trial["grade_count"], 3)
        self.assertTrue(trial["trial_digest"])
        self.assertEqual(len(trial["trial_digest"]), 64)

        # Production receipt fields are still governed by the active epoch v1.
        self.assertEqual(receipt["epoch_version"], 1)
        baseline = self.coord.grade_receipts.build_mixed_receipts(
            self.records, WM, self.coord.db.get_active_rule()
        )
        for grade in GRADES:
            prod = receipt["alloy_grades"][grade]
            self.assertEqual(prod["flux_weights"], list(baseline[grade].flux_weights))
            self.assertEqual(prod["grad_vector"], list(baseline[grade].mean_grad))
            trial_grade = trial["alloy_grades"][grade]
            self.assertNotEqual(
                trial_grade["flux_weights"], prod["flux_weights"],
                f"trial for {grade} must use the candidate rule",
            )

        # The trial is pure: coordinator production controller state advanced exactly once
        # from the real submission and was not additionally stepped by the trial.
        state = self.coord.get_state()["grad_state"]
        self.assertEqual(state["step_index"], 1)

    def test_trial_receipt_reproduces_after_publish_and_rollback(self) -> None:
        first = self.coord.submit_tap_batch(
            "rollback-trial-key", self.records, WM, trial_rule=CANDIDATE_RULE
        )
        digest_before = first["trial"]["trial_digest"]

        published = self.coord.publish_epoch(
            expected_version=1,
            flux_clip_norm=1.6,
            oxide_alert_ceiling=38.0,
            decay_factor=0.72,
            step_rate=0.055,
            weight_temp=12.0,
            reason="new_rule_go_live",
        )
        self.assertEqual(published["rule"]["epoch_version"], 2)
        rolled = self.coord.rollback_epoch(
            target_epoch=1, expected_version=2, reason="concurrent_rollback"
        )
        self.assertEqual(rolled["rule"]["epoch_version"], 1)

        reproduced = self.coord.grade_receipts.reproduce_trial(
            self.records, WM, CANDIDATE_RULE
        )
        self.assertEqual(reproduced.trial_digest, digest_before)

        replayed = self.coord.submit_tap_batch(
            "rollback-trial-key", self.records, WM, trial_rule=CANDIDATE_RULE
        )
        self.assertTrue(replayed["idempotent_replay"])
        self.assertEqual(replayed["trial"]["trial_digest"], digest_before)

        stored = self.coord.db.get_commit("rollback-trial-key")
        self.assertIsNotNone(stored)
        self.assertEqual(
            stored.response_payload["trial"]["trial_digest"], digest_before
        )

    def test_registered_default_trial_rule_is_used_without_per_request_rule(self) -> None:
        coord = SmeltingCoordinator(":memory:", default_trial_rule=CANDIDATE_RULE)
        try:
            receipt = coord.submit_tap_batch("default-trial-key", self.records, WM)
            self.assertEqual(receipt["trial"]["candidate_rule"]["epoch_version"], 2)
            digest_default = receipt["trial"]["trial_digest"]

            registered = coord.register_trial_rule(
                {"epoch_version": 3, "step_rate": 0.04, "flux_clip_norm": 1.2}
            )
            self.assertEqual(registered["trial_rule"]["epoch_version"], 3)
            receipt2 = coord.submit_tap_batch("default-trial-key-2", self.records, WM)
            self.assertEqual(receipt2["trial"]["candidate_rule"]["epoch_version"], 3)

            # Explicit per-request rule still overrides the registered default.
            receipt3 = coord.submit_tap_batch(
                "default-trial-key-3", self.records, WM, trial_rule=CANDIDATE_RULE
            )
            self.assertEqual(receipt3["trial"]["trial_digest"], digest_default)
        finally:
            coord.close()

    def test_concurrent_submissions_during_rollback_all_reproduce_same_trial(self) -> None:
        stop = threading.Event()
        conflicts: list[str] = []

        def rollback_loop() -> None:
            cycles = 0
            while not stop.is_set() and cycles < 6:
                try:
                    active = self.coord.db.get_active_rule()
                    if active.epoch_version == 1:
                        pub = self.coord.publish_epoch(
                            expected_version=1, flux_clip_norm=1.7, oxide_alert_ceiling=40.0,
                            decay_factor=0.8, step_rate=0.06, weight_temp=11.0,
                            reason=f"concurrent-pub-{cycles}",
                        )
                        self.coord.rollback_epoch(
                            target_epoch=1,
                            expected_version=pub["rule"]["epoch_version"],
                            reason="concurrent-rb",
                        )
                        cycles += 1
                except Exception as exc:  # noqa: BLE001 - optimistic conflicts are expected
                    conflicts.append(type(exc).__name__)

        roller = threading.Thread(target=rollback_loop, daemon=True)
        roller.start()

        def submit(i: int) -> str:
            receipt = self.coord.submit_tap_batch(
                f"concurrent-trial-{i}", self.records, WM, trial_rule=CANDIDATE_RULE
            )
            return receipt["trial"]["trial_digest"]

        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            digests = list(pool.map(submit, range(16)))
        stop.set()
        roller.join(timeout=5)

        self.assertEqual(len(set(digests)), 1, digests)
        reproduced = self.coord.grade_receipts.reproduce_trial(
            self.records, WM, CANDIDATE_RULE
        )
        self.assertEqual(reproduced.trial_digest, digests[0])
        # The rollback loop may observe optimistic-lock conflicts under contention;
        # every trial receipt remains reproducible regardless.
        self.assertIsInstance(conflicts, list)


class TestReceiptIssuancePolicy(unittest.TestCase):
    """The system must decide when to issue receipts and record the basis."""

    def setUp(self) -> None:
        self.policy = ReceiptIssuancePolicy()
        self.t0 = 1_700_040_000_000

    def test_near_shift_emits_merged_receipt_early_with_basis(self) -> None:
        decision = self.policy.decide(
            ReceiptDecisionContext(
                now_ms=self.t0,
                shift_change_at_ms=self.t0 + 120_000,
                pending_records=30,
                grade_count=2,
                complete=False,
            )
        )
        self.assertEqual(decision.decision, "issue")
        self.assertEqual(decision.mode, "merged")
        self.assertIn("shift_change_approaching", decision.reason_codes)
        self.assertEqual(decision.basis["ms_to_shift"], 120_000)
        serialized = decision.to_dict()
        self.assertIn("basis", serialized)
        self.assertTrue(serialized["rationale"])
        self.assertEqual(serialized["policy_version"], "shift-receipt-policy/v1")

    def test_shift_reached_flushes_merged(self) -> None:
        decision = self.policy.decide(
            ReceiptDecisionContext(now_ms=self.t0 + 10_000, shift_change_at_ms=self.t0)
        )
        self.assertEqual(decision.mode, "merged")
        self.assertIn("shift_change_reached", decision.reason_codes)

    def test_deviation_review_prefers_split_receipts(self) -> None:
        decision = self.policy.decide(
            ReceiptDecisionContext(
                now_ms=self.t0, pending_records=40, grade_count=2, traceability_required=True
            )
        )
        self.assertEqual(decision.decision, "issue")
        self.assertEqual(decision.mode, "split")
        self.assertIn("split_batch_traceability", decision.reason_codes)

    def test_far_from_shift_incomplete_small_batch_defers_with_deadline(self) -> None:
        decision = self.policy.decide(
            ReceiptDecisionContext(
                now_ms=self.t0,
                shift_change_at_ms=self.t0 + 2 * 3_600_000,
                pending_since_ms=self.t0 - 10_000,
                pending_records=2,
                grade_count=2,
                complete=False,
            )
        )
        self.assertEqual(decision.decision, "defer")
        self.assertEqual(decision.mode, "deferred")
        self.assertIsNotNone(decision.wait_deadline_ms)
        self.assertIn("awaiting_more_micro_batches", decision.reason_codes)

    def test_min_records_and_max_wait_trigger_issue(self) -> None:
        enough = self.policy.decide(
            ReceiptDecisionContext(now_ms=self.t0, complete=False, pending_records=12)
        )
        self.assertEqual(enough.decision, "issue")
        self.assertIn("min_batch_records_reached", enough.reason_codes)

        waited = self.policy.decide(
            ReceiptDecisionContext(
                now_ms=self.t0 + 20 * 60_000,
                pending_since_ms=self.t0,
                complete=False,
                pending_records=1,
            )
        )
        self.assertEqual(waited.decision, "issue")
        self.assertIn("max_wait_window_reached", waited.reason_codes)

    def test_explicit_force_mode_overrides(self) -> None:
        split = self.policy.decide(ReceiptDecisionContext(now_ms=self.t0, force_mode="split"))
        self.assertEqual(split.mode, "split")
        self.assertIn("operator_force_mode", split.reason_codes)
        merged = self.policy.decide(ReceiptDecisionContext(now_ms=self.t0, force_mode="merged"))
        self.assertEqual(merged.mode, "merged")

    def test_invalid_policy_windows_rejected(self) -> None:
        with self.assertRaises(ValueError):
            ReceiptIssuancePolicy(early_window_ms=0)

    def test_coordinator_rejects_unknown_receipt_mode(self) -> None:
        coord = SmeltingCoordinator(":memory:")
        try:
            with self.assertRaises(ValueError):
                coord.submit_tap_batch(
                    "bad-mode-key", _mixed_records()[:2], WM, receipt_mode="by_telepathy"
                )
        finally:
            coord.close()

    def test_shift_planner_early_merged_then_split_review(self) -> None:
        planner = ShiftReceiptPlanner(self.policy)
        observations = [
            BatchObservation("micro-01", self.t0 - 20 * 60_000, 4, 2, ("AZ91D", "AM60B"), False, self.t0),
            BatchObservation("micro-02", self.t0 - 4 * 60_000, 6, 2, ("AZ91D", "AM60B"), False, self.t0),
            BatchObservation(
                "review-03", self.t0 - 3 * 60_000, 5, 1, ("AM60B",), True, self.t0, True
            ),
        ]
        plans = planner.plan(observations, now_ms=self.t0)
        self.assertEqual(len(plans), 2)
        self.assertEqual(plans[0].mode, "merged")
        self.assertEqual(plans[0].commit_keys, ("micro-01", "micro-02"))
        self.assertEqual(plans[1].mode, "split")
        self.assertEqual(plans[1].commit_keys, ("review-03",))
        serialized = [p.to_dict() for p in plans]
        self.assertTrue(all("decision" in p and "basis" in p["decision"] for p in serialized))


class TestPhase2VerificationReport(unittest.TestCase):
    """The coordinator's one-command phase-2 verification must pass end to end."""

    def test_run_phase2_verification_is_green_and_linear(self) -> None:
        coord = SmeltingCoordinator(":memory:")
        try:
            report = coord.run_phase2_verification()
            self.assertTrue(report["passed"], report)
            self.assertTrue(report["grade_equivalence"]["passed"])
            repro = report["trial_reproducibility"]
            self.assertTrue(repro["reproduced_after_rollback"])
            self.assertTrue(repro["idempotent_replay_after_rollback"])
            self.assertTrue(repro["stored_receipt_digest_match"])
            self.assertTrue(repro["production_advice_matches_active_baseline"])
            self.assertTrue(repro["trial_differs_from_production"])
            self.assertTrue(report["grade_bench"]["linear_memory_ok"])
            self.assertLessEqual(report["grade_bench"]["scaling_ratio"], 6.0)
            self.assertEqual(report["policy_scenarios"]["deviation_review_split"]["mode"], "split")
        finally:
            coord.close()


if __name__ == "__main__":
    unittest.main()
