from __future__ import annotations

import unittest

from attos import ParityTraceRecord, create_migration_shadow_bridge


class TestMigrationShadowBridge(unittest.TestCase):
    def test_shadow_and_cutover_phases(self) -> None:
        records: list[ParityTraceRecord] = []
        bridge = create_migration_shadow_bridge(
            sink=lambda _line, rec: records.append(rec),
            id_factory=lambda: "req-1",
        )

        legacy_check = {
            "allowed": True,
            "unlimited": False,
            "granted": "100",
            "usage": "10",
            "remaining": "90",
            "event_seq": 1,
        }
        attos_check = {
            "allowed": True,
            "unlimited": False,
            "granted": "100",
            "usage": "12",
            "remaining": "88",
            "event_seq": 2,
        }

        self.assertEqual(bridge.phase, "shadow")
        got = bridge.check(
            {"customer_id": "c1", "feature_id": "api_calls", "required": "1"},
            lambda: legacy_check,
            lambda: attos_check,
        )
        bridge.flush()
        self.assertEqual(got["remaining"], "90")
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["primary"]["remaining"], "90")
        self.assertEqual(records[0]["candidate"]["remaining"], "88")

        legacy_calls = 0

        def legacy_should_skip():
            nonlocal legacy_calls
            legacy_calls += 1
            return legacy_check

        bridge.set_phase("cutover")
        cutover = bridge.check(
            {"customer_id": "c1", "feature_id": "api_calls", "required": "1"},
            legacy_should_skip,
            lambda: attos_check,
        )
        self.assertEqual(cutover["remaining"], "88")
        self.assertEqual(legacy_calls, 0)
        bridge.close()

        rollback_records: list[ParityTraceRecord] = []
        rb = create_migration_shadow_bridge(
            sink=lambda _line, rec: rollback_records.append(rec),
            phase="cutover",
            shadow_legacy_on_cutover=True,
            id_factory=lambda: "req-2",
        )
        got_track = rb.track(
            {"customer_id": "c1", "feature_id": "api_calls", "value": "1"},
            lambda: {"credited_feature_idx": 1, "deducted": "1", "remaining_after": "89", "event_seq": 3},
            lambda: {"credited_feature_idx": 1, "deducted": "1", "remaining_after": "87", "event_seq": 4},
        )
        rb.close()
        self.assertEqual(got_track["remaining_after"], "87")
        self.assertEqual(len(rollback_records), 1)
        self.assertEqual(rollback_records[0]["primary"]["remaining"], "87")
        self.assertEqual(rollback_records[0]["candidate"]["remaining"], "89")

        with self.assertRaises(ValueError):
            create_migration_shadow_bridge(
                sink=lambda _line, _rec: None,
                phase="invalid",  # type: ignore[arg-type]
            )


if __name__ == "__main__":
    unittest.main()
