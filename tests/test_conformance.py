from __future__ import annotations

import json
import pathlib
import unittest

from attos import CustomerStreamCache, parse_quanta

_SUITE_CANDIDATES = (
    pathlib.Path(__file__).resolve().parents[1] / "conformance" / "stream-cache.json",
    pathlib.Path(__file__).resolve().parents[2] / "conformance" / "stream-cache.json",
)
SUITE_PATH = next((p for p in _SUITE_CANDIDATES if p.exists()), _SUITE_CANDIDATES[-1])
SUITE = json.loads(SUITE_PATH.read_text(encoding="utf-8"))


class ConformanceTest(unittest.TestCase):
    def test_quanta_cases(self) -> None:
        self.assertEqual(SUITE["version"], 1)
        for raw, expected_scaled in SUITE["quanta_cases"]["valid"]:
            self.assertEqual(parse_quanta(raw), int(expected_scaled), msg=f"valid quanta {raw!r}")
        for bad in SUITE["quanta_cases"]["invalid"]:
            self.assertIsNone(parse_quanta(bad), msg=f"invalid quanta {bad!r}")

    def test_scenarios(self) -> None:
        for scenario in SUITE["scenarios"]:
            with self.subTest(scenario=scenario["name"]):
                cache = CustomerStreamCache(max_customers=scenario["max_customers"])
                for idx, step in enumerate(scenario["steps"]):
                    op = step["op"]
                    ctx = f"{scenario['name']} step[{idx}] ({op})"
                    if op == "frame":
                        cache.apply_server_frame(step["frame"])
                    elif op == "watch":
                        _added, evicted = cache.watch(step["customer_ids"])
                        if "expect_evicted" in step:
                            self.assertEqual(evicted, step["expect_evicted"], ctx)
                    elif op == "watch_range":
                        ids = [f"{step['prefix']}{i}" for i in range(step["count"])]
                        cache.watch(ids)
                    elif op == "mutation":
                        cache.note_mutation_seq(step["customer_id"], step["event_seq"])
                    elif op == "check":
                        got = cache.evaluate_local_check(
                            step["request"],
                            idempotency_key=step.get("idempotency_key"),
                            now_ms=step["now_ms"],
                        )
                        exp = step["expect"]
                        if not exp["hit"]:
                            self.assertIsNone(got, ctx)
                        else:
                            assert got is not None
                            self.assertEqual(got["allowed"], exp["allowed"], ctx)
                            self.assertEqual(got["remaining"], exp["remaining"], ctx)
                            self.assertEqual(got["event_seq"], exp["event_seq"], ctx)
                            self.assertEqual(got.get("served_by"), "cache", ctx)
                    elif op == "get_cached":
                        snap = cache.get_cached_customer(step["customer_id"], step["now_ms"])
                        self.assertEqual(snap is not None, step["expect_hit"], ctx)
                    elif op == "expect_watched":
                        self.assertEqual(cache.watched_ids(), step["customer_ids"], ctx)
                    elif op == "expect_min_seq":
                        self.assertEqual(cache.required_min_seq(step["customer_id"]), step["min_seq"], ctx)
                    elif op == "expect_subscribe_chunks":
                        chunks = cache.subscribe_chunks()
                        self.assertEqual([len(c) for c in chunks], step["sizes"], ctx)
                        self.assertEqual(chunks[0][0], step["first"], ctx)
                        self.assertEqual(chunks[-1][-1], step["last"], ctx)
                    elif op == "disconnect":
                        cache.mark_disconnected()
                    elif op == "expect_reconnect_query":
                        self.assertEqual(cache.reconnect_query(), step["query"], ctx)
                    else:
                        self.fail(f"unknown conformance op: {op}")


if __name__ == "__main__":
    unittest.main()
