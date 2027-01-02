from __future__ import annotations

import threading
import unittest
from typing import Any

from attos.compat import MetronomeCompatClient, OrbCompatClient
from attos.http import RequestOptions


class _FakeAttos:
    def __init__(self, fail: bool = False) -> None:
        self.calls: list[tuple[str, Any, RequestOptions | None]] = []
        self._fail = fail

    def post_raw(self, path: str, body: Any, opts: RequestOptions | None = None) -> Any:
        self.calls.append((path, body, opts))
        if self._fail:
            raise RuntimeError("shadow offline")
        return {"accepted": 1, "replayed": 0, "failed": 0, "results": []}


class CompatShimTests(unittest.TestCase):
    def test_metronome_cutover_and_shadow_mirror(self) -> None:
        attos = _FakeAttos()
        shim = MetronomeCompatClient(
            attos,
            value_property="tokens",
            customer_id_map={"m1": "acme"},
            feature_id_map={"usage": "ai_tokens"},
        )
        res = shim.ingest([{"customer_id": "m1", "event_type": "usage", "transaction_id": "t1"}])
        self.assertEqual(res["accepted"], 1)
        path, body, opts = attos.calls[0]
        self.assertEqual(path, "/compat/metronome/v1/ingest")
        self.assertEqual(body[0]["customer_id"], "acme")
        self.assertEqual(body[0]["event_type"], "ai_tokens")
        assert opts is not None
        self.assertEqual(opts.headers, {"x-attos-value-property": "tokens"})

        err_seen = threading.Event()
        captured: list[str] = []
        shadow = MetronomeCompatClient(
            _FakeAttos(fail=True),
            primary=lambda evs: {"primary": len(evs)},
            on_shadow_error=lambda e: (captured.append(str(e)), err_seen.set()),
        )
        out = shadow.ingest([{"customer_id": "c", "event_type": "e", "transaction_id": "t2"}])
        self.assertEqual(out, {"primary": 1})
        self.assertTrue(err_seen.wait(timeout=2.0))
        self.assertEqual(captured, ["shadow offline"])

    def test_orb_cutover_remaps_customer_and_event_name(self) -> None:
        attos = _FakeAttos()
        orb = OrbCompatClient(
            attos,
            customer_id_map={"orb_1": "acme"},
            feature_id_map={"req": "api_requests"},
        )
        orb.ingest_events(
            [{"idempotency_key": "k1", "external_customer_id": "orb_1", "event_name": "req"}]
        )
        path, body, _ = attos.calls[0]
        self.assertEqual(path, "/compat/orb/v1/events")
        self.assertEqual(body["events"][0]["external_customer_id"], "acme")
        self.assertEqual(body["events"][0]["event_name"], "api_requests")

        met = MetronomeCompatClient(attos)
        met.ingest([{"customer_id": None, "event_type": None, "transaction_id": "t3"}])
        _, met_body, _ = attos.calls[1]
        self.assertIsNone(met_body[0]["customer_id"])
        self.assertIsNone(met_body[0]["event_type"])

        orb.ingest_events([{"idempotency_key": "k2", "event_name": None}])
        _, orb_body, _ = attos.calls[2]
        self.assertIsNone(orb_body["events"][0]["event_name"])

        orb.ingest_events(
            [{"idempotency_key": "k3", "external_customer_id": "  ", "customer_id": "c_fb"}]
        )
        _, fb_body, _ = attos.calls[3]
        self.assertNotIn("external_customer_id", fb_body["events"][0])
        self.assertEqual(fb_body["events"][0]["customer_id"], "c_fb")


if __name__ == "__main__":
    unittest.main()
