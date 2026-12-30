from __future__ import annotations

import json
import pathlib
import queue
import tempfile
import threading
import time
import unittest
import urllib.parse
from typing import Any

from websockets.sync.server import serve

from attos import (
    CustomerStreamCache,
    AttosApiError,
    AttosClient,
    RequestOptions,
    ShadowParityClient,
    StreamConnection,
    WsDisconnectedError,
    create_jsonl_file_sink,
)


class FakeWebSocket:
    def __init__(self, url: str, headers: dict[str, str]) -> None:
        self.url = url
        self.headers = headers
        self.sent: list[dict[str, Any]] = []
        self._inbound: queue.Queue[str | Exception | None] = queue.Queue()
        self.closed = False

    def emit(self, frame: dict[str, Any]) -> None:
        self._inbound.put(json.dumps(frame))

    def send(self, data: str) -> None:
        self.sent.append(json.loads(data))

    def recv(self, timeout: float | None = None) -> str | bytes:
        item = self._inbound.get(timeout=timeout)
        if item is None:
            raise EOFError("socket closed")
        if isinstance(item, Exception):
            raise item
        return item

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            self._inbound.put(None)


def make_snapshot(**overrides: Any) -> dict[str, Any]:
    snap: dict[str, Any] = {
        "recording_id": 7,
        "event_seq": 10,
        "customer_idx": 100,
        "id": "c1",
        "fingerprint": None,
        "stripe_customer_id": None,
        "updated_event_seq": 10,
        "valid_until_ms": None,
        "subscriptions": [],
        "entities": [],
        "grants": [],
        "balances": [
            {
                "feature_idx": 1,
                "feature_id": "api_calls",
                "entity_idx": 0,
                "entity_id": None,
                "local_check_eligible": True,
                "ineligible_reason": None,
                "granted": "100",
                "usage": "0",
                "held": "0",
                "remaining": "100",
            }
        ],
    }
    snap.update(overrides)
    return snap


def wait_until(pred: Any, timeout_s: float = 2.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not pred() and time.monotonic() < deadline:
        time.sleep(0.01)


class ClientTests(unittest.TestCase):
    def test_lazy_ws_cache_ryow_lru_tristate_and_error_decoding(self) -> None:
        http_calls: list[dict[str, Any]] = []
        sockets: list[FakeWebSocket] = []
        now_box = [1_000]

        def mock_transport(
            method: str,
            url: str,
            headers: dict[str, str],
            body_bytes: bytes | None,
            _timeout: float,
        ) -> tuple[int, str]:
            path = "/" + url.split("://", 1)[1].split("/", 1)[1].split("?", 1)[0]
            body = json.loads(body_bytes.decode("utf-8")) if body_bytes else None
            http_calls.append({"method": method, "path": path, "headers": headers, "body": body})

            if path == "/v1/balances.check":
                if body["customer_id"] == "rejected":
                    return 402, json.dumps({"error": "command_rejected", "reason_code": 3003, "detail_code": 7})
                if body["customer_id"] == "rejected_bool":
                    return 400, json.dumps({"error": "command_rejected", "reason_code": True})
                return 200, json.dumps(
                    {
                        "allowed": True,
                        "unlimited": False,
                        "granted": "100",
                        "usage": "0",
                        "remaining": "100",
                        "credit_system_idx": 0,
                        "replayed": False,
                        "event_seq": 11 if body.get("send_event") else 10,
                        "served_by": "replica" if body.get("consistency") == "eventual" else None,
                    }
                )
            if path == "/v1/balances.track":
                return 200, json.dumps(
                    {
                        "credited_feature_idx": 1,
                        "deducted": "15",
                        "remaining_after": "85",
                        "replayed": False,
                        "event_seq": 12,
                    }
                )
            if path == "/v1/customers.get":
                return 200, json.dumps(
                    {
                        "customer_idx": 100,
                        "id": body["id"],
                        "fingerprint": None,
                        "stripe_customer_id": None,
                        "updated_event_seq": 10,
                        "subscriptions": [],
                        "grants": [],
                        "invoices": [
                            {
                                "id": 9,
                                "sub_idx": 1,
                                "invoice_digest_hex": "aa",
                                "stripe_invoice_id": None,
                                "total_amount": "49",
                                "event_seq": 5,
                                "line_items": [],
                            }
                        ],
                    }
                )
            if path == "/v1/billing.attach":
                return 200, json.dumps(
                    {
                        "sub_idx": 1,
                        "intent_id": 2,
                        "status": "active",
                        "customer_revision": 1,
                        "replayed": False,
                        "event_seq": 13,
                    }
                )
            return 404, json.dumps({"error": "not_found", "message": "unknown"})

        def ws_factory(url: str, headers: dict[str, str]) -> FakeWebSocket:
            ws = FakeWebSocket(url, headers)
            sockets.append(ws)
            return ws

        client = AttosClient(
            "http://127.0.0.1:8080",
            api_key="sk_live_test",
            transport=mock_transport,
            now_ms=lambda: now_box[0],
            ws_factory=ws_factory,
            max_customers=2,
            reconnect_base_ms=25,
            reconnect_max_ms=100,
        )
        try:
            first = client.check({"customer_id": "c1", "feature_id": "api_calls", "required": "5"})
            self.assertEqual(first["allowed"], True)
            self.assertEqual(len(http_calls), 1)
            wait_until(lambda: len(sockets) == 1)
            ws = sockets[0]
            self.assertEqual(ws.url, "ws://127.0.0.1:8080/v1/stream")
            self.assertEqual(ws.headers["authorization"], "Bearer sk_live_test")

            ws.emit(
                {
                    "type": "hello",
                    "protocol_version": 1,
                    "org_idx": 1,
                    "env": "live",
                    "recording_id": 7,
                    "event_seq": 10,
                    "max_watched_customers": 10_000,
                }
            )
            ws.emit({"type": "snapshot", "customer": make_snapshot(valid_until_ms=5_000)})
            wait_until(lambda: client.get_cached_customer("c1") is not None)

            hit = client.check({"customer_id": "c1", "feature_id": "api_calls", "required": "100"})
            self.assertEqual(hit.get("served_by"), "cache")
            self.assertEqual(hit["allowed"], True)
            self.assertEqual(len(http_calls), 1)

            client.check(
                {"customer_id": "c1", "feature_id": "api_calls", "required": "1", "send_event": True},
                RequestOptions(idempotency_key="idem-1"),
            )
            self.assertEqual(len(http_calls), 2)
            self.assertEqual(http_calls[1]["headers"]["idempotency-key"], "idem-1")
            self.assertNotIn("consistency", http_calls[1]["body"])
            self.assertNotIn("min_seq", http_calls[1]["body"])

            client.check({"customer_id": "c1", "feature_id": "api_calls", "required": "1"})
            self.assertEqual(len(http_calls), 3)
            self.assertEqual(http_calls[2]["body"]["consistency"], "eventual")
            self.assertEqual(http_calls[2]["body"]["min_seq"], 11)

            client.check(
                {
                    "customer_id": "c1",
                    "feature_id": "api_calls",
                    "required": "1",
                    "send_event": True,
                }
            )
            self.assertEqual(len(http_calls), 4)
            self.assertNotIn("consistency", http_calls[3]["body"])
            self.assertNotIn("min_seq", http_calls[3]["body"])

            client.check(
                {
                    "customer_id": "c1",
                    "feature_id": "api_calls",
                    "required": "1",
                    "consistency": "strong",
                }
            )
            self.assertEqual(len(http_calls), 5)
            self.assertNotIn("min_seq", http_calls[4]["body"])
            self.assertEqual(http_calls[4]["body"]["consistency"], "strong")

            client.track({"customer_id": "c1", "feature_id": "api_calls", "value": "15"})
            self.assertEqual(len(http_calls), 6)
            ws.emit(
                {
                    "type": "snapshot",
                    "customer": make_snapshot(
                        event_seq=12,
                        valid_until_ms=5_000,
                        balances=[
                            {
                                "feature_idx": 1,
                                "feature_id": "api_calls",
                                "entity_idx": 0,
                                "entity_id": None,
                                "local_check_eligible": True,
                                "ineligible_reason": None,
                                "granted": "100",
                                "usage": "15",
                                "held": "0",
                                "remaining": "85",
                            }
                        ],
                    ),
                }
            )
            wait_until(
                lambda: (client.get_cached_customer("c1") or {}).get("event_seq") == 12
            )

            hit_after_track = client.check(
                {"customer_id": "c1", "feature_id": "api_calls", "required": "85"}
            )
            self.assertEqual(hit_after_track.get("served_by"), "cache")
            self.assertEqual(hit_after_track["remaining"], "85")
            self.assertEqual(len(http_calls), 6)

            now_box[0] = 5_000
            client.check({"customer_id": "c1", "feature_id": "api_calls", "required": "1"})
            self.assertEqual(len(http_calls), 7)

            cust_resp = client.get_customer({"id": "c2"})
            self.assertEqual(len(cust_resp["invoices"]), 1)
            self.assertEqual(len(http_calls), 8)

            client.watch(["c3"])
            self.assertEqual(client.cache.watched_ids(), ["c2", "c3"])
            wait_until(
                lambda: any(
                    f.get("type") == "unsubscribe" and f.get("customer_ids") == ["c1"]
                    for f in ws.sent
                )
            )

            # Tri-state free_trial serialization on billing.attach.
            client.attach_billing({"customer_id": "c2", "plan_id": "pro", "mode": "immediate"})
            client.attach_billing(
                {"customer_id": "c2", "plan_id": "pro", "mode": "immediate", "free_trial": None}
            )
            client.attach_billing(
                {
                    "customer_id": "c2",
                    "plan_id": "pro",
                    "mode": "immediate",
                    "free_trial": {"duration_length": 14, "duration_type": "day"},
                }
            )
            self.assertNotIn("free_trial", http_calls[-3]["body"])
            self.assertIn("free_trial", http_calls[-2]["body"])
            self.assertIsNone(http_calls[-2]["body"]["free_trial"])
            self.assertEqual(http_calls[-1]["body"]["free_trial"]["duration_length"], 14)

            with self.assertRaises(AttosApiError) as cm:
                client.check(
                    {
                        "customer_id": "rejected",
                        "feature_id": "api_calls",
                        "required": "1",
                        "consistency": "strong",
                    }
                )
            self.assertEqual(cm.exception.status, 402)
            self.assertEqual(cm.exception.code, "command_rejected")
            self.assertEqual(cm.exception.reason_code, 3003)
            self.assertEqual(cm.exception.detail_code, 7)

            with self.assertRaises(AttosApiError) as cm_bool:
                client.check(
                    {
                        "customer_id": "rejected_bool",
                        "feature_id": "api_calls",
                        "required": "1",
                        "consistency": "strong",
                    }
                )
            self.assertIsNone(cm_bool.exception.reason_code)
        finally:
            client.close()

    def test_chunking_resync_catalog_overflow_and_stale_socket(self) -> None:
        overflow_cache = CustomerStreamCache(max_customers=2)
        added, evicted = overflow_cache.watch(["c_old", "c_keep1", "c_keep2"])
        self.assertEqual(added, ["c_keep1", "c_keep2"])
        self.assertEqual(evicted, [])
        self.assertEqual(overflow_cache.watched_ids(), ["c_keep1", "c_keep2"])

        cache = CustomerStreamCache(max_customers=500)
        cache.watch([f"c_{i}" for i in range(300)])
        sockets: list[FakeWebSocket] = []

        def ws_factory(url: str, headers: dict[str, str]) -> FakeWebSocket:
            ws = FakeWebSocket(url, headers)
            sockets.append(ws)
            return ws

        conn = StreamConnection(
            base_url="https://api.example.com",
            api_key="sk_live_chunk",
            cache=cache,
            ws_factory=ws_factory,
        )
        try:
            conn.ensure_connected()
            wait_until(lambda: len(sockets) == 1 and len(sockets[0].sent) == 2)
            ws = sockets[0]
            self.assertEqual(ws.url, "wss://api.example.com/v1/stream")
            self.assertEqual([len(m["customer_ids"]) for m in ws.sent], [256, 44])

            ws.emit(
                {
                    "type": "hello",
                    "protocol_version": 1,
                    "org_idx": 1,
                    "env": "live",
                    "recording_id": 7,
                    "event_seq": 1,
                    "max_watched_customers": 10_000,
                }
            )
            wait_until(cache.is_connected)

            ws.sent.clear()
            ws.emit({"type": "catalog_changed", "recording_id": 7, "event_seq": 2})
            wait_until(lambda: len(ws.sent) == 2)
            self.assertEqual([len(m["customer_ids"]) for m in ws.sent], [256, 44])

            ws.sent.clear()
            ws.emit(
                {
                    "type": "resync_required",
                    "reason": "replica_unavailable",
                    "recording_id": 7,
                    "event_seq": 2,
                }
            )
            wait_until(lambda: not cache.is_connected())
            self.assertEqual(ws.sent, [])

            ws.emit(
                {
                    "type": "resync_required",
                    "reason": "replica_recovered",
                    "recording_id": 7,
                    "event_seq": 4,
                }
            )
            wait_until(lambda: cache.is_connected() and len(ws.sent) == 2)

            ws.sent.clear()
            conn.send_unsubscribe([f"u_{i}" for i in range(300)])
            self.assertEqual([len(m["customer_ids"]) for m in ws.sent], [256, 44])
            self.assertTrue(all(m["type"] == "unsubscribe" for m in ws.sent))

            conn.close()
            cache.apply_server_frame(
                {
                    "type": "hello",
                    "protocol_version": 1,
                    "org_idx": 1,
                    "env": "live",
                    "recording_id": 7,
                    "event_seq": 6,
                    "max_watched_customers": 10_000,
                }
            )
            conn.handle_text_frame(
                ws,
                json.dumps(
                    {
                        "type": "resync_required",
                        "reason": "replica_unavailable",
                        "recording_id": 7,
                        "event_seq": 6,
                    }
                ),
            )
            self.assertTrue(cache.is_connected())
        finally:
            conn.close()

    def test_real_rfc6455_loopback_auth_header(self) -> None:
        received_auth: list[str | None] = []
        ready = threading.Event()

        def handler(ws: Any) -> None:
            received_auth.append(ws.request.headers.get("authorization"))
            ws.send(
                json.dumps(
                    {
                        "type": "hello",
                        "protocol_version": 1,
                        "org_idx": 1,
                        "env": "sandbox",
                        "recording_id": 1,
                        "event_seq": 1,
                        "max_watched_customers": 10_000,
                    }
                )
            )
            ready.wait(timeout=3.0)

        with serve(handler, "127.0.0.1", 0) as server:
            threading.Thread(target=server.serve_forever, daemon=True).start()
            port = server.socket.getsockname()[1]
            cache = CustomerStreamCache()
            conn = StreamConnection(
                base_url=f"http://127.0.0.1:{port}",
                api_key="sk_test_ws_hdr",
                cache=cache,
            )
            try:
                conn.ensure_connected()
                wait_until(cache.is_connected, timeout_s=3.0)
                self.assertTrue(cache.is_connected())
                self.assertEqual(received_auth, ["Bearer sk_test_ws_hdr"])
            finally:
                ready.set()
                conn.close()
                server.shutdown()

    def test_shadow_parity_client(self) -> None:
        with tempfile.TemporaryDirectory(prefix="attos-parity-py-") as tmpdir:
            trace_path = str(pathlib.Path(tmpdir) / "trace.jsonl")
            parity = ShadowParityClient(
                sink=create_jsonl_file_sink(trace_path),
                id_factory=lambda: "req-fixed",
            )
            try:
                cand_done = threading.Event()
                primary_res: Any = {
                    "allowed": True,
                    "unlimited": False,
                    "granted": "100",
                    "usage": "10",
                    "remaining": "90.0",
                    "credit_system_idx": 0,
                    "replayed": False,
                    "event_seq": 5,
                }

                def slow_candidate_check() -> Any:
                    time.sleep(0.04)
                    cand_done.set()
                    raise AttosApiError(status=503, code="service_unavailable", message="shadow down")

                got = parity.shadow_check(
                    {"customer_id": "c1", "feature_id": "api_calls", "required": "5"},
                    lambda: primary_res,
                    slow_candidate_check,
                )
                self.assertEqual(got, primary_res)
                self.assertFalse(cand_done.is_set())

                parity.shadow_track(
                    {"customer_id": "c1", "feature_id": "api_calls", "value": "5"},
                    lambda: {
                        "credited_feature_idx": 1,
                        "deducted": "5",
                        "remaining_after": "85",
                        "replayed": False,
                        "event_seq": 6,
                    },
                    lambda: {
                        "credited_feature_idx": 1,
                        "deducted": "5",
                        "remaining_after": "85.000",
                        "replayed": False,
                        "event_seq": 6,
                    },
                )

                slow_primary = parity.shadow_track(
                    {"customer_id": "c1", "feature_id": "api_calls", "value": "2"},
                    lambda: (
                        time.sleep(0.02),
                        {
                            "credited_feature_idx": 1,
                            "deducted": "2",
                            "remaining_after": "83",
                            "replayed": False,
                            "event_seq": 7,
                        },
                    )[1],
                    lambda: (_ for _ in ()).throw(RuntimeError("early candidate boom")),
                )
                self.assertEqual(slow_primary["remaining_after"], "83")

                parity.flush()
                lines = pathlib.Path(trace_path).read_text(encoding="utf-8").strip().splitlines()
                records = [json.loads(line) for line in lines]
                self.assertEqual(len(records), 3)

                check_rec = next(r for r in records if r["kind"] == "check")
                self.assertEqual(check_rec["request_id"], "req-fixed")
                self.assertEqual(check_rec["primary"]["allowed"], True)
                self.assertEqual(check_rec["primary"]["remaining"], "90.0")
                self.assertEqual(check_rec["primary"]["status_code"], 200)
                self.assertEqual(check_rec["candidate"]["status_code"], 503)

                track_rec = next(
                    r for r in records if r["kind"] == "track" and r["primary"]["remaining"] == "85"
                )
                self.assertEqual(track_rec["candidate"]["remaining"], "85.000")
                self.assertEqual(track_rec["candidate"]["status_code"], 200)

                early_fail = next(
                    r for r in records if r["kind"] == "track" and r["primary"]["remaining"] == "83"
                )
                self.assertEqual(early_fail["candidate"]["status_code"], 500)

                # >max_workers=4 concurrent candidate futures must flush without pool starvation.
                for i in range(8):
                    parity.shadow_track(
                        {"customer_id": f"c_{i}", "feature_id": "api_calls", "value": "1"},
                        lambda: {
                            "credited_feature_idx": 1,
                            "deducted": "1",
                            "remaining_after": "82",
                            "replayed": False,
                            "event_seq": 8,
                        },
                        lambda: (
                            time.sleep(0.02),
                            {
                                "credited_feature_idx": 1,
                                "deducted": "1",
                                "remaining_after": "82",
                                "replayed": False,
                                "event_seq": 8,
                            },
                        )[1],
                    )
                parity.flush()
                all_lines = pathlib.Path(trace_path).read_text(encoding="utf-8").strip().splitlines()
                self.assertEqual(len(all_lines), 11)

                # Saturation with max_in_flight=1 invokes on_drop without executing dropped candidate.
                gate = threading.Event()
                drops: list[dict[str, Any]] = []
                dropped_cand_ran = threading.Event()
                sat = ShadowParityClient(
                    sink=lambda _line, _rec: None,
                    max_in_flight=1,
                    on_drop=drops.append,
                )
                try:
                    sat.shadow_track(
                        {"customer_id": "s1", "feature_id": "api_calls", "value": "1"},
                        lambda: {
                            "credited_feature_idx": 1,
                            "deducted": "1",
                            "remaining_after": "1",
                            "replayed": False,
                            "event_seq": 1,
                        },
                        lambda: (
                            gate.wait(timeout=2.0),
                            {
                                "credited_feature_idx": 1,
                                "deducted": "1",
                                "remaining_after": "1",
                                "replayed": False,
                                "event_seq": 1,
                            },
                        )[1],
                    )
                    sat.shadow_track(
                        {"customer_id": "s2", "feature_id": "api_calls", "value": "1"},
                        lambda: {
                            "credited_feature_idx": 1,
                            "deducted": "1",
                            "remaining_after": "0",
                            "replayed": False,
                            "event_seq": 2,
                        },
                        lambda: (
                            dropped_cand_ran.set(),
                            {
                                "credited_feature_idx": 1,
                                "deducted": "1",
                                "remaining_after": "0",
                                "replayed": False,
                                "event_seq": 2,
                            },
                        )[1],
                    )
                    gate.set()
                    sat.flush()
                    self.assertEqual(len(drops), 1)
                    self.assertFalse(dropped_cand_ran.is_set())
                finally:
                    gate.set()
                    sat.close()
            finally:
                parity.close()

    def test_leased_track_zero_seq_does_not_advance_min_seq(self) -> None:
        http_calls: list[dict[str, Any]] = []

        def mock_transport(
            _method: str,
            url: str,
            _headers: dict[str, str],
            body: bytes | None,
            _timeout_s: float,
        ) -> tuple[int, str]:
            path = urllib.parse.urlsplit(url).path
            parsed = json.loads(body.decode("utf-8")) if body else {}
            http_calls.append({"path": path, "body": parsed})
            if path == "/v1/balances.track":
                leased = parsed.get("consistency") == "leased" or parsed.get("lease") is True
                if leased:
                    return 200, json.dumps(
                        {
                            "credited_feature_idx": 1,
                            "deducted": "5",
                            "remaining": "95",
                            "remaining_after": "95",
                            "replayed": False,
                            "event_seq": 0,
                            "lease_id": "edge_lease:edge-1:1:1:1:0:1:1",
                            "lease_pending": True,
                            "served_by": "edge_lease",
                        }
                    )
                return 200, json.dumps(
                    {
                        "credited_feature_idx": 1,
                        "deducted": "5",
                        "remaining_after": "90",
                        "replayed": False,
                        "event_seq": 42,
                    }
                )
            if path == "/v1/balances.check":
                return 200, json.dumps(
                    {
                        "allowed": True,
                        "unlimited": False,
                        "granted": "100",
                        "usage": "5",
                        "remaining": "95",
                        "credit_system_idx": 0,
                        "replayed": False,
                        "event_seq": 40,
                        "served_by": "replica",
                    }
                )
            return 404, json.dumps({"error": "not_found", "message": "unknown"})

        client = AttosClient(
            "http://127.0.0.1:8080",
            api_key="sk_live_test",
            transport=mock_transport,
            cache_enabled=False,
        )
        try:
            leased_res = client.track(
                {
                    "customer_id": "c_lease",
                    "feature_id": "api_calls",
                    "value": "5",
                    "consistency": "leased",
                }
            )
            self.assertEqual(leased_res["event_seq"], 0)
            self.assertEqual(leased_res.get("lease_pending"), True)
            self.assertEqual(client.cache.required_min_seq("c_lease"), 0)

            client.check({"customer_id": "c_lease", "feature_id": "api_calls", "required": "1"})
            self.assertNotIn("min_seq", http_calls[1]["body"])

            raft_res = client.track(
                {
                    "customer_id": "c_lease",
                    "feature_id": "api_calls",
                    "value": "5",
                    "consistency": "strong",
                }
            )
            self.assertEqual(raft_res["event_seq"], 42)
            self.assertEqual(client.cache.required_min_seq("c_lease"), 42)

            client.check({"customer_id": "c_lease", "feature_id": "api_calls", "required": "1"})
            self.assertEqual(http_calls[3]["body"]["min_seq"], 42)
            self.assertEqual(http_calls[3]["body"]["consistency"], "eventual")
        finally:
            client.close()

    def test_ws_rpc_multiplexing_concurrency_fallback_and_disconnect_safety(self) -> None:
        http_calls: list[dict[str, Any]] = []
        sockets: list[FakeWebSocket] = []

        def mock_transport(
            method: str,
            url: str,
            headers: dict[str, str],
            body_bytes: bytes | None,
            _timeout: float,
        ) -> tuple[int, str]:
            path = "/" + url.split("://", 1)[1].split("/", 1)[1].split("?", 1)[0]
            body = json.loads(body_bytes.decode("utf-8")) if body_bytes else None
            http_calls.append({"method": method, "path": path, "headers": headers, "body": body})
            if path == "/v1/balances.check":
                return 200, json.dumps(
                    {
                        "allowed": True,
                        "unlimited": False,
                        "granted": "100",
                        "usage": "0",
                        "remaining": "100",
                        "credit_system_idx": 0,
                        "replayed": False,
                        "event_seq": 10,
                        "served_by": "replica",
                    }
                )
            if path == "/v1/balances.track":
                return 200, json.dumps(
                    {
                        "credited_feature_idx": 1,
                        "deducted": "1",
                        "remaining_after": "99",
                        "replayed": False,
                        "event_seq": 15,
                    }
                )
            return 200, json.dumps({"ok": True, "event_seq": 20})

        def ws_factory(url: str, headers: dict[str, str]) -> FakeWebSocket:
            ws = FakeWebSocket(url, headers)
            sockets.append(ws)
            return ws

        client = AttosClient(
            "http://127.0.0.1:8080",
            api_key="sk_live_ws_rpc",
            transport=mock_transport,
            ws_factory=ws_factory,
            eager_connect=True,
            max_customers=16,
        )
        try:
            wait_until(lambda: len(sockets) == 1)
            ws = sockets[0]
            ws.emit(
                {
                    "type": "hello",
                    "protocol_version": 1,
                    "org_idx": 1,
                    "env": "live",
                    "recording_id": 7,
                    "event_seq": 10,
                    "max_watched_customers": 10_000,
                    "rpc_enabled": True,
                    "max_in_flight_requests": 2,
                }
            )
            wait_until(lambda: client._stream is not None and client._stream.is_rpc_ready())

            # 1. Multi-threaded concurrent requests + max_in_flight_requests=2 HTTP overflow.
            results: dict[str, Any] = {}
            errors: list[Exception] = []

            def run_check() -> None:
                try:
                    results["check"] = client.check(
                        {"customer_id": "c1", "feature_id": "api_calls", "required": "5"}
                    )
                except Exception as exc:
                    errors.append(exc)

            def run_track() -> None:
                try:
                    results["track"] = client.track(
                        {"customer_id": "c1", "feature_id": "api_calls", "value": "3"},
                        RequestOptions(idempotency_key="py-idem-1"),
                    )
                except Exception as exc:
                    errors.append(exc)

            t1 = threading.Thread(target=run_check)
            t2 = threading.Thread(target=run_track)
            t1.start()
            t2.start()
            wait_until(lambda: len([m for m in ws.sent if m.get("type") == "request"]) == 2)

            # 3rd concurrent request overflows max_in_flight=2 and uses HTTP immediately.
            overflow = client.check({"customer_id": "c2", "feature_id": "api_calls", "required": "1"})
            self.assertEqual(overflow.get("served_by"), "replica")
            self.assertEqual(len(http_calls), 1)

            req_frames = [m for m in ws.sent if m.get("type") == "request"]
            by_path = {m["path"]: m for m in req_frames}
            self.assertEqual(by_path["/v1/balances.track"]["idempotency_key"], "py-idem-1")

            ws.emit(
                {
                    "type": "response",
                    "id": by_path["/v1/balances.track"]["id"],
                    "status": 200,
                    "body": {
                        "credited_feature_idx": 1,
                        "deducted": "3",
                        "remaining_after": "97",
                        "replayed": False,
                        "event_seq": 14,
                    },
                }
            )
            ws.emit(
                {
                    "type": "response",
                    "id": by_path["/v1/balances.check"]["id"],
                    "status": 200,
                    "body": {
                        "allowed": True,
                        "unlimited": False,
                        "granted": "100",
                        "usage": "0",
                        "remaining": "100",
                        "credit_system_idx": 0,
                        "replayed": False,
                        "event_seq": 10,
                        "served_by": "replica",
                    },
                }
            )
            t1.join(timeout=2.0)
            t2.join(timeout=2.0)
            self.assertEqual(errors, [])
            self.assertEqual(results["check"]["allowed"], True)
            self.assertEqual(results["track"]["remaining_after"], "97")
            self.assertEqual(client.cache.required_min_seq("c1"), 14)

            # 2. command_rejected decoding over WS RPC.
            rej_res: list[Exception] = []

            def run_rej() -> None:
                try:
                    client.track({"customer_id": "c1", "feature_id": "api_calls", "value": "999"})
                except Exception as exc:
                    rej_res.append(exc)

            t_rej = threading.Thread(target=run_rej)
            t_rej.start()
            wait_until(lambda: len([m for m in ws.sent if m.get("type") == "request"]) == 3)
            rej_req = [m for m in ws.sent if m.get("type") == "request"][-1]
            ws.emit(
                {
                    "type": "response",
                    "id": rej_req["id"],
                    "status": 402,
                    "body": {"error": "command_rejected", "reason_code": 3003, "detail_code": 9},
                }
            )
            t_rej.join(timeout=2.0)
            self.assertIsInstance(rej_res[0], AttosApiError)
            err = rej_res[0]
            assert isinstance(err, AttosApiError)
            self.assertEqual(err.status, 402)
            self.assertEqual(err.reason_code, 3003)

            # 3. 429 ws_in_flight_limit triggers HTTP fallback.
            limit_box: list[Any] = []
            t_lim = threading.Thread(
                target=lambda: limit_box.append(
                    client.check({"customer_id": "c1", "feature_id": "api_calls", "required": "1"})
                )
            )
            t_lim.start()
            wait_until(lambda: len([m for m in ws.sent if m.get("type") == "request"]) == 4)
            lim_req = [m for m in ws.sent if m.get("type") == "request"][-1]
            ws.emit(
                {
                    "type": "response",
                    "id": lim_req["id"],
                    "status": 429,
                    "body": {"error": "ws_in_flight_limit", "message": "busy"},
                }
            )
            t_lim.join(timeout=2.0)
            self.assertEqual(limit_box[0]["allowed"], True)
            self.assertEqual(len(http_calls), 2)

            # 4. Oversized frame falls back to HTTP.
            client.check(
                {
                    "customer_id": "c1",
                    "feature_id": "api_calls",
                    "required": "1",
                    "properties": {"big": "x" * (260 * 1024)},
                }
            )
            self.assertEqual(len(http_calls), 3)

            # 5. replica_unavailable disables cache but keeps WS RPC active.
            ws.emit(
                {
                    "type": "resync_required",
                    "reason": "replica_unavailable",
                    "recording_id": 7,
                    "event_seq": 14,
                }
            )
            wait_until(lambda: not client.cache.is_connected())
            self.assertTrue(client._stream.is_rpc_ready())  # type: ignore[union-attr]

            # 6. Mid-flight disconnect safety: read + keyed retry, un-keyed fails closed.
            disc_out: dict[str, Any] = {}
            t_read = threading.Thread(
                target=lambda: disc_out.__setitem__(
                    "read",
                    client.check({"customer_id": "c1", "feature_id": "api_calls", "required": "1"}),
                )
            )
            t_keyed = threading.Thread(
                target=lambda: disc_out.__setitem__(
                    "keyed",
                    client.track(
                        {"customer_id": "c1", "feature_id": "api_calls", "value": "1"},
                        RequestOptions(idempotency_key="py-safe-retry"),
                    ),
                )
            )
            t_read.start()
            t_keyed.start()
            wait_until(lambda: len([m for m in ws.sent if m.get("type") == "request"]) == 6)
            ws.close()
            t_read.join(timeout=2.0)
            t_keyed.join(timeout=2.0)
            self.assertEqual(disc_out["read"]["allowed"], True)
            self.assertEqual(disc_out["keyed"]["event_seq"], 15)
            self.assertEqual(len(http_calls), 5)

            wait_until(lambda: len(sockets) >= 2)
            ws2 = sockets[1]
            ws2.emit(
                {
                    "type": "hello",
                    "protocol_version": 1,
                    "org_idx": 1,
                    "env": "live",
                    "recording_id": 7,
                    "event_seq": 15,
                    "max_watched_customers": 10_000,
                    "rpc_enabled": True,
                }
            )
            wait_until(lambda: client._stream is not None and client._stream.is_rpc_ready())

            unkeyed_err: list[Exception] = []

            def run_unkeyed() -> None:
                try:
                    client.track({"customer_id": "c1", "feature_id": "api_calls", "value": "2"})
                except Exception as exc:
                    unkeyed_err.append(exc)

            t_unkeyed = threading.Thread(target=run_unkeyed)
            t_unkeyed.start()
            wait_until(lambda: len([m for m in ws2.sent if m.get("type") == "request"]) == 1)
            ws2.close()
            t_unkeyed.join(timeout=2.0)
            self.assertIsInstance(unkeyed_err[0], WsDisconnectedError)
            self.assertEqual(len(http_calls), 5)

            # 7. Explicit per-call api_key uses HTTP even when WS RPC is ready.
            wait_until(lambda: len(sockets) >= 3)
            ws3 = sockets[2]
            ws3.emit(
                {
                    "type": "hello",
                    "protocol_version": 1,
                    "org_idx": 1,
                    "env": "live",
                    "recording_id": 7,
                    "event_seq": 15,
                    "max_watched_customers": 10_000,
                    "rpc_enabled": True,
                }
            )
            wait_until(lambda: client._stream is not None and client._stream.is_rpc_ready())
            client.track(
                {"customer_id": "c1", "feature_id": "api_calls", "value": "1"},
                RequestOptions(api_key="sk_override"),
            )
            self.assertEqual(len(http_calls), 6)
            self.assertEqual(http_calls[-1]["headers"]["authorization"], "Bearer sk_override")
        finally:
            client.close()

        # 8. ws_rpc=False keeps RPC on HTTP; cache_enabled=False, ws_rpc=True opens WS RPC only.
        opt_out_sockets: list[FakeWebSocket] = []
        opt_out = AttosClient(
            "http://127.0.0.1:8080",
            api_key="sk_opt_out",
            transport=mock_transport,
            ws_factory=lambda u, h: (opt_out_sockets.append(FakeWebSocket(u, h)) or opt_out_sockets[-1]),
            ws_rpc=False,
            eager_connect=True,
        )
        try:
            wait_until(lambda: len(opt_out_sockets) == 1)
            opt_out_sockets[0].emit(
                {
                    "type": "hello",
                    "protocol_version": 1,
                    "org_idx": 1,
                    "env": "live",
                    "recording_id": 7,
                    "event_seq": 1,
                    "max_watched_customers": 10_000,
                    "rpc_enabled": True,
                }
            )
            before = len(http_calls)
            opt_out.track({"customer_id": "c1", "feature_id": "api_calls", "value": "1"})
            self.assertEqual(len(http_calls), before + 1)
            self.assertFalse(any(m.get("type") == "request" for m in opt_out_sockets[0].sent))
        finally:
            opt_out.close()

        rpc_only_sockets: list[FakeWebSocket] = []
        rpc_only = AttosClient(
            "http://127.0.0.1:8080",
            api_key="sk_rpc_only",
            transport=mock_transport,
            ws_factory=lambda u, h: (rpc_only_sockets.append(FakeWebSocket(u, h)) or rpc_only_sockets[-1]),
            ws_rpc=True,
            cache_enabled=False,
            eager_connect=True,
        )
        try:
            wait_until(lambda: len(rpc_only_sockets) == 1)
            ws_ro = rpc_only_sockets[0]
            ws_ro.emit(
                {
                    "type": "hello",
                    "protocol_version": 1,
                    "org_idx": 1,
                    "env": "live",
                    "recording_id": 7,
                    "event_seq": 1,
                    "max_watched_customers": 10_000,
                    "rpc_enabled": True,
                }
            )
            wait_until(lambda: rpc_only._stream is not None and rpc_only._stream.is_rpc_ready())
            ro_box: list[Any] = []
            t_ro = threading.Thread(
                target=lambda: ro_box.append(
                    rpc_only.track({"customer_id": "c_ro", "feature_id": "api_calls", "value": "2"})
                )
            )
            t_ro.start()
            wait_until(lambda: any(m.get("type") == "request" for m in ws_ro.sent))
            self.assertFalse(any(m.get("type") == "subscribe" for m in ws_ro.sent))
            req_ro = [m for m in ws_ro.sent if m.get("type") == "request"][0]
            ws_ro.emit(
                {
                    "type": "response",
                    "id": req_ro["id"],
                    "status": 200,
                    "body": {
                        "credited_feature_idx": 1,
                        "deducted": "2",
                        "remaining_after": "98",
                        "replayed": False,
                        "event_seq": 50,
                    },
                }
            )
            t_ro.join(timeout=2.0)
            self.assertEqual(ro_box[0]["deducted"], "2")
        finally:
            rpc_only.close()

    def test_real_rfc6455_loopback_ws_rpc(self) -> None:
        stop = threading.Event()
        http_calls: list[str] = []

        def handler(ws: Any) -> None:
            ws.send(
                json.dumps(
                    {
                        "type": "hello",
                        "protocol_version": 1,
                        "org_idx": 1,
                        "env": "sandbox",
                        "recording_id": 1,
                        "event_seq": 1,
                        "max_watched_customers": 10_000,
                        "rpc_enabled": True,
                        "max_in_flight_requests": 64,
                    }
                )
            )
            while not stop.is_set():
                try:
                    raw = ws.recv(timeout=0.1)
                except TimeoutError:
                    continue
                except Exception:
                    break
                msg = json.loads(raw)
                if msg.get("type") == "request":
                    ws.send(
                        json.dumps(
                            {
                                "type": "response",
                                "id": msg["id"],
                                "status": 200,
                                "body": {
                                    "credited_feature_idx": 1,
                                    "deducted": "4",
                                    "remaining_after": "96",
                                    "replayed": False,
                                    "event_seq": 77,
                                },
                            }
                        )
                    )

        def fail_http(*_args: Any) -> tuple[int, str]:
            http_calls.append("called")
            return 500, "{}"

        with serve(handler, "127.0.0.1", 0) as server:
            threading.Thread(target=server.serve_forever, daemon=True).start()
            port = server.socket.getsockname()[1]
            client = AttosClient(
                f"http://127.0.0.1:{port}",
                api_key="sk_test_py_loop_rpc",
                transport=fail_http,
                eager_connect=True,
            )
            try:
                wait_until(
                    lambda: client._stream is not None and client._stream.is_rpc_ready(),
                    timeout_s=3.0,
                )
                res = client.track({"customer_id": "c_loop", "feature_id": "api_calls", "value": "4"})
                self.assertEqual(res["deducted"], "4")
                self.assertEqual(res["event_seq"], 77)
                self.assertEqual(http_calls, [])
            finally:
                stop.set()
                client.close()
                server.shutdown()

    def test_outcome_middleware_decorator_context_manager_and_analytics_methods(self) -> None:
        from attos import OutcomeDeniedError, OutcomeResult, reservation, track_outcome

        calls: list[tuple[str, dict[str, Any], str | None]] = []
        allowed_box = [True]

        def transport(
            _method: str,
            url: str,
            headers: dict[str, str],
            body: bytes | None,
            _timeout_s: float,
        ) -> tuple[int, str]:
            path = urllib.parse.urlsplit(url).path
            parsed = json.loads(body.decode("utf-8")) if body else {}
            calls.append((path, parsed, headers.get("idempotency-key")))
            if path == "/v1/balances.check":
                return 200, json.dumps(
                    {
                        "allowed": allowed_box[0],
                        "unlimited": False,
                        "granted": "100" if allowed_box[0] else "0",
                        "usage": "0",
                        "remaining": "100" if allowed_box[0] else "0",
                        "credit_system_idx": 0,
                        "replayed": False,
                        "event_seq": 0,
                        "served_by": "core",
                    }
                )
            if path == "/v1/balances.reserve":
                return 200, json.dumps(
                    {
                        "lock_id": 7,
                        "credited_feature_idx": 1,
                        "reserved_grant": str(parsed.get("required", "10")),
                        "expires_at_ms": int(parsed.get("expires_at_ms", 0)),
                        "replayed": False,
                        "event_seq": 21,
                    }
                )
            if path == "/v1/balances.track_tokens":
                return 200, json.dumps(
                    {
                        "credited_feature_idx": 1,
                        "deducted": "2",
                        "remaining_after": "98",
                        "replayed": False,
                        "event_seq": 22,
                    }
                )
            if path == "/v1/balances.finalize":
                action = parsed.get("action", "confirm")
                return 200, json.dumps(
                    {
                        "lock_id": 7,
                        "reason": "released" if action == "release" else "confirmed",
                        "credited_feature_idx": 1,
                        "confirmed_grant": "0" if action == "release" else "10",
                        "released_grant": "10" if action == "release" else "0",
                        "replayed": False,
                        "event_seq": 23,
                    }
                )
            return 200, json.dumps({"ok": True, "path": path})

        client = AttosClient(
            "https://api.example.com",
            api_key="sk_test_py_outcome",
            transport=transport,
            cache_enabled=False,
        )
        try:
            @track_outcome(
                client,
                feature_id="ai_credits",
                required="10",
                customer_id=lambda cid: cid,
                lock_key=lambda cid: f"lk_{cid}",
                precheck=True,
            )
            def resolve_ticket(cid: str, *, outcome_ctx: Any) -> OutcomeResult[str]:
                outcome_ctx.track_tokens({"model_id": "gpt-4o", "input_tokens": 50})
                return OutcomeResult(value=f"done:{cid}", override_value="4")

            receipt = resolve_ticket("cust_1")
            self.assertEqual(receipt.value, "done:cust_1")
            self.assertEqual(len(receipt.token_usages), 1)
            self.assertEqual(
                [(p, idem) for p, _, idem in calls],
                [
                    ("/v1/balances.check", None),
                    ("/v1/balances.reserve", "outcome:lk_cust_1:reserve"),
                    ("/v1/balances.track_tokens", "outcome:lk_cust_1:tokens:1"),
                    ("/v1/balances.finalize", "outcome:lk_cust_1:finalize"),
                ],
            )
            self.assertEqual(calls[3][1]["override_value"], "4")

            calls.clear()
            with self.assertRaisesRegex(RuntimeError, "boom"):
                with reservation(
                    client,
                    customer_id="cust_1",
                    feature_id="ai_credits",
                    lock_key="lk_cm",
                    required="5",
                ):
                    raise RuntimeError("boom")
            self.assertEqual(len(calls), 2)
            self.assertEqual(calls[1][1]["action"], "release")

            calls.clear()
            allowed_box[0] = False
            with self.assertRaises(OutcomeDeniedError):
                client.with_reservation(
                    lambda _ctx: "never",
                    customer_id="cust_1",
                    feature_id="ai_credits",
                    lock_key="lk_deny",
                    required="5",
                    precheck=True,
                )
            self.assertEqual(len(calls), 1)

            calls.clear()
            client.upsert_analytics_rates(
                {"rates": [{"kind": "provider_cost", "feature_id": "tokens", "unit_amount": "0.5"}]}
            )
            client.list_analytics_rates({})
            client.query_margin({"from_ms": 1, "to_ms": 2})
            client.query_runway({})
            client.run_backtest({"candidates": []})
            client.preview_change_plan({"customer_id": "c1", "sub_idx": 1, "plan_id": "pro"})
            client.settle_invoice(
                {
                    "customer_id": "c1",
                    "invoice_id": 42,
                    "outcome": "paid",
                    "settlement_rail": "ach",
                    "settlement_reference": "ACH-123",
                }
            )
            client.get_trust_tiers()
            client.set_trust_tiers({"enabled": True, "tiers": []})
            client.receivables({"limit": 10})
            client.list_settlement_providers()
            client.connect_settlement_provider(
                {"provider": "showback", "config": {"auto_settle_showback": True}}
            )
            client.disconnect_settlement_provider({"provider": "showback"})
            client.set_settlement_settings({"default_provider": "stripe"})
            client.set_customer_billing_profile(
                {"customer_id": "c1", "settlement_provider": "invoice_bank"}
            )
            client.export_erp_journal({"from_ms": 0, "to_ms": 1000, "format": "csv"})
            client.get_routing_policy()
            client.set_routing_policy(
                {
                    "policy": {
                        "enabled": True,
                        "objective": "max_net_revenue",
                        "failover_enabled": True,
                        "max_failover_attempts": 2,
                        "default_auth_rate_bps": 9600,
                        "auth_rate_prior_weight": 20,
                        "rules": [],
                        "fee_schedules": [],
                        "fallback_order": ["stripe", "whop", "adyen", "invoice_bank"],
                    }
                }
            )
            client.simulate_routing({"amount": "50", "currency": "USD", "rail": "card"})
            client.routing_savings({"limit": 10})
            client.create_checkout_session(
                {
                    "customer_id": "c1",
                    "mode": "subscription",
                    "plan_id": "pro",
                    "success_url": "https://app.example.com/ok",
                    "cancel_url": "https://app.example.com/cancel",
                }
            )
            client.create_portal_session(
                {"customer_id": "c1", "return_url": "https://app.example.com/billing"}
            )
            client.create_customer_session_token({"customer_id": "c1"})
            client.list_webhooks()
            client.create_webhook(
                {"url": "https://example.com/hook", "events": ["invoice.settled"]}
            )
            client.delete_webhook({"webhook_id": "whk_1"})
            client.list_webhook_deliveries({})
            client.create_adjustment(
                {
                    "customer_id": "c1",
                    "feature_id": "ai_credits",
                    "kind": "credit_memo",
                    "amount": "10",
                    "reason": "SLA credit",
                }
            )
            client.list_adjustments({})
            self.assertEqual(
                [p for p, _, _ in calls],
                [
                    "/v1/analytics.rates.upsert",
                    "/v1/analytics.rates.list",
                    "/v1/analytics.margin",
                    "/v1/analytics.runway",
                    "/v1/analytics.backtest",
                    "/v1/billing.preview_change_plan",
                    "/v1/invoices.settle",
                    "/v1/billing.trust_tiers.get",
                    "/v1/billing.trust_tiers.set",
                    "/v1/analytics.receivables",
                    "/v1/org.settlement.list",
                    "/v1/org.settlement.connect",
                    "/v1/org.settlement.disconnect",
                    "/v1/org.settlement.settings.set",
                    "/v1/customers.billing_profile.set",
                    "/v1/analytics.erp_journal",
                    "/v1/org.routing.get",
                    "/v1/org.routing.set",
                    "/v1/org.routing.simulate",
                    "/v1/analytics.routing_savings",
                    "/v1/billing.checkout_session",
                    "/v1/billing.portal_session",
                    "/v1/customers.session_token",
                    "/v1/org.webhooks.list",
                    "/v1/org.webhooks.create",
                    "/v1/org.webhooks.delete",
                    "/v1/org.webhooks.deliveries",
                    "/v1/billing.adjustments.create",
                    "/v1/billing.adjustments.list",
                ],
            )
        finally:
            client.close()


if __name__ == "__main__":
    unittest.main()
