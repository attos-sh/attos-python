from __future__ import annotations

import json
import unittest
from types import SimpleNamespace

from attos import (
    AttosClient,
    TokenCreditPricing,
    TokenUsage,
    compute_token_credits,
    extract_llm_usage,
    format_quanta,
    meter_llm_call,
    metered_agent_step,
)


class AiMiddlewareTests(unittest.TestCase):
    def test_format_quanta_and_compute_token_credits(self) -> None:
        self.assertEqual(format_quanta(0), "0")
        self.assertEqual(format_quanta(1_500_000_000), "1.5")
        self.assertEqual(format_quanta(-2_000_000_123), "-2.000000123")
        pricing = TokenCreditPricing(
            input_per_million="1000",
            output_per_million="3000",
            cached_input_per_million="200",
            reasoning_per_million="5000",
        )
        self.assertEqual(
            compute_token_credits(TokenUsage(1_000, 2_000, 500, 100), pricing),
            "7.6",
        )

    def test_extract_llm_usage_openai_anthropic_and_dict(self) -> None:
        openai_resp = SimpleNamespace(
            usage=SimpleNamespace(
                prompt_tokens=100,
                completion_tokens=50,
                prompt_tokens_details=SimpleNamespace(cached_tokens=20),
                completion_tokens_details=SimpleNamespace(reasoning_tokens=10),
            )
        )
        self.assertEqual(extract_llm_usage(openai_resp), TokenUsage(100, 50, 20, 10))

        anthropic_resp = {
            "usage": {"input_tokens": 80, "output_tokens": 40, "cache_read_input_tokens": 15}
        }
        self.assertEqual(extract_llm_usage(anthropic_resp), TokenUsage(80, 40, 15, 0))

    def test_meter_llm_call_and_decorator_settle_and_release(self) -> None:
        calls: list[tuple[str, dict]] = []

        def fake_transport(method, url, headers, body, timeout_s):
            path = url.split("api.example.com", 1)[1]
            parsed = json.loads(body) if isinstance(body, (str, bytes)) else (body or {})
            calls.append((path, parsed))
            if path == "/v1/balances.reserve":
                return 200, json.dumps({
                    "lock_id": 1,
                    "reserved_grant": "20",
                    "expires_at_ms": 999999,
                    "replayed": False,
                    "event_seq": 1,
                })
            return 200, json.dumps({
                "lock_id": 1,
                "reason": "confirmed",
                "confirmed_grant": "0",
                "released_grant": "0",
                "replayed": False,
                "event_seq": 2,
            })

        client = AttosClient(
            base_url="https://api.example.com",
            api_key="sk_test",
            cache_enabled=False,
            ws_rpc=False,
            transport=fake_transport,
        )
        pricing = TokenCreditPricing(input_per_million="1000", output_per_million="3000")

        res, _, actual = meter_llm_call(
            client,
            customer_id="ws_1",
            feature_id="ai_credits",
            estimated_credits="20",
            pricing=pricing,
            lock_key="lk_1",
            fn=lambda: {"usage": {"input_tokens": 1_000, "output_tokens": 2_000}},
        )
        self.assertIn("usage", res)
        self.assertEqual(actual, "7")
        self.assertEqual(calls[1][1]["action"], "confirm")
        self.assertEqual(calls[1][1]["override_value"], "7")

        @metered_agent_step(
            client,
            customer_id="ws_1",
            feature_id="ai_credits",
            estimated_credits="10",
            pricing=pricing,
        )
        def failing_step() -> dict:
            raise RuntimeError("boom")

        with self.assertRaises(RuntimeError):
            failing_step()
        self.assertEqual(calls[3][1]["action"], "release")

        # Invalid pricing must fail eagerly before calling reserve.
        calls_before = len(calls)
        with self.assertRaises(ValueError):
            meter_llm_call(
                client,
                customer_id="ws_1",
                feature_id="ai_credits",
                estimated_credits="10",
                pricing=TokenCreditPricing(input_per_million="-5", output_per_million="3000"),
                fn=lambda: {"usage": {"input_tokens": 10, "output_tokens": 10}},
            )
        self.assertEqual(len(calls), calls_before)


if __name__ == "__main__":
    unittest.main()
