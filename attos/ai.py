from __future__ import annotations

import functools
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, TypeVar

from .http import RequestOptions
from .outcome import OutcomeDeniedError
from .quanta import format_quanta, parse_quanta

if TYPE_CHECKING:
    from ._generated import BalancesFinalizeResponse, OverageBehavior
    from .client import AttosClient

_MILLION = 1_000_000
_HALF_MILLION = 500_000
_T = TypeVar("_T")


@dataclass(frozen=True)
class TokenCreditPricing:
    """Exact decimal credit prices per 1,000,000 tokens (zero floating-point math)."""

    input_per_million: str
    output_per_million: str
    cached_input_per_million: str = "0"
    reasoning_per_million: str = "0"


@dataclass(frozen=True)
class TokenUsage:
    input_tokens: int = 0
    output_tokens: int = 0
    cached_input_tokens: int = 0
    reasoning_tokens: int = 0


def _parse_rate(raw: str, label: str) -> int:
    parsed = parse_quanta(raw.strip())
    if parsed is None or parsed < 0:
        raise ValueError(f"{label} must be a non-negative decimal string (got {raw!r})")
    return parsed


def _check_tokens(value: int, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{label} must be a non-negative int (got {value!r})")
    return value


def _parse_pricing(pricing: TokenCreditPricing) -> tuple[int, int, int, int]:
    return (
        _parse_rate(pricing.input_per_million, "input_per_million"),
        _parse_rate(pricing.output_per_million, "output_per_million"),
        _parse_rate(pricing.cached_input_per_million, "cached_input_per_million"),
        _parse_rate(pricing.reasoning_per_million, "reasoning_per_million"),
    )


def compute_token_credits(usage: TokenUsage, pricing: TokenCreditPricing) -> str:
    """Compute exact 10^9-scaled credits for token counts, rounded half-up."""
    in_tok = _check_tokens(usage.input_tokens, "input_tokens")
    out_tok = _check_tokens(usage.output_tokens, "output_tokens")
    cached_tok = _check_tokens(usage.cached_input_tokens, "cached_input_tokens")
    reason_tok = _check_tokens(usage.reasoning_tokens, "reasoning_tokens")

    in_rate, out_rate, cached_rate, reason_rate = _parse_pricing(pricing)

    total_scaled = (
        in_tok * in_rate
        + out_tok * out_rate
        + cached_tok * cached_rate
        + reason_tok * reason_rate
    )
    rounded_quanta = (total_scaled + _HALF_MILLION) // _MILLION
    return format_quanta(rounded_quanta)


def _get_field(obj: Any, key: str) -> Any:
    if obj is None:
        return None
    if isinstance(obj, dict):
        return obj.get(key)
    return getattr(obj, key, None)


def _as_non_neg_int(val: Any) -> int:
    if isinstance(val, bool) or not isinstance(val, int) or val < 0:
        return 0
    return val


def extract_llm_usage(response: Any) -> TokenUsage:
    """Extract normalized token counts from OpenAI, Anthropic, or dict LLM responses."""
    usage = _get_field(response, "usage")
    if usage is None:
        usage = response

    input_tokens = _get_field(usage, "input_tokens")
    if input_tokens is None:
        input_tokens = _get_field(usage, "prompt_tokens")

    output_tokens = _get_field(usage, "output_tokens")
    if output_tokens is None:
        output_tokens = _get_field(usage, "completion_tokens")

    cached = _get_field(usage, "cached_input_tokens")
    if cached is None:
        cached = _get_field(usage, "cache_read_input_tokens")
    if cached is None:
        cached = _get_field(_get_field(usage, "prompt_tokens_details"), "cached_tokens")

    reasoning = _get_field(usage, "reasoning_tokens")
    if reasoning is None:
        reasoning = _get_field(_get_field(usage, "completion_tokens_details"), "reasoning_tokens")

    return TokenUsage(
        input_tokens=_as_non_neg_int(input_tokens),
        output_tokens=_as_non_neg_int(output_tokens),
        cached_input_tokens=_as_non_neg_int(cached),
        reasoning_tokens=_as_non_neg_int(reasoning),
    )


def meter_llm_call(
    client: AttosClient,
    *,
    customer_id: str,
    feature_id: str,
    estimated_credits: str,
    pricing: TokenCreditPricing,
    fn: Callable[[], _T],
    entity_id: str | None = None,
    lock_key: str | None = None,
    ttl_ms: int = 60_000,
    overage_behavior: OverageBehavior = "cap_or_reject",
    precheck: bool = False,
) -> tuple[_T, BalancesFinalizeResponse, str]:
    """Reserve credits before an LLM call, settle exact token usage, and release on error."""
    _parse_pricing(pricing)
    key = lock_key or f"llm_{uuid.uuid4().hex}"
    if precheck:
        chk = client.check(
            {
                "customer_id": customer_id,
                "entity_id": entity_id,
                "feature_id": feature_id,
                "required": estimated_credits,
                "overage_behavior": overage_behavior,
            }
        )
        if not chk["allowed"]:
            raise OutcomeDeniedError(chk)

    client.reserve(
        {
            "customer_id": customer_id,
            "entity_id": entity_id,
            "feature_id": feature_id,
            "lock_key": key,
            "required": estimated_credits,
            "expires_at_ms": int(time.time() * 1000) + ttl_ms,
            "on_timeout": "release",
            "overage_behavior": overage_behavior,
        },
        RequestOptions(idempotency_key=f"reserve:{key}"),
    )

    try:
        result = fn()
        usage = extract_llm_usage(result)
        actual_credits = compute_token_credits(usage, pricing)
    except BaseException:
        try:
            client.finalize(
                {
                    "customer_id": customer_id,
                    "lock_key": key,
                    "action": "release",
                },
                RequestOptions(idempotency_key=f"finalize:{key}"),
            )
        except Exception:
            pass
        raise

    finalization = client.finalize(
        {
            "customer_id": customer_id,
            "lock_key": key,
            "action": "confirm",
            "override_value": actual_credits,
        },
        RequestOptions(idempotency_key=f"finalize:{key}"),
    )
    return result, finalization, actual_credits


def metered_agent_step(
    client: AttosClient,
    *,
    customer_id: str | Callable[..., str],
    feature_id: str,
    estimated_credits: str | Callable[..., str],
    pricing: TokenCreditPricing,
    entity_id: str | Callable[..., str | None] | None = None,
    ttl_ms: int = 60_000,
    overage_behavior: OverageBehavior = "cap_or_reject",
    precheck: bool = False,
) -> Callable[[Callable[..., _T]], Callable[..., _T]]:
    """Decorator wrapping an LLM/agent step with atomic Attos credit reservation and settlement."""

    def decorator(fn: Callable[..., _T]) -> Callable[..., _T]:
        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> _T:
            cid = customer_id(*args, **kwargs) if callable(customer_id) else customer_id
            est = (
                estimated_credits(*args, **kwargs)
                if callable(estimated_credits)
                else estimated_credits
            )
            eid = entity_id(*args, **kwargs) if callable(entity_id) else entity_id
            result, _, _ = meter_llm_call(
                client,
                customer_id=cid,
                entity_id=eid,
                feature_id=feature_id,
                estimated_credits=est,
                pricing=pricing,
                fn=lambda: fn(*args, **kwargs),
                ttl_ms=ttl_ms,
                overage_behavior=overage_behavior,
                precheck=precheck,
            )
            return result

        return wrapper

    return decorator
