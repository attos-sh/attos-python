from __future__ import annotations

import functools
import inspect
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from ._generated import (
    BalancesCheckResponse,
    BalancesFinalizeResponse,
    BalancesReserveResponse,
    BalancesTrackResponse,
    FinalizeLockAction,
    LockTimeoutAction,
    OverageBehavior,
    PropertiesMap,
)
from .http import RequestOptions

if TYPE_CHECKING:
    from .client import AttosClient

T = TypeVar("T")


class OutcomeDeniedError(Exception):
    def __init__(self, check_response: BalancesCheckResponse) -> None:
        self.check_response = check_response
        super().__init__(
            f"outcome precheck denied (remaining={check_response.get('remaining')}, "
            f"granted={check_response.get('granted')})"
        )


@dataclass
class OutcomeResult(Generic[T]):
    value: T
    billable: bool = True
    action: FinalizeLockAction | None = None
    override_value: str | None = None


@dataclass
class OutcomeContext:
    client: AttosClient
    customer_id: str
    feature_id: str
    lock_key: str
    reservation: BalancesReserveResponse
    entity_id: str | None = None
    overage_behavior: OverageBehavior | None = None
    idempotency_key_prefix: str = ""
    token_usages: list[BalancesTrackResponse] = field(default_factory=list)
    _token_seq: int = 0
    _override_value: str | None = None
    _explicit_action: FinalizeLockAction | None = None

    @property
    def lock_id(self) -> int:
        return int(self.reservation["lock_id"])

    @property
    def reserved_grant(self) -> str:
        return str(self.reservation["reserved_grant"])

    @property
    def expires_at_ms(self) -> int:
        return int(self.reservation["expires_at_ms"])

    def set_override_value(self, override_value: str) -> None:
        self._override_value = override_value

    def mark_non_billable(self) -> None:
        self._explicit_action = "release"

    def track_tokens(
        self,
        req: dict[str, Any],
        opts: RequestOptions | None = None,
    ) -> BalancesTrackResponse:
        self._token_seq += 1
        payload: dict[str, Any] = dict(req)
        if not payload.get("customer_id"):
            payload["customer_id"] = self.customer_id
        if not payload.get("feature_id"):
            payload["feature_id"] = self.feature_id
        if "entity_id" not in payload and self.entity_id is not None:
            payload["entity_id"] = self.entity_id
        if "overage_behavior" not in payload and self.overage_behavior is not None:
            payload["overage_behavior"] = self.overage_behavior

        idem = (
            opts.idempotency_key
            if opts is not None and opts.idempotency_key is not None
            else f"{self.idempotency_key_prefix}:tokens:{self._token_seq}"
        )
        merged_opts = RequestOptions(
            idempotency_key=idem,
            timeout_s=opts.timeout_s if opts is not None else None,
            api_key=opts.api_key if opts is not None else None,
        )
        res = self.client.track_tokens(payload, merged_opts)  # type: ignore[arg-type]
        self.token_usages.append(res)
        return res


@dataclass
class OutcomeReceipt(Generic[T]):
    value: T
    reservation: BalancesReserveResponse
    finalization: BalancesFinalizeResponse
    token_usages: list[BalancesTrackResponse]


def _reserve_for_outcome(
    client: AttosClient,
    *,
    customer_id: str,
    entity_id: str | None,
    feature_id: str,
    lock_key: str,
    required: str,
    ttl_ms: int,
    on_timeout: LockTimeoutAction,
    overage_behavior: OverageBehavior | None,
    properties: PropertiesMap | None,
    precheck: bool,
    prefix: str,
) -> OutcomeContext:
    if precheck:
        chk_req: dict[str, Any] = {
            "customer_id": customer_id,
            "feature_id": feature_id,
            "required": required,
        }
        if entity_id is not None:
            chk_req["entity_id"] = entity_id
        if overage_behavior is not None:
            chk_req["overage_behavior"] = overage_behavior
        if properties is not None:
            chk_req["properties"] = properties
        chk = client.check(chk_req)  # type: ignore[arg-type]
        if not chk.get("allowed"):
            raise OutcomeDeniedError(chk)

    now_ms = time.time_ns() // 1_000_000
    res_req: dict[str, Any] = {
        "customer_id": customer_id,
        "feature_id": feature_id,
        "lock_key": lock_key,
        "required": required,
        "expires_at_ms": now_ms + ttl_ms,
        "on_timeout": on_timeout,
    }
    if entity_id is not None:
        res_req["entity_id"] = entity_id
    if overage_behavior is not None:
        res_req["overage_behavior"] = overage_behavior
    if properties is not None:
        res_req["properties"] = properties

    reservation = client.reserve(
        res_req,  # type: ignore[arg-type]
        RequestOptions(idempotency_key=f"{prefix}:reserve"),
    )
    return OutcomeContext(
        client=client,
        customer_id=customer_id,
        entity_id=entity_id,
        feature_id=feature_id,
        lock_key=lock_key,
        reservation=reservation,
        overage_behavior=overage_behavior,
        idempotency_key_prefix=prefix,
    )


def _best_effort_release(ctx: OutcomeContext) -> None:
    try:
        ctx.client.finalize(
            {
                "customer_id": ctx.customer_id,
                "lock_key": ctx.lock_key,
                "action": "release",
            },
            RequestOptions(idempotency_key=f"{ctx.idempotency_key_prefix}:finalize"),
        )
    except Exception:
        pass


def run_outcome(
    client: AttosClient,
    fn: Callable[[OutcomeContext], OutcomeResult[T] | T],
    *,
    customer_id: str,
    feature_id: str,
    lock_key: str,
    required: str,
    entity_id: str | None = None,
    ttl_ms: int = 60_000,
    on_timeout: LockTimeoutAction = "release",
    overage_behavior: OverageBehavior | None = None,
    properties: PropertiesMap | None = None,
    precheck: bool = False,
    idempotency_key_prefix: str | None = None,
) -> OutcomeReceipt[T]:
    prefix = idempotency_key_prefix or f"outcome:{lock_key}"
    ctx = _reserve_for_outcome(
        client,
        customer_id=customer_id,
        entity_id=entity_id,
        feature_id=feature_id,
        lock_key=lock_key,
        required=required,
        ttl_ms=ttl_ms,
        on_timeout=on_timeout,
        overage_behavior=overage_behavior,
        properties=properties,
        precheck=precheck,
        prefix=prefix,
    )
    try:
        raw = fn(ctx)
    except Exception:
        _best_effort_release(ctx)
        raise

    if isinstance(raw, OutcomeResult):
        value: Any = raw.value
        action: FinalizeLockAction = (
            raw.action
            if raw.action is not None
            else ("release" if not raw.billable else "confirm")
        )
        override_value = raw.override_value
    else:
        value = raw
        action = ctx._explicit_action or "confirm"
        override_value = ctx._override_value

    fin_req: dict[str, Any] = {
        "customer_id": customer_id,
        "lock_key": lock_key,
        "action": action,
    }
    if action == "confirm" and override_value is not None:
        fin_req["override_value"] = override_value
    finalization = client.finalize(
        fin_req,  # type: ignore[arg-type]
        RequestOptions(idempotency_key=f"{prefix}:finalize"),
    )
    return OutcomeReceipt(
        value=value,
        reservation=ctx.reservation,
        finalization=finalization,
        token_usages=ctx.token_usages,
    )


def with_reservation(
    client: AttosClient,
    fn: Callable[[OutcomeContext], OutcomeResult[T] | T],
    *,
    customer_id: str,
    feature_id: str,
    lock_key: str,
    required: str,
    entity_id: str | None = None,
    ttl_ms: int = 60_000,
    on_timeout: LockTimeoutAction = "release",
    overage_behavior: OverageBehavior | None = None,
    properties: PropertiesMap | None = None,
    precheck: bool = False,
    idempotency_key_prefix: str | None = None,
) -> OutcomeReceipt[T]:
    return run_outcome(
        client,
        fn,
        customer_id=customer_id,
        entity_id=entity_id,
        feature_id=feature_id,
        lock_key=lock_key,
        required=required,
        ttl_ms=ttl_ms,
        on_timeout=on_timeout,
        overage_behavior=overage_behavior,
        properties=properties,
        precheck=precheck,
        idempotency_key_prefix=idempotency_key_prefix,
    )


@contextmanager
def reservation(
    client: AttosClient,
    *,
    customer_id: str,
    feature_id: str,
    lock_key: str,
    required: str,
    entity_id: str | None = None,
    ttl_ms: int = 60_000,
    on_timeout: LockTimeoutAction = "release",
    overage_behavior: OverageBehavior | None = None,
    properties: PropertiesMap | None = None,
    precheck: bool = False,
    idempotency_key_prefix: str | None = None,
) -> Iterator[OutcomeContext]:
    prefix = idempotency_key_prefix or f"outcome:{lock_key}"
    ctx = _reserve_for_outcome(
        client,
        customer_id=customer_id,
        entity_id=entity_id,
        feature_id=feature_id,
        lock_key=lock_key,
        required=required,
        ttl_ms=ttl_ms,
        on_timeout=on_timeout,
        overage_behavior=overage_behavior,
        properties=properties,
        precheck=precheck,
        prefix=prefix,
    )
    try:
        yield ctx
    except Exception:
        _best_effort_release(ctx)
        raise

    action: FinalizeLockAction = ctx._explicit_action or "confirm"
    fin_req: dict[str, Any] = {
        "customer_id": customer_id,
        "lock_key": lock_key,
        "action": action,
    }
    if action == "confirm" and ctx._override_value is not None:
        fin_req["override_value"] = ctx._override_value
    client.finalize(
        fin_req,  # type: ignore[arg-type]
        RequestOptions(idempotency_key=f"{prefix}:finalize"),
    )


def track_outcome(
    client: AttosClient,
    *,
    feature_id: str,
    required: str,
    customer_id: str | Callable[..., str],
    lock_key: str | Callable[..., str],
    entity_id: str | Callable[..., str | None] | None = None,
    ttl_ms: int = 60_000,
    on_timeout: LockTimeoutAction = "release",
    overage_behavior: OverageBehavior | None = None,
    properties: PropertiesMap | None = None,
    precheck: bool = False,
) -> Callable[[Callable[..., OutcomeResult[T] | T]], Callable[..., OutcomeReceipt[T]]]:
    def decorator(
        fn: Callable[..., OutcomeResult[T] | T],
    ) -> Callable[..., OutcomeReceipt[T]]:
        accepts_ctx = "outcome_ctx" in inspect.signature(fn).parameters

        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> OutcomeReceipt[T]:
            cid = customer_id(*args, **kwargs) if callable(customer_id) else customer_id
            lk = lock_key(*args, **kwargs) if callable(lock_key) else lock_key
            eid = entity_id(*args, **kwargs) if callable(entity_id) else entity_id

            def invoke(ctx: OutcomeContext) -> OutcomeResult[T] | T:
                if accepts_ctx:
                    return fn(*args, outcome_ctx=ctx, **kwargs)
                return fn(*args, **kwargs)

            return run_outcome(
                client,
                invoke,
                customer_id=cid,
                entity_id=eid,
                feature_id=feature_id,
                lock_key=lk,
                required=required,
                ttl_ms=ttl_ms,
                on_timeout=on_timeout,
                overage_behavior=overage_behavior,
                properties=properties,
                precheck=precheck,
            )

        return wrapper

    return decorator
