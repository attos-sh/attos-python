from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from typing import Any, Literal, TypeVar

from ._generated import (
    AgentCompleteClaimReq,
    AgentCompleteClaimResponse,
    AgentProvisionReq,
    AgentProvisionResponse,
    AgentStartClaimReq,
    AgentStartClaimResponse,
    AnalyticsBacktestReq,
    AnalyticsBacktestResponse,
    AnalyticsMarginReq,
    AnalyticsMarginResponse,
    AnalyticsRatesListReq,
    AnalyticsRatesListResponse,
    AnalyticsRatesUpsertReq,
    AnalyticsRatesUpsertResponse,
    AnalyticsErpJournalRequest,
    AnalyticsErpJournalResponse,
    AnalyticsReceivablesReq,
    AnalyticsReceivablesResponse,
    CustomerBillingProfileResponse,
    CustomerBillingProfileSetRequest,
    OrgSettlementConnectRequest,
    OrgSettlementConnectResponse,
    OrgSettlementDisconnectRequest,
    OrgSettlementDisconnectResponse,
    OrgSettlementListResponse,
    OrgSettlementSettingsResponse,
    OrgSettlementSettingsSetRequest,
    OrgRoutingGetResponse,
    OrgRoutingSetRequest,
    OrgRoutingSetResponse,
    OrgRoutingSimulateRequest,
    OrgRoutingSimulateResponse,
    AnalyticsRoutingSavingsRequest,
    AnalyticsRoutingSavingsResponse,
    ContractsCommitCancelReq,
    ContractsCommitCancelResponse,
    ContractsCommitCreateReq,
    ContractsCommitCreateResponse,
    ContractsCommitListReq,
    ContractsCommitListResponse,
    CustomerRateCardGetReq,
    CustomerRateCardGetResponse,
    CustomerRateCardSetReq,
    CustomerRateCardSetResponse,
    AnalyticsRunwayReq,
    AnalyticsRunwayResponse,
    BalancesCheckReq,
    BalancesCheckResponse,
    BalancesCreateReq,
    BalancesCreateResponse,
    BalancesFinalizeReq,
    BalancesFinalizeResponse,
    BalancesReserveReq,
    BalancesReserveResponse,
    BalancesTrackReq,
    BalancesTrackResponse,
    BalancesTrackTokensReq,
    BillingAdjustmentCreateReq,
    BillingAdjustmentListReq,
    BillingAdjustmentListResponse,
    BillingAdjustmentResponse,
    BillingAttachReq,
    BillingAttachResponse,
    BillingCheckoutSessionReq,
    BillingCheckoutSessionResponse,
    BillingControlsSetReq,
    BillingControlsSetResponse,
    BillingPortalSessionReq,
    BillingPortalSessionResponse,
    BillingPreviewAttachResponse,
    BillingPreviewChangePlanReq,
    BillingPreviewChangePlanResponse,
    BillingTrustTiersResponse,
    BillingTrustTiersSetReq,
    CustomerGetOrCreateReq,
    CustomerGetOrCreateResponse,
    CustomerGetReq,
    CustomerGetResponse,
    CustomersSessionTokenReq,
    CustomersSessionTokenResponse,
    EntitiesCreateReq,
    EntitiesCreateResponse,
    EntitiesDeleteResponse,
    EntitiesKeyReq,
    EntityGetReq,
    EntityGetResponse,
    FeaturesCreateReq,
    FeaturesCreateResponse,
    HealthzResponse,
    InvoicesSettleReq,
    InvoicesSettleResponse,
    LedgerListReq,
    LedgerListResponse,
    ModelsPricingUpsertReq,
    ModelsPricingUpsertResponse,
    OrgWebhookCreateReq,
    OrgWebhookCreateResponse,
    OrgWebhookDeleteReq,
    OrgWebhookDeleteResponse,
    OrgWebhookDeliveriesReq,
    OrgWebhookDeliveriesResponse,
    OrgWebhooksListResponse,
    OrgsUpsertReq,
    OrgsUpsertResponse,
    PlansCreateReq,
    PlansCreateResponse,
    StreamCustomerSnapshot,
    UsageQueryReq,
    UsageQueryResponse,
)
from .cache import CustomerStreamCache, DEFAULT_MAX_CACHED_CUSTOMERS
from .http import HttpTransport, RequestOptions, TransportCallable, decode_gateway_response
from .outcome import (
    OutcomeContext,
    OutcomeReceipt,
    OutcomeResult,
    run_outcome,
    with_reservation,
)
from .stream import StreamConnection, WebSocketFactory, WsDisconnectedError

_ReqT = TypeVar("_ReqT", bound=dict[str, Any])


def _default_now_ms() -> int:
    return time.time_ns() // 1_000_000


def _has_idempotency_key(opts: RequestOptions | None) -> bool:
    return opts is not None and opts.idempotency_key is not None and len(opts.idempotency_key.strip()) > 0


def _is_ws_in_flight_limit(body: Any) -> bool:
    return isinstance(body, dict) and body.get("error") == "ws_in_flight_limit"


class AttosClient:
    def __init__(
        self,
        base_url: str,
        *,
        api_key: str | None = None,
        timeout_s: float = 10.0,
        transport: TransportCallable | None = None,
        now_ms: Callable[[], int] | None = None,
        ws_factory: WebSocketFactory | None = None,
        ws_rpc: bool | None = None,
        cache_enabled: bool | None = None,
        max_customers: int = DEFAULT_MAX_CACHED_CUSTOMERS,
        max_min_seq_entries: int | None = None,
        eager_connect: bool = False,
        fallback_consistency: Literal["strong", "eventual"] = "eventual",
        reconnect_base_ms: int = 250,
        reconnect_max_ms: int = 30_000,
        on_stream_error: Callable[[Exception], None] | None = None,
    ) -> None:
        self._http = HttpTransport(
            base_url,
            api_key=api_key,
            timeout_s=timeout_s,
            transport=transport,
        )
        self._now_ms = now_ms or _default_now_ms
        has_key = bool(api_key)
        self._cache_enabled = has_key if cache_enabled is None else cache_enabled
        self._ws_rpc_enabled = (self._cache_enabled if ws_rpc is None else ws_rpc) and has_key
        self._fallback_consistency = fallback_consistency
        self.cache = CustomerStreamCache(
            max_customers=max_customers,
            max_min_seq_entries=max_min_seq_entries,
        )
        if (self._cache_enabled or self._ws_rpc_enabled) and api_key:
            self._stream: StreamConnection | None = StreamConnection(
                base_url=base_url,
                api_key=api_key,
                cache=self.cache,
                ws_factory=ws_factory,
                reconnect_base_ms=reconnect_base_ms,
                reconnect_max_ms=reconnect_max_ms,
                on_error=on_stream_error,
            )
            if eager_connect:
                self._stream.ensure_connected()
        else:
            self._stream = None

    def __enter__(self) -> AttosClient:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def healthz(self) -> HealthzResponse:
        return self._http.get("/healthz", RequestOptions(api_key=""))

    def provision_sandbox(self, req: AgentProvisionReq | None = None) -> AgentProvisionResponse:
        return self._http.post("/v1/agent.provision", req or {}, RequestOptions(api_key=""))

    def start_agent_claim(self, req: AgentStartClaimReq) -> AgentStartClaimResponse:
        return self._http.post("/v1/agent.start_claim", req, RequestOptions(api_key=""))

    def complete_agent_claim(self, req: AgentCompleteClaimReq) -> AgentCompleteClaimResponse:
        return self._http.post("/v1/agent.complete_claim", req, RequestOptions(api_key=""))

    def upsert_org(self, req: OrgsUpsertReq, admin_token: str) -> OrgsUpsertResponse:
        return self._http.post("/v1/orgs.upsert", req, RequestOptions(api_key=admin_token))

    def upsert_model_pricing(
        self,
        req: ModelsPricingUpsertReq,
        admin_token: str,
    ) -> ModelsPricingUpsertResponse:
        return self._http.post("/v1/models.pricing.upsert", req, RequestOptions(api_key=admin_token))

    def create_feature(self, req: FeaturesCreateReq) -> FeaturesCreateResponse:
        return self._post_rpc("/v1/features.create", req, retry_on_disconnect=False)

    def create_plan(self, req: PlansCreateReq) -> PlansCreateResponse:
        return self._post_rpc("/v1/plans.create", req, retry_on_disconnect=False)

    def get_or_create_customer(self, req: CustomerGetOrCreateReq) -> CustomerGetOrCreateResponse:
        return self._post_mutation("/v1/customers.get_or_create", req, req["id"])

    def get_customer(self, req: CustomerGetReq) -> CustomerGetResponse:
        if self._cache_enabled:
            self.watch([req["id"]])
        payload = self._apply_read_consistency(req, req["id"])
        return self._post_rpc("/v1/customers.get", payload, retry_on_disconnect=True)

    def set_billing_controls(self, req: BillingControlsSetReq) -> BillingControlsSetResponse:
        return self._post_mutation("/v1/customers.billing_controls.set", req, req["customer_id"])

    def create_entity(self, req: EntitiesCreateReq) -> EntitiesCreateResponse:
        return self._post_mutation("/v1/entities.create", req, req["customer_id"])

    def delete_entity(self, req: EntitiesKeyReq) -> EntitiesDeleteResponse:
        return self._post_mutation("/v1/entities.delete", req, req["customer_id"])

    def get_entity(self, req: EntityGetReq) -> EntityGetResponse:
        payload = self._apply_read_consistency(req, req["customer_id"])
        return self._post_rpc("/v1/entities.get", payload, retry_on_disconnect=True)

    def check(
        self,
        req: BalancesCheckReq,
        opts: RequestOptions | None = None,
    ) -> BalancesCheckResponse:
        if self._cache_enabled:
            hit = self.cache.evaluate_local_check(
                req,
                idempotency_key=opts.idempotency_key if opts is not None else None,
                now_ms=self._now_ms(),
            )
            if hit is not None:
                return hit
            self.watch([req["customer_id"]], req.get("min_seq"))

        send_event = req.get("send_event") is True
        payload = req if send_event else self._apply_read_consistency(req, req["customer_id"])
        retry_on_disconnect = (not send_event) or _has_idempotency_key(opts)
        res: BalancesCheckResponse = self._post_rpc(
            "/v1/balances.check",
            payload,
            opts,
            retry_on_disconnect=retry_on_disconnect,
        )
        if send_event and res["event_seq"] > 0:
            self.cache.note_mutation_seq(req["customer_id"], res["event_seq"])
        return res

    def track(
        self,
        req: BalancesTrackReq,
        opts: RequestOptions | None = None,
    ) -> BalancesTrackResponse:
        return self._post_mutation("/v1/balances.track", req, req["customer_id"], opts, supports_idempotency=True)

    def track_tokens(
        self,
        req: BalancesTrackTokensReq,
        opts: RequestOptions | None = None,
    ) -> BalancesTrackResponse:
        return self._post_mutation(
            "/v1/balances.track_tokens", req, req["customer_id"], opts, supports_idempotency=True
        )

    def reserve(
        self,
        req: BalancesReserveReq,
        opts: RequestOptions | None = None,
    ) -> BalancesReserveResponse:
        return self._post_mutation("/v1/balances.reserve", req, req["customer_id"], opts, supports_idempotency=True)

    def finalize(
        self,
        req: BalancesFinalizeReq,
        opts: RequestOptions | None = None,
    ) -> BalancesFinalizeResponse:
        return self._post_mutation(
            "/v1/balances.finalize", req, req["customer_id"], opts, supports_idempotency=True
        )

    def create_balance(
        self,
        req: BalancesCreateReq,
        opts: RequestOptions | None = None,
    ) -> BalancesCreateResponse:
        return self._post_mutation("/v1/balances.create", req, req["customer_id"], opts, supports_idempotency=True)

    def attach_billing(
        self,
        req: BillingAttachReq,
        opts: RequestOptions | None = None,
    ) -> BillingAttachResponse:
        return self._post_mutation("/v1/billing.attach", req, req["customer_id"], opts, supports_idempotency=True)

    def preview_attach(self, req: BillingAttachReq) -> BillingPreviewAttachResponse:
        return self._post_rpc("/v1/billing.preview_attach", req, retry_on_disconnect=True)

    def query_usage(self, req: UsageQueryReq) -> UsageQueryResponse:
        return self._post_rpc("/v1/usage.query", req, retry_on_disconnect=True)

    def list_ledger(self, req: LedgerListReq) -> LedgerListResponse:
        return self._post_rpc("/v1/ledger.list", req, retry_on_disconnect=True)

    def upsert_analytics_rates(
        self, req: AnalyticsRatesUpsertReq
    ) -> AnalyticsRatesUpsertResponse:
        return self._post_rpc("/v1/analytics.rates.upsert", req, retry_on_disconnect=True)

    def list_analytics_rates(
        self, req: AnalyticsRatesListReq | None = None
    ) -> AnalyticsRatesListResponse:
        return self._post_rpc("/v1/analytics.rates.list", req or {}, retry_on_disconnect=True)

    def query_margin(self, req: AnalyticsMarginReq) -> AnalyticsMarginResponse:
        return self._post_rpc("/v1/analytics.margin", req, retry_on_disconnect=True)

    def query_runway(
        self, req: AnalyticsRunwayReq | None = None
    ) -> AnalyticsRunwayResponse:
        return self._post_rpc("/v1/analytics.runway", req or {}, retry_on_disconnect=True)

    def run_backtest(self, req: AnalyticsBacktestReq) -> AnalyticsBacktestResponse:
        return self._post_rpc("/v1/analytics.backtest", req, retry_on_disconnect=True)

    def preview_change_plan(
        self, req: BillingPreviewChangePlanReq
    ) -> BillingPreviewChangePlanResponse:
        return self._post_rpc("/v1/billing.preview_change_plan", req, retry_on_disconnect=True)

    def create_checkout_session(
        self,
        req: BillingCheckoutSessionReq,
        opts: RequestOptions | None = None,
    ) -> BillingCheckoutSessionResponse:
        return self._post_rpc(
            "/v1/billing.checkout_session", req, opts, retry_on_disconnect=False
        )

    def create_portal_session(
        self,
        req: BillingPortalSessionReq,
        opts: RequestOptions | None = None,
    ) -> BillingPortalSessionResponse:
        return self._post_rpc(
            "/v1/billing.portal_session", req, opts, retry_on_disconnect=False
        )

    def settle_invoice(
        self,
        req: InvoicesSettleReq,
        opts: RequestOptions | None = None,
    ) -> InvoicesSettleResponse:
        return self._post_mutation(
            "/v1/invoices.settle", req, req["customer_id"], opts, supports_idempotency=True
        )

    def get_trust_tiers(self) -> BillingTrustTiersResponse:
        return self._post_rpc("/v1/billing.trust_tiers.get", {}, retry_on_disconnect=True)

    def set_trust_tiers(self, req: BillingTrustTiersSetReq) -> BillingTrustTiersResponse:
        return self._post_rpc("/v1/billing.trust_tiers.set", req, retry_on_disconnect=True)

    def receivables(
        self, req: AnalyticsReceivablesReq | None = None
    ) -> AnalyticsReceivablesResponse:
        return self._post_rpc("/v1/analytics.receivables", req or {}, retry_on_disconnect=True)

    def list_settlement_providers(self) -> OrgSettlementListResponse:
        return self._post_rpc("/v1/org.settlement.list", {}, retry_on_disconnect=True)

    def connect_settlement_provider(
        self, req: OrgSettlementConnectRequest
    ) -> OrgSettlementConnectResponse:
        return self._post_rpc("/v1/org.settlement.connect", req, retry_on_disconnect=True)

    def disconnect_settlement_provider(
        self, req: OrgSettlementDisconnectRequest
    ) -> OrgSettlementDisconnectResponse:
        return self._post_rpc("/v1/org.settlement.disconnect", req, retry_on_disconnect=True)

    def set_settlement_settings(
        self, req: OrgSettlementSettingsSetRequest
    ) -> OrgSettlementSettingsResponse:
        return self._post_rpc("/v1/org.settlement.settings.set", req, retry_on_disconnect=True)

    def set_customer_billing_profile(
        self, req: CustomerBillingProfileSetRequest
    ) -> CustomerBillingProfileResponse:
        return self._post_rpc("/v1/customers.billing_profile.set", req, retry_on_disconnect=True)

    def export_erp_journal(
        self, req: AnalyticsErpJournalRequest
    ) -> AnalyticsErpJournalResponse:
        return self._post_rpc("/v1/analytics.erp_journal", req, retry_on_disconnect=True)

    def get_routing_policy(self) -> OrgRoutingGetResponse:
        return self._post_rpc("/v1/org.routing.get", {}, retry_on_disconnect=True)

    def set_routing_policy(
        self, req: OrgRoutingSetRequest
    ) -> OrgRoutingSetResponse:
        return self._post_rpc("/v1/org.routing.set", req, retry_on_disconnect=True)

    def simulate_routing(
        self, req: OrgRoutingSimulateRequest
    ) -> OrgRoutingSimulateResponse:
        return self._post_rpc("/v1/org.routing.simulate", req, retry_on_disconnect=True)

    def routing_savings(
        self, req: AnalyticsRoutingSavingsRequest | None = None
    ) -> AnalyticsRoutingSavingsResponse:
        return self._post_rpc("/v1/analytics.routing_savings", req or {}, retry_on_disconnect=True)

    def create_commit(
        self, req: ContractsCommitCreateReq, opts: RequestOptions | None = None
    ) -> ContractsCommitCreateResponse:
        return self._post_mutation(
            "/v1/contracts.commits.create",
            req,
            req["customer_id"],
            opts,
            supports_idempotency=True,
        )

    def cancel_commit(
        self, req: ContractsCommitCancelReq, opts: RequestOptions | None = None
    ) -> ContractsCommitCancelResponse:
        return self._post_mutation(
            "/v1/contracts.commits.cancel",
            req,
            req["customer_id"],
            opts,
            supports_idempotency=True,
        )

    def list_commits(
        self, req: ContractsCommitListReq | None = None
    ) -> ContractsCommitListResponse:
        return self._post_rpc("/v1/contracts.commits.list", req or {}, retry_on_disconnect=True)

    def set_customer_rate_card(
        self, req: CustomerRateCardSetReq
    ) -> CustomerRateCardSetResponse:
        return self._post_mutation("/v1/customers.rate_card.set", req, req["customer_id"])

    def get_customer_rate_card(
        self, req: CustomerRateCardGetReq
    ) -> CustomerRateCardGetResponse:
        return self._post_rpc("/v1/customers.rate_card.get", req, retry_on_disconnect=True)

    def create_customer_session_token(
        self, req: CustomersSessionTokenReq
    ) -> CustomersSessionTokenResponse:
        return self._post_rpc("/v1/customers.session_token", req, retry_on_disconnect=False)

    def list_webhooks(self) -> OrgWebhooksListResponse:
        return self._post_rpc("/v1/org.webhooks.list", {}, retry_on_disconnect=True)

    def create_webhook(self, req: OrgWebhookCreateReq) -> OrgWebhookCreateResponse:
        return self._post_rpc("/v1/org.webhooks.create", req, retry_on_disconnect=False)

    def delete_webhook(self, req: OrgWebhookDeleteReq) -> OrgWebhookDeleteResponse:
        return self._post_rpc("/v1/org.webhooks.delete", req, retry_on_disconnect=True)

    def list_webhook_deliveries(
        self, req: OrgWebhookDeliveriesReq | None = None
    ) -> OrgWebhookDeliveriesResponse:
        return self._post_rpc("/v1/org.webhooks.deliveries", req or {}, retry_on_disconnect=True)

    def create_adjustment(
        self,
        req: BillingAdjustmentCreateReq,
        opts: RequestOptions | None = None,
    ) -> BillingAdjustmentResponse:
        return self._post_mutation(
            "/v1/billing.adjustments.create",
            req,
            req["customer_id"],
            opts,
            supports_idempotency=True,
        )

    def list_adjustments(
        self, req: BillingAdjustmentListReq | None = None
    ) -> BillingAdjustmentListResponse:
        return self._post_rpc("/v1/billing.adjustments.list", req or {}, retry_on_disconnect=True)

    def run_outcome(
        self,
        fn: Callable[[OutcomeContext], OutcomeResult[Any] | Any],
        **kwargs: Any,
    ) -> OutcomeReceipt[Any]:
        return run_outcome(self, fn, **kwargs)

    def with_reservation(
        self,
        fn: Callable[[OutcomeContext], OutcomeResult[Any] | Any],
        **kwargs: Any,
    ) -> OutcomeReceipt[Any]:
        return with_reservation(self, fn, **kwargs)

    def get_cached_customer(
        self,
        customer_id: str,
        explicit_min_seq: int | None = None,
    ) -> StreamCustomerSnapshot | None:
        return self.cache.get_cached_customer(customer_id, self._now_ms(), explicit_min_seq)

    def watch(self, customer_ids: Sequence[str], min_seq: int | None = None) -> None:
        added, evicted = self.cache.watch(customer_ids)
        if self._stream is None:
            return
        self._stream.ensure_connected()
        if evicted:
            self._stream.send_unsubscribe(evicted)
        if added:
            self._stream.send_subscribe(added, min_seq)

    def unwatch(self, customer_ids: Sequence[str]) -> None:
        removed = self.cache.unwatch(customer_ids)
        if removed and self._stream is not None:
            self._stream.send_unsubscribe(removed)

    def post_raw(self, path: str, body: Any, opts: RequestOptions | None = None) -> Any:
        return self._http.post(path, body, opts)

    def close(self) -> None:
        if self._stream is not None:
            self._stream.close()

    def _post_rpc(
        self,
        path: str,
        body: Any,
        opts: RequestOptions | None = None,
        *,
        retry_on_disconnect: bool = False,
    ) -> Any:
        if not self._ws_rpc_enabled or self._stream is None or (opts is not None and opts.api_key is not None):
            return self._http.post(path, body, opts)

        self._stream.ensure_connected()
        timeout_s = opts.timeout_s if (opts is not None and opts.timeout_s is not None) else self._http.timeout_s
        idem = opts.idempotency_key if opts is not None else None
        try:
            res = self._stream.send_request(
                path,
                body,
                idempotency_key=idem,
                timeout_s=timeout_s,
            )
        except WsDisconnectedError:
            if retry_on_disconnect:
                return self._http.post(path, body, opts)
            raise

        if res is None:
            return self._http.post(path, body, opts)

        status, resp_body = res
        if status == 429 and _is_ws_in_flight_limit(resp_body):
            return self._http.post(path, body, opts)
        return decode_gateway_response(status, resp_body)

    def _post_mutation(
        self,
        path: str,
        req: Any,
        customer_id: str,
        opts: RequestOptions | None = None,
        *,
        supports_idempotency: bool = False,
    ) -> Any:
        retry_on_disconnect = supports_idempotency and _has_idempotency_key(opts)
        res = self._post_rpc(path, req, opts, retry_on_disconnect=retry_on_disconnect)
        event_seq = res.get("event_seq")
        if not res.get("lease_pending") and isinstance(event_seq, int) and event_seq > 0:
            self.cache.note_mutation_seq(customer_id, event_seq)
        return res

    def _apply_read_consistency(self, req: _ReqT, customer_id: str) -> _ReqT:
        if req.get("consistency") == "strong":
            return req
        min_seq = self.cache.required_min_seq(customer_id, req.get("min_seq"))
        if min_seq <= 0:
            return req
        caller_eventual = (
            req.get("consistency") == "eventual"
            or req.get("min_seq") is not None
            or req.get("max_wait_ms") is not None
        )
        if not caller_eventual and self._fallback_consistency != "eventual":
            return req
        out = dict(req)
        out["consistency"] = req.get("consistency") or "eventual"
        out["min_seq"] = min_seq
        return out  # type: ignore[return-value]
