# Attos Python SDK (`attos-sdk`)

Deterministic sub-millisecond credit, entitlement, and usage metering client for [Attos](https://attos.sh) (`Python >= 3.11`, exact `int` `10^9` quanta arithmetic, thread-safe `CustomerStreamCache`, and fail-closed HTTP fallback).

- Docs & Agent Reference: https://attos.sh · https://docs.attos.sh/sdks/python/ · https://attos.sh/llms.txt
- Source Mirror: https://github.com/attos-sh/attos-python

## Install

```sh
pip install attos-sdk
```

Import the package as `attos` (`from attos import AttosClient`).

## Quickstart

```python
import os
from attos import AttosClient, OutcomeResult

with AttosClient(
    os.environ.get("ATTOS_GATEWAY_URL", "https://api.attos.sh"),
    api_key=os.environ["ATTOS_API_KEY"],
) as client:
    access = client.check({
        "customer_id": "cust_123",
        "feature_id": "api_calls",
        "required": "1",
    })
    if access["allowed"]:
        client.track({
            "customer_id": "cust_123",
            "feature_id": "api_calls",
            "value": "1",
        })

    client.run_outcome(
        lambda _ctx: OutcomeResult(value={"ok": True}, billable=True, override_value="1.25"),
        customer_id="cust_123",
        feature_id="ai_credits",
        lock_key="job_01",
        required="5",
    )
```

## Credit Lines, Settlement Rails & ERP Exports

- **Credit lines, invoicing & receivables:** `preview_change_plan`, `settle_invoice`, `get_trust_tiers`, `set_trust_tiers`, `receivables`.
- **Multi-rail settlement & ERP exports:** `list_settlement_providers`, `connect_settlement_provider`, `disconnect_settlement_provider`, `set_settlement_settings`, `set_customer_billing_profile`, `export_erp_journal`.
