"""Zero-token router events that are NOT requests.

The inference-router's paid path (conveyor project/T13 @ 784c86332f,
`apps/inference-router/src/router/completions.rs`) emits cost events that are not
requests:

* an unused paid reserve is given back by a 0-token event carrying
  ``usage_extra.hold_release = 1``;
* a paid attempt whose provider reported overload (ledger status 529) books 0
  tokens and carries a ``reservation_id``;
* a paid call the router's own 580 s limit ends before a provider produced
  anything books 0 tokens the same way.

None of those is a request. They keep their zero tokens/cost and their
reservation handle so holds are still released, but they must not add to
``CostDaily.request_count`` (or ``CostActorDaily.request_count``) and must not
be charged by a ``surcharge_per_request_usd`` markup rule.

A real 0-token request — a shared-budget call the provider answered with zero
reported usage, or a paid call settled at an estimate — still counts.
"""

from __future__ import annotations

import uuid
from datetime import UTC, date, datetime
from decimal import Decimal

from sqlalchemy import select

from models.db import (
    CostActorDaily,
    CostDaily,
    CostEvent,
    MarkupRule,
    TenantConfig,
)
from services.aggregator import rollup_daily
from services.billing import generate_billing
from tests.conftest import T

DAY = date(2026, 12, 15)
MONTH = "2026-12"
PAST = datetime(2026, 1, 1, tzinfo=UTC)
PROVIDER = "deepseek"
MODEL = "deepseek-v4-flash"
PER_REQUEST_FEE = Decimal("0.01")


def _rule(**kw) -> MarkupRule:
    kw.setdefault("effective_from", PAST)
    return MarkupRule(**kw)


def _event(
    *,
    usage_extra: dict | None,
    budget_scope: str | None,
    input_tokens: int = 0,
    output_tokens: int = 0,
    cost_usd: str = "0",
) -> dict:
    return {
        "usage_extra": usage_extra,
        "budget_scope": budget_scope,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cost_usd": cost_usd,
    }


RELEASE = _event(usage_extra={"hold_release": 1}, budget_scope="paid_only")
OVERLOADED = _event(usage_extra={}, budget_scope="paid_only")
STOPPED = _event(usage_extra={}, budget_scope="paid_only")
ORDINARY = _event(
    usage_extra={},
    budget_scope="paid_only",
    input_tokens=10,
    output_tokens=5,
    cost_usd="0.01",
)
ZERO_TOKEN_SUCCESS_SHARED = _event(usage_extra=None, budget_scope=None)
ZERO_TOKEN_SUCCESS_ESTIMATED = _event(usage_extra={"estimated": 1}, budget_scope="paid_only")


async def _seed(db_session, *, tenant: str, events: list[dict]) -> str:
    license_id = str(uuid.uuid4())
    for ev in events:
        db_session.add(
            CostEvent(
                tenant_id=tenant,
                license_id=license_id,
                service_key="inference-router",
                provider=PROVIDER,
                model=MODEL,
                served_model=MODEL,
                input_tokens=ev["input_tokens"],
                output_tokens=ev["output_tokens"],
                cache_creation_input_tokens=0,
                cache_read_input_tokens=0,
                cost_usd=Decimal(ev["cost_usd"]),
                cost_source="inference-router",
                usage_extra=ev["usage_extra"],
                budget_scope=ev["budget_scope"],
                reservation_id=uuid.uuid4(),
                event_key=str(uuid.uuid4()),
                created_at=datetime(2026, 12, 15, 12, 0, tzinfo=UTC),
                event_ts=datetime(2026, 12, 15, 12, 0, tzinfo=UTC),
            )
        )
    db_session.add(
        TenantConfig(
            tenant_id=tenant,
            tenant_name=tenant,
            markup_pct=Decimal("0"),
            billing_mode="standard_markup",
        )
    )
    db_session.add(
        _rule(
            tenant_id=tenant,
            provider=PROVIDER,
            markup_pct=Decimal("0"),
            surcharge_per_request_usd=PER_REQUEST_FEE,
        )
    )
    await db_session.commit()
    return license_id


async def _rolled(db_session_factory, tenant: str):
    await rollup_daily(db_session_factory, DAY)
    async with db_session_factory() as s:
        cost_daily = (
            (await s.execute(select(CostDaily).where(CostDaily.tenant_id == tenant)))
            .scalars()
            .all()
        )
        actor_daily = (
            (await s.execute(select(CostActorDaily).where(CostActorDaily.tenant_id == tenant)))
            .scalars()
            .all()
        )
    return cost_daily, actor_daily


async def _billed(db_session, test_settings, tenant: str) -> dict:
    return await generate_billing(tenant, MONTH, db_session, test_settings)


async def test_release_event_is_not_a_request(db_session, db_session_factory, test_settings):
    tenant = T("nonreq-release")
    await _seed(db_session, tenant=tenant, events=[RELEASE])

    cost_daily, actor_daily = await _rolled(db_session_factory, tenant)
    assert len(cost_daily) == 1
    assert cost_daily[0].request_count == 0
    assert sum(r.request_count for r in actor_daily) == 0

    result = await _billed(db_session, test_settings, tenant)
    assert Decimal(result["totals"]["customer_cost_usd"]) == Decimal("0.00")


async def test_overloaded_attempt_is_not_a_request(db_session, db_session_factory, test_settings):
    tenant = T("nonreq-overloaded")
    await _seed(db_session, tenant=tenant, events=[OVERLOADED])

    cost_daily, actor_daily = await _rolled(db_session_factory, tenant)
    assert len(cost_daily) == 1
    assert cost_daily[0].request_count == 0
    assert sum(r.request_count for r in actor_daily) == 0

    result = await _billed(db_session, test_settings, tenant)
    assert Decimal(result["totals"]["customer_cost_usd"]) == Decimal("0.00")


async def test_stopped_call_is_not_a_request(db_session, db_session_factory, test_settings):
    tenant = T("nonreq-stopped")
    await _seed(db_session, tenant=tenant, events=[STOPPED])

    cost_daily, actor_daily = await _rolled(db_session_factory, tenant)
    assert len(cost_daily) == 1
    assert cost_daily[0].request_count == 0
    assert sum(r.request_count for r in actor_daily) == 0

    result = await _billed(db_session, test_settings, tenant)
    assert Decimal(result["totals"]["customer_cost_usd"]) == Decimal("0.00")


async def test_ordinary_request_counts_and_meets_the_surcharge(
    db_session, db_session_factory, test_settings
):
    tenant = T("nonreq-ordinary")
    await _seed(db_session, tenant=tenant, events=[ORDINARY])

    cost_daily, actor_daily = await _rolled(db_session_factory, tenant)
    assert len(cost_daily) == 1
    assert cost_daily[0].request_count == 1
    assert cost_daily[0].total_input_tokens == 10
    assert cost_daily[0].total_output_tokens == 5
    assert sum(r.request_count for r in actor_daily) == 1

    result = await _billed(db_session, test_settings, tenant)
    # 0.01 incurred + 0.01 per-request fee, markup_pct = 0.
    assert Decimal(result["totals"]["customer_cost_usd"]) == Decimal("0.02")


async def test_zero_token_successful_shared_call_still_counts(
    db_session, db_session_factory, test_settings
):
    tenant = T("nonreq-zero-success-shared")
    await _seed(db_session, tenant=tenant, events=[ZERO_TOKEN_SUCCESS_SHARED])

    cost_daily, actor_daily = await _rolled(db_session_factory, tenant)
    assert len(cost_daily) == 1
    assert cost_daily[0].request_count == 1
    assert sum(r.request_count for r in actor_daily) == 1

    result = await _billed(db_session, test_settings, tenant)
    assert Decimal(result["totals"]["customer_cost_usd"]) == Decimal("0.01")


async def test_zero_token_successful_estimated_paid_call_still_counts(
    db_session, db_session_factory, test_settings
):
    tenant = T("nonreq-zero-success-estimated")
    await _seed(db_session, tenant=tenant, events=[ZERO_TOKEN_SUCCESS_ESTIMATED])

    cost_daily, actor_daily = await _rolled(db_session_factory, tenant)
    assert len(cost_daily) == 1
    assert cost_daily[0].request_count == 1
    assert sum(r.request_count for r in actor_daily) == 1

    result = await _billed(db_session, test_settings, tenant)
    assert Decimal(result["totals"]["customer_cost_usd"]) == Decimal("0.01")


async def test_mixed_day_counts_and_charges_only_real_requests(
    db_session, db_session_factory, test_settings
):
    tenant = T("nonreq-mixed")
    await _seed(
        db_session,
        tenant=tenant,
        events=[
            RELEASE,
            OVERLOADED,
            STOPPED,
            ORDINARY,
            ZERO_TOKEN_SUCCESS_SHARED,
        ],
    )

    cost_daily, actor_daily = await _rolled(db_session_factory, tenant)
    assert len(cost_daily) == 1
    assert cost_daily[0].request_count == 2
    assert cost_daily[0].total_input_tokens == 10
    assert cost_daily[0].total_output_tokens == 5
    assert sum(r.request_count for r in actor_daily) == 2

    result = await _billed(db_session, test_settings, tenant)
    # Two real requests: the ordinary one and the 0-token successful shared one.
    # 0.01 incurred + 2 * 0.01 per-request fee, markup_pct = 0.
    assert Decimal(result["totals"]["customer_cost_usd"]) == Decimal("0.03")
