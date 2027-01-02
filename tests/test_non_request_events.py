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

Known router-side gap (handled separately in conveyor): a completed paid
streaming call whose provider reports 0/0 tokens is emitted on the wire as
``paid_only``, 0 tokens, no ``usage_extra.estimated`` — indistinguishable from
an overloaded/stopped call, so it is currently treated as a non-request here.
"""

from __future__ import annotations

import uuid
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import select

from models.db import (
    CostActorDaily,
    CostDaily,
    CostEvent,
    MarkupRule,
    TenantConfig,
)
from routers.billing import compute_billing_overview
from services.admin_aggregate import system_usage
from services.aggregator import rollup_daily
from services.billing import generate_billing
from services.non_request import is_non_request_event, non_request_sql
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
    cache_creation_input_tokens: int = 0,
    cache_read_input_tokens: int = 0,
    cost_usd: str = "0",
) -> dict:
    return {
        "usage_extra": usage_extra,
        "budget_scope": budget_scope,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cache_creation_input_tokens": cache_creation_input_tokens,
        "cache_read_input_tokens": cache_read_input_tokens,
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


async def _seed(db_session, *, tenant: str, events: list[dict], day: date = DAY) -> str:
    license_id = str(uuid.uuid4())
    at = datetime(day.year, day.month, day.day, 12, 0, tzinfo=UTC)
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
                cache_creation_input_tokens=ev["cache_creation_input_tokens"],
                cache_read_input_tokens=ev["cache_read_input_tokens"],
                cost_usd=Decimal(ev["cost_usd"]),
                cost_source="inference-router",
                usage_extra=ev["usage_extra"],
                budget_scope=ev["budget_scope"],
                reservation_id=uuid.uuid4(),
                event_key=str(uuid.uuid4()),
                created_at=at,
                event_ts=at,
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


async def _rolled(db_session_factory, tenant: str, day: date = DAY):
    await rollup_daily(db_session_factory, day)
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


# ---------------------------------------------------------------------------
# Edge cases of the predicate, end to end through the rollup
# ---------------------------------------------------------------------------


async def test_cache_only_paid_event_still_counts(db_session, db_session_factory, test_settings):
    """A cache-read-only paid event has tokens, so it is a real request."""
    tenant = T("nonreq-cache-only")
    ev = _event(usage_extra={}, budget_scope="paid_only", cache_read_input_tokens=7)
    await _seed(db_session, tenant=tenant, events=[ev])

    cost_daily, actor_daily = await _rolled(db_session_factory, tenant)
    assert len(cost_daily) == 1
    assert cost_daily[0].request_count == 1
    assert sum(r.request_count for r in actor_daily) == 1

    result = await _billed(db_session, test_settings, tenant)
    assert Decimal(result["totals"]["customer_cost_usd"]) == Decimal("0.01")


async def test_hold_release_with_nonzero_tokens_is_still_excluded(
    db_session, db_session_factory, test_settings
):
    """The release marker excludes the event even if it carries tokens/cost;
    those figures themselves are preserved (tokens and cost are never dropped)."""
    tenant = T("nonreq-release-tokens")
    ev = _event(
        usage_extra={"hold_release": 1},
        budget_scope="paid_only",
        input_tokens=10,
        output_tokens=5,
        cost_usd="0.01",
    )
    await _seed(db_session, tenant=tenant, events=[ev])

    cost_daily, actor_daily = await _rolled(db_session_factory, tenant)
    assert len(cost_daily) == 1
    assert cost_daily[0].request_count == 0
    assert cost_daily[0].total_input_tokens == 10
    assert cost_daily[0].total_output_tokens == 5
    assert cost_daily[0].total_cost_usd == Decimal("0.01")
    assert sum(r.request_count for r in actor_daily) == 0

    result = await _billed(db_session, test_settings, tenant)
    # Incurred cost only; the 0 request count meets no per-request surcharge.
    assert Decimal(result["totals"]["customer_cost_usd"]) == Decimal("0.01")


@pytest.mark.parametrize(
    ("usage_extra", "expected_request_count", "expected_fee"),
    [
        ({"hold_release": "1"}, 0, "0.00"),
        ({"hold_release": True}, 0, "0.00"),
        ({"estimated": "1"}, 1, "0.01"),
        ({"estimated": True}, 1, "0.01"),
    ],
)
async def test_marker_shapes_through_rollup_and_billing(
    db_session,
    db_session_factory,
    test_settings,
    usage_extra,
    expected_request_count,
    expected_fee,
):
    """The JSONB marker is understood whether it is the numeric 1, a string or
    a boolean, on both the rollup path and the billed surcharge."""
    tenant = T(f"nonreq-marker-{sorted(usage_extra.items())[0][1]}")
    ev = _event(usage_extra=usage_extra, budget_scope="paid_only")
    await _seed(db_session, tenant=tenant, events=[ev])

    cost_daily, actor_daily = await _rolled(db_session_factory, tenant)
    assert len(cost_daily) == 1
    assert cost_daily[0].request_count == expected_request_count
    assert sum(r.request_count for r in actor_daily) == expected_request_count

    result = await _billed(db_session, test_settings, tenant)
    assert Decimal(result["totals"]["customer_cost_usd"]) == Decimal(expected_fee)


# ---------------------------------------------------------------------------
# Python predicate vs its SQL twin — one table of cases, real Postgres
# ---------------------------------------------------------------------------


def _twin_case(
    label: str,
    *,
    usage_extra,
    budget_scope,
    expected: bool,
    input_tokens: int = 0,
    output_tokens: int = 0,
    cache_creation_input_tokens: int = 0,
    cache_read_input_tokens: int = 0,
) -> dict:
    return {
        "label": label,
        "usage_extra": usage_extra,
        "budget_scope": budget_scope,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cache_creation_input_tokens": cache_creation_input_tokens,
        "cache_read_input_tokens": cache_read_input_tokens,
        "expected": expected,
    }


_TWIN_CASES = [
    _twin_case(
        "release int 1", usage_extra={"hold_release": 1}, budget_scope="paid_only", expected=True
    ),
    _twin_case(
        "release string 1",
        usage_extra={"hold_release": "1"},
        budget_scope="paid_only",
        expected=True,
    ),
    _twin_case(
        "release bool true",
        usage_extra={"hold_release": True},
        budget_scope="paid_only",
        expected=True,
    ),
    _twin_case(
        "release string true",
        usage_extra={"hold_release": "true"},
        budget_scope="paid_only",
        expected=True,
    ),
    _twin_case(
        "release padded uppercase string",
        usage_extra={"hold_release": " TRUE "},
        budget_scope="paid_only",
        expected=True,
    ),
    _twin_case(
        "release tab-padded string",
        usage_extra={"hold_release": "\t1\n"},
        budget_scope="paid_only",
        expected=True,
    ),
    _twin_case(
        "release float 1.0 is not a marker",
        usage_extra={"hold_release": 1.0},
        budget_scope="paid_only",
        input_tokens=1,
        expected=False,
    ),
    _twin_case(
        "release string 1.0 is not a marker",
        usage_extra={"hold_release": "1.0"},
        budget_scope="paid_only",
        input_tokens=1,
        expected=False,
    ),
    _twin_case(
        "release int 0 is not a marker",
        usage_extra={"hold_release": 0},
        budget_scope="paid_only",
        input_tokens=1,
        expected=False,
    ),
    _twin_case(
        "release bool false is not a marker",
        usage_extra={"hold_release": False},
        budget_scope="paid_only",
        input_tokens=1,
        expected=False,
    ),
    _twin_case(
        "release with nonzero tokens still excluded",
        usage_extra={"hold_release": 1},
        budget_scope="paid_only",
        input_tokens=10,
        output_tokens=5,
        expected=True,
    ),
    _twin_case(
        "release with shared scope still excluded",
        usage_extra={"hold_release": 1},
        budget_scope=None,
        expected=True,
    ),
    _twin_case(
        "release wins over estimated",
        usage_extra={"hold_release": 1, "estimated": 1},
        budget_scope="paid_only",
        input_tokens=1,
        expected=True,
    ),
    _twin_case(
        "estimated int 1 counts",
        usage_extra={"estimated": 1},
        budget_scope="paid_only",
        expected=False,
    ),
    _twin_case(
        "estimated string 1 counts",
        usage_extra={"estimated": "1"},
        budget_scope="paid_only",
        expected=False,
    ),
    _twin_case(
        "estimated bool true counts",
        usage_extra={"estimated": True},
        budget_scope="paid_only",
        expected=False,
    ),
    _twin_case(
        "estimated padded string counts",
        usage_extra={"estimated": " TRUE "},
        budget_scope="paid_only",
        expected=False,
    ),
    _twin_case(
        "estimated 0 does not mark",
        usage_extra={"estimated": 0},
        budget_scope="paid_only",
        expected=True,
    ),
    _twin_case(
        "estimated false does not mark",
        usage_extra={"estimated": False},
        budget_scope="paid_only",
        expected=True,
    ),
    _twin_case("empty usage_extra", usage_extra={}, budget_scope="paid_only", expected=True),
    _twin_case("null usage_extra", usage_extra=None, budget_scope="paid_only", expected=True),
    _twin_case(
        "paid_only input token counts",
        usage_extra={},
        budget_scope="paid_only",
        input_tokens=1,
        expected=False,
    ),
    _twin_case(
        "paid_only output token counts",
        usage_extra={},
        budget_scope="paid_only",
        output_tokens=1,
        expected=False,
    ),
    _twin_case(
        "paid_only cache creation token counts",
        usage_extra={},
        budget_scope="paid_only",
        cache_creation_input_tokens=1,
        expected=False,
    ),
    _twin_case(
        "paid_only cache read token counts",
        usage_extra={},
        budget_scope="paid_only",
        cache_read_input_tokens=1,
        expected=False,
    ),
    _twin_case(
        "null budget_scope zero tokens is shared and counts",
        usage_extra={},
        budget_scope=None,
        expected=False,
    ),
    _twin_case(
        "shared budget_scope zero tokens counts",
        usage_extra={},
        budget_scope="shared",
        expected=False,
    ),
    _twin_case(
        "paid_only zero tokens with estimated=0 still non-request",
        usage_extra={"estimated": 0},
        budget_scope="paid_only",
        expected=True,
    ),
]


async def test_python_predicate_matches_sql_twin(db_session):
    """`is_non_request_event` and `non_request_sql` must return the same answer
    for every wire shape in the table above, on real Postgres JSONB."""
    tenant = T("nonreq-twin")
    at = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)
    id_to_case: dict[uuid.UUID, dict] = {}
    for case in _TWIN_CASES:
        event_id = uuid.uuid4()
        id_to_case[event_id] = case
        db_session.add(
            CostEvent(
                id=event_id,
                tenant_id=tenant,
                license_id=str(uuid.uuid4()),
                service_key="inference-router",
                provider=PROVIDER,
                model=MODEL,
                served_model=MODEL,
                input_tokens=case["input_tokens"],
                output_tokens=case["output_tokens"],
                cache_creation_input_tokens=case["cache_creation_input_tokens"],
                cache_read_input_tokens=case["cache_read_input_tokens"],
                cost_usd=Decimal("0"),
                cost_source="inference-router",
                usage_extra=case["usage_extra"],
                budget_scope=case["budget_scope"],
                reservation_id=uuid.uuid4(),
                event_key=str(uuid.uuid4()),
                created_at=at,
                event_ts=at,
            )
        )
    await db_session.commit()

    rows = (
        await db_session.execute(
            select(CostEvent.id, non_request_sql(CostEvent).label("non_request")).where(
                CostEvent.tenant_id == tenant
            )
        )
    ).all()
    assert len(rows) == len(_TWIN_CASES)

    for event_id, sql_result in rows:
        case = id_to_case[event_id]
        py_result = is_non_request_event(
            usage_extra=case["usage_extra"],
            budget_scope=case["budget_scope"],
            input_tokens=case["input_tokens"],
            output_tokens=case["output_tokens"],
            cache_creation_input_tokens=case["cache_creation_input_tokens"],
            cache_read_input_tokens=case["cache_read_input_tokens"],
        )
        assert bool(sql_result) == py_result, (
            f"{case['label']}: SQL said {bool(sql_result)} and Python said {py_result}"
        )
        assert py_result is case["expected"], (
            f"{case['label']}: expected {case['expected']} but both said {py_result}"
        )


# ---------------------------------------------------------------------------
# Every production reader that passes the rollup request count into LLM markup
# ---------------------------------------------------------------------------


def _reader_day() -> date:
    return (datetime.now(UTC) - timedelta(days=1)).date()


def _reader_events() -> list[dict]:
    """Two real requests (one ordinary, one zero-token shared) and two
    non-requests (hold release and 0-token paid stop) on one day."""
    return [RELEASE, STOPPED, ORDINARY, ZERO_TOKEN_SUCCESS_SHARED]


async def test_billing_overview_uses_corrected_request_count(db_session, db_session_factory):
    """`routers.billing.compute_billing_overview` prices the LLM line with the
    rollup request count: 0.01 incurred + 2 real requests x 0.01 surcharge."""
    tenant = T("nonreq-overview")
    day = _reader_day()
    await _seed(db_session, tenant=tenant, events=_reader_events(), day=day)
    await rollup_daily(db_session_factory, day)

    overview = await compute_billing_overview(day.strftime("%Y-%m"), db_session)
    entry = {t.tenant_id: t for t in overview.tenants}[tenant]
    assert Decimal(entry.customer_cost_usd) == Decimal("0.03")


async def test_admin_system_usage_uses_corrected_request_count(
    db_session, db_session_factory, test_settings
):
    """`services.admin_aggregate.system_usage` prices the LLM line with the
    rollup request count."""
    tenant = T("nonreq-admin")
    day = _reader_day()
    await _seed(db_session, tenant=tenant, events=_reader_events(), day=day)
    await rollup_daily(db_session_factory, day)

    system = await system_usage(db_session, test_settings, "7d")
    row = {t.tenant_id: t for t in system.by_tenant}[tenant]
    assert Decimal(row.billed_cost_usd) == Decimal("0.03")


async def test_usage_series_uses_corrected_request_count(
    db_session, db_session_factory, app_client
):
    """`routers.usage._usage_series_payload` prices the daily bucket line with
    the rollup request count."""
    tenant = T("nonreq-series")
    day = _reader_day()
    await _seed(db_session, tenant=tenant, events=_reader_events(), day=day)
    await rollup_daily(db_session_factory, day)

    resp = app_client.get(f"/api/usage/tenant/{tenant}/series?window=7d&granularity=daily")
    assert resp.status_code == 200, resp.text
    buckets = resp.json()["data"]["buckets"]
    assert len(buckets) == 1
    assert Decimal(buckets[0]["billed_cost_usd"]) == Decimal("0.03")


async def test_usage_breakdown_uses_corrected_request_count(
    db_session, db_session_factory, app_client
):
    """`routers.usage._usage_breakdown_payload` prices the per-service line with
    the rollup request count."""
    tenant = T("nonreq-breakdown")
    day = _reader_day()
    await _seed(db_session, tenant=tenant, events=_reader_events(), day=day)
    await rollup_daily(db_session_factory, day)

    resp = app_client.get(f"/api/usage/tenant/{tenant}/breakdown?window=7d")
    assert resp.status_code == 200, resp.text
    services = {s["service"]: s for s in resp.json()["data"]["services"]}
    assert Decimal(services["inference-router"]["billed_cost_usd"]) == Decimal("0.03")
