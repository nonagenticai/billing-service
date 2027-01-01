"""A licence's paid-only token budget, beside the shared one.

As the inference router, I want paid models to spend a separate allowance per
licence, so that they can neither use up nor hide behind the shared budget.

Each class is one scenario group; the ``@verify`` id is the class name.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import uuid
from contextvars import ContextVar
from datetime import UTC, date, datetime, timedelta
from unittest.mock import AsyncMock, patch

import pytest
from fakeredis import FakeAsyncRedis as FakeRedis
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import select

import observability.metrics as om
from budget_scope import BudgetScope, reservation_pool_id
from db import Base
from models.db import NULL_LICENSE_ID, CostEvent, MeteringDaily, TokenBudget, TokenUsage
from models.domain import BudgetPeriod
from services import cost_flusher, tenant_names
from services.attribution_audit import BudgetUtilisation, summarise_budget_utilisation
from services.budget import reserve_budget
from services.budget_debit import debit_budget
from services.budget_redis import _tagged_reserved_key, reserved_key
from services.cost_flusher import flush_costs
from services.tenant_names import TenantInfo
from settings import get_settings
from tests._aggregator_helpers import _make_cost
from tests._budget_factory import make_budget
from tests.conftest import T

PAID = BudgetScope.paid_only
SHARED = BudgetScope.shared


@pytest.fixture(params=[False, True], ids=["pooled", "by-handle"])
def both_protocols(request, monkeypatch) -> bool:
    """Every reservation property must hold in both Redis settlement protocols."""
    monkeypatch.setenv("BUDGET_REQUIRE_RESERVATION_HANDLE", str(request.param).lower())
    get_settings.cache_clear()
    assert get_settings().budget_require_reservation_handle is request.param
    return request.param


# Fixed, so that A sorts before B in every run.
LICENCE_A = uuid.UUID(int=0xA)
LICENCE_B = uuid.UUID(int=0xB)


def _spend(tenant: str, licence: uuid.UUID, *, paid: bool = False) -> dict:
    """A ten-token cost event."""
    extra = {"budget_scope": "paid_only"} if paid else {}
    return _make_cost(
        tenant_id=tenant,
        license_id=str(licence),
        input_tokens="10",
        output_tokens="0",
        **extra,
    )


async def _seed(factory, *rows: Base) -> None:
    async with factory() as s:
        s.add_all(rows)
        await s.commit()


async def _consumed(factory, row: TokenBudget) -> int:
    async with factory() as s:
        fresh = await s.get(TokenBudget, row.id)
        return int(fresh.consumed_tokens)


async def _reserve(factory, redis, tenant, tokens, *, licence=None, scope=SHARED, ttl=60):
    async with factory() as s:
        return await reserve_budget(s, redis, tenant, tokens, ttl, license_id=licence, scope=scope)


async def _held(redis, armed: bool, tenant: str, scope=SHARED, licence=None) -> int:
    # A paid-only hold is kept by handle whichever protocol the shared budgets use.
    key = _tagged_reserved_key if armed or scope is PAID else reserved_key
    return int(await redis.get(key(reservation_pool_id(tenant, scope, licence))) or 0)


def _push(client, tenant, licence, tokens, **extra):
    return client.post(
        "/api/budget",
        json={
            "tenant_id": tenant,
            "license_id": str(licence),
            "budget_tokens": tokens,
            "period": "monthly",
            "source": "license_sync",
            **extra,
        },
    )


class TestPushKeepsTheTwoBudgetsApart:
    def test_pushing_one_never_changes_the_other(self, app_client):
        tenant, lic = T("po-push"), uuid.uuid4()
        shared = _push(app_client, tenant, lic, 1_000)
        paid = _push(app_client, tenant, lic, 50, scope="paid_only")
        assert (shared.status_code, paid.status_code) == (201, 201), paid.text
        assert shared.json()["data"]["scope"] == "shared"
        assert paid.json()["data"]["scope"] == "paid_only"

        assert _push(app_client, tenant, lic, 70, scope="paid_only").status_code == 201
        assert _push(app_client, tenant, lic, 2_000).status_code == 201

        listed = app_client.get(f"/api/budget/list/{tenant}").json()["data"]
        assert {(b["scope"], b["budget_tokens"], b["active"]) for b in listed} == {
            ("shared", 2_000, True),
            ("paid_only", 70, True),
        }

    async def test_concurrent_first_pushes_leave_one_row_per_scope(self, db_session_factory):
        from services.budget import upsert_license_sync_budget

        tenant, lic = T("po-push-race"), uuid.uuid4()

        async def push(tokens: int, scope: BudgetScope) -> None:
            async with db_session_factory() as s:
                await upsert_license_sync_budget(
                    s,
                    tenant_id=tenant,
                    license_id=str(lic),
                    period=BudgetPeriod.monthly,
                    budget_tokens=tokens,
                    scope=scope,
                )
                await s.commit()

        await asyncio.gather(*(push(100 + i, s) for i in range(4) for s in (SHARED, PAID)))
        async with db_session_factory() as s:
            rows = (await s.scalars(select(TokenBudget.scope))).all()
        assert sorted(rows) == ["paid_only", "shared"]

    @pytest.mark.parametrize(
        "body",
        [
            {"scope": "paid"},
            {"scope": "paid_only", "license_id": None, "source": "manual"},
            {"scope": "paid_only", "license_id": str(NULL_LICENSE_ID)},
        ],
    )
    def test_unknown_scope_or_missing_licence_is_422(self, app_client, body):
        tenant = T("po-push-bad")
        r = _push(app_client, tenant, uuid.uuid4(), 10, **body)
        assert r.status_code == 422, r.text
        assert app_client.get(f"/api/budget/list/{tenant}").json()["data"] == []


class TestReserve:
    async def test_paid_and_shared_hold_separate_pools(
        self, db_session_factory, fake_redis, both_protocols
    ):
        f, tenant, a, b = db_session_factory, T("po-pools"), uuid.uuid4(), uuid.uuid4()
        await _seed(
            f,
            make_budget(tenant=tenant, cap=1_000),
            make_budget(tenant=tenant, cap=100, license_id=a, scope=PAID),
            make_budget(tenant=tenant, cap=100, license_id=b, scope=PAID),
        )
        paid = await _reserve(f, fake_redis, tenant, 80, licence=a, scope=PAID)
        assert (paid["allowed"], paid["cap_tokens"], paid["remaining_tokens"]) == (True, 100, 20)
        assert paid["scope"] == "paid_only"

        # Neither the other licence nor the shared pool lost headroom.
        other = await _reserve(f, fake_redis, tenant, 100, licence=b, scope=PAID)
        assert (other["allowed"], other["in_flight_reserved_tokens"]) == (True, 100)
        shared = await _reserve(f, fake_redis, tenant, 1_000)
        assert (shared["allowed"], shared["cap_tokens"]) == (True, 1_000)

        assert await _held(fake_redis, both_protocols, tenant, PAID, a) == 80
        assert await _held(fake_redis, both_protocols, tenant, PAID, b) == 100
        assert await _held(fake_redis, both_protocols, tenant) == 1_000

    async def test_exhausted_is_over_budget_even_with_shared_headroom(
        self, db_session_factory, fake_redis
    ):
        f, tenant, lic = db_session_factory, T("po-over"), uuid.uuid4()
        await _seed(
            f,
            make_budget(tenant=tenant, cap=1_000_000),
            make_budget(tenant=tenant, cap=1_000_000, license_id=lic),
            make_budget(tenant=tenant, cap=100, consumed=100, license_id=lic, scope=PAID),
        )
        for redis in (fake_redis, None):
            r = await _reserve(f, redis, tenant, 1, licence=lic, scope=PAID)
            assert (r["allowed"], r["reason"]) == (False, "over_budget")

    async def test_no_paid_row_is_no_active_budget(self, db_session_factory, fake_redis):
        f, tenant, lic, other = db_session_factory, T("po-none"), uuid.uuid4(), uuid.uuid4()
        await _seed(
            f,
            make_budget(tenant=tenant, cap=1_000),
            make_budget(tenant=tenant, cap=1_000, license_id=lic),
            make_budget(tenant=tenant, cap=1_000, license_id=other, scope=PAID),
            make_budget(tenant=T("po-none-2"), cap=1_000, license_id=lic, scope=PAID),
        )
        r = await _reserve(f, fake_redis, tenant, 1, licence=lic, scope=PAID)
        assert (r["allowed"], r["reason"]) == (False, "no_active_budget")

    async def test_a_paid_row_alone_gives_a_legacy_caller_nothing(
        self, db_session_factory, fake_redis
    ):
        f, tenant, lic = db_session_factory, T("po-legacy"), uuid.uuid4()
        await _seed(f, make_budget(tenant=tenant, cap=1_000, license_id=lic, scope=PAID))
        for licence in (None, lic):
            r = await _reserve(f, fake_redis, tenant, 1, licence=licence)
            assert (r["allowed"], r["reason"]) == (False, "no_active_budget")

    async def test_concurrent_reserves_never_overcommit(
        self, db_session_factory, fake_redis, both_protocols
    ):
        f, tenant, lic = db_session_factory, T("po-race"), uuid.uuid4()
        await _seed(
            f,
            make_budget(tenant=tenant, cap=1_000_000),
            make_budget(tenant=tenant, cap=1_000, license_id=lic, scope=PAID),
        )
        results = await asyncio.gather(
            *(_reserve(f, fake_redis, tenant, 300, licence=lic, scope=PAID) for _ in range(12)),
            *(_reserve(f, fake_redis, tenant, 300) for _ in range(4)),
        )
        paid, shared = results[:12], results[12:]
        assert sum(r["allowed"] for r in paid) == 3
        assert {r["reason"] for r in paid if not r["allowed"]} == {"over_budget"}
        assert all(r["allowed"] for r in shared)
        assert await _held(fake_redis, both_protocols, tenant, PAID, lic) == 900

    async def test_an_expired_hold_frees_only_its_own_pool(
        self, db_session_factory, fake_redis, both_protocols
    ):
        f, tenant, lic = db_session_factory, T("po-expiry"), uuid.uuid4()
        await _seed(
            f,
            make_budget(tenant=tenant, cap=1_000),
            make_budget(tenant=tenant, cap=100, license_id=lic, scope=PAID),
        )
        assert (await _reserve(f, fake_redis, tenant, 500))["allowed"]
        # Expiry counts whole seconds, so ttl=1 could end before the next reserve.
        assert (await _reserve(f, fake_redis, tenant, 100, licence=lic, scope=PAID, ttl=2))[
            "allowed"
        ]
        full = await _reserve(f, fake_redis, tenant, 1, licence=lic, scope=PAID)
        assert full["reason"] == "over_budget"

        await asyncio.sleep(3.1)
        assert (await _reserve(f, fake_redis, tenant, 100, licence=lic, scope=PAID))["allowed"]
        assert await _held(fake_redis, both_protocols, tenant) == 500


class TestTopup:
    async def test_a_paid_topup_never_raises_the_shared_allowance(
        self, app_client, db_session_factory, topup_enabled
    ):
        tenant, lic = T("po-topup"), uuid.uuid4()
        await _seed(
            db_session_factory,
            make_budget(tenant=tenant, cap=1_000, license_id=lic),
            make_budget(tenant=tenant, cap=100, license_id=lic, scope=PAID),
        )

        def topup(tokens, **body):
            r = app_client.post(
                f"/api/budget/topup/{tenant}",
                json={
                    "tenant_id": tenant,
                    "license_id": str(lic),
                    "budget_tokens": tokens,
                    **body,
                },
            )
            assert r.status_code == 201, r.text
            return r.json()["data"]["scope"]

        def allowances():
            data = app_client.get(f"/api/budget/status/{tenant}").json()["data"]
            paid = sum(b["remaining_tokens"] for b in data["paid_only_budgets"])
            return data["total_remaining"], paid

        assert allowances() == (1_000, 100)
        assert topup(50, scope="paid_only") == "paid_only"
        assert allowances() == (1_000, 150)
        assert topup(7) == "shared"
        assert allowances() == (1_007, 150)


class TestReserveRoute:
    async def test_refusals_carry_scope_and_reason(self, app_client, db_session_factory):
        tenant, lic = T("po-route"), uuid.uuid4()
        await _seed(
            db_session_factory,
            make_budget(tenant=tenant, cap=1_000),
            make_budget(tenant=tenant, cap=100, consumed=95, license_id=lic, scope=PAID),
        )
        shared_metric = om.budget_reserve_refused_total.labels(reason="over_budget")._value
        paid_metric = om.paid_only_budget_reserve_refused_total.labels(reason="over_budget")._value
        before = shared_metric.get(), paid_metric.get()

        def post(**body):
            return app_client.post(
                "/api/budget/reserve",
                headers={"X-Tenant-Id": tenant},
                json={"estimated_tokens": 10, **body},
            )

        ok = post()
        assert ok.status_code == 200 and ok.json()["data"]["scope"] == "shared"

        over = post(scope="paid_only", license_id=str(lic))
        detail = over.json()["error"]["details"]
        assert over.status_code == 429
        assert (detail["reason"], detail["scope"], detail["remaining_tokens"]) == (
            "over_budget",
            "paid_only",
            5,
        )
        missing = post(scope="paid_only", license_id=str(uuid.uuid4()))
        assert missing.status_code == 429
        assert missing.json()["error"]["details"]["reason"] == "no_active_budget"
        assert (shared_metric.get(), paid_metric.get()) == (before[0], before[1] + 1)

    @pytest.mark.parametrize("redis", ["up", "absent", "broken"])
    async def test_the_paid_refusal_body_shows_the_paid_numbers(
        self, app_client, db_session_factory, monkeypatch, both_protocols, redis
    ):
        tenant, lic = T("po-body"), uuid.uuid4()
        await _seed(
            db_session_factory,
            make_budget(tenant=tenant, cap=1_000, consumed=300),
            make_budget(tenant=tenant, cap=2_000, consumed=1, license_id=lic),
            make_budget(tenant=tenant, cap=100, consumed=60, license_id=lic, scope=PAID),
        )
        conn = None if redis == "absent" else FakeRedis(decode_responses=True)
        if redis == "broken":
            monkeypatch.setattr(conn, "eval", AsyncMock(side_effect=RedisConnectionError("down")))
        monkeypatch.setattr("routers.budget.get_redis", lambda: conn)
        r = app_client.post(
            "/api/budget/reserve",
            headers={"X-Tenant-Id": tenant},
            json={"estimated_tokens": 41, "scope": "paid_only", "license_id": str(lic)},
        )
        assert r.status_code == 429, r.text
        body = r.json()["error"]["details"]
        reason = "redis_unavailable" if redis == "broken" else "over_budget"
        assert (body["reason"], body["scope"]) == (reason, "paid_only")
        assert (body["remaining_tokens"], body["cap_tokens"], body["consumed_tokens"]) == (
            40,
            100,
            60,
        )

    async def test_an_archived_tenant_paid_refusal_reads_that_licences_paid_rows(
        self, app_client, db_session_factory
    ):
        tenant, lic = T("po-archived"), uuid.uuid4()
        await _seed(
            db_session_factory,
            make_budget(tenant=tenant, cap=1_000, consumed=300),
            make_budget(tenant=tenant, cap=100, consumed=60, license_id=lic, scope=PAID),
            make_budget(tenant=tenant, cap=500, consumed=5, license_id=uuid.uuid4(), scope=PAID),
        )
        registry = {tenant.lower(): TenantInfo(name="retired-co", archived=True)}
        tenant_names._name_cache[tenant_names._CACHE_KEY] = registry
        try:
            r = app_client.post(
                "/api/budget/reserve",
                headers={"X-Tenant-Id": tenant},
                json={"estimated_tokens": 1, "scope": "paid_only", "license_id": str(lic)},
            )
        finally:
            tenant_names.reset_cache()
        assert r.status_code == 429, r.text
        body = r.json()["error"]["details"]
        assert (body["reason"], body["scope"]) == ("tenant_archived", "paid_only")
        assert (body["remaining_tokens"], body["cap_tokens"], body["consumed_tokens"]) == (
            40,
            100,
            60,
        )

    @pytest.mark.parametrize(
        "body", [{"scope": "paid"}, {"scope": "paid_only"}, {"scope": ""}, {"scope": None}]
    )
    async def test_a_bad_scope_is_refused_not_ignored(self, app_client, db_session_factory, body):
        tenant = T("po-route-bad")
        await _seed(db_session_factory, make_budget(tenant=tenant, cap=1_000))
        r = app_client.post(
            "/api/budget/reserve",
            headers={"X-Tenant-Id": tenant},
            json={"estimated_tokens": 10, **body},
        )
        assert r.status_code == 422, r.text


class TestSettlement:
    async def test_paid_spend_debits_and_releases_only_the_paid_budget(
        self, db_session_factory, fake_redis, both_protocols
    ):
        f, tenant, a, b = db_session_factory, T("po-settle"), uuid.uuid4(), uuid.uuid4()
        pool = make_budget(tenant=tenant, cap=10_000)
        own = make_budget(tenant=tenant, cap=10_000, license_id=a)
        paid_a = make_budget(tenant=tenant, cap=1_000, license_id=a, scope=PAID)
        paid_b = make_budget(tenant=tenant, cap=1_000, license_id=b, scope=PAID)
        await _seed(f, pool, own, paid_a, paid_b)

        held = await _reserve(f, fake_redis, tenant, 300, licence=a, scope=PAID)
        await _reserve(f, fake_redis, tenant, 400, licence=b, scope=PAID)
        shared_hold = await _reserve(f, fake_redis, tenant, 500)

        def event(msg, tokens, hold, **kw):
            return _make_cost(
                _msg_id=msg,
                _stream_name="billing:costs",
                tenant_id=tenant,
                license_id=str(a),
                input_tokens=str(tokens),
                output_tokens="0",
                reservation_id=hold["reservation_id"],
                **kw,
            )

        batch = [
            event("66-1", 300, held, budget_scope="paid_only"),
            event("66-2", 70, shared_hold),
        ]
        assert await flush_costs(list(batch), f, fake_redis) == 2
        assert await flush_costs(list(batch), f, fake_redis) == 0  # redelivery

        assert await _consumed(f, paid_a) == 300
        assert await _consumed(f, paid_b) == 0
        assert await _consumed(f, pool) + await _consumed(f, own) == 70
        assert await _held(fake_redis, both_protocols, tenant, PAID, a) == 0
        assert await _held(fake_redis, both_protocols, tenant, PAID, b) == 400
        # By handle the whole hold goes; pooled, only the tokens actually debited.
        assert await _held(fake_redis, both_protocols, tenant) == (
            500 - 70 if not both_protocols else 500 - 500
        )
        async with f() as s:
            stored = (await s.execute(select(CostEvent.input_tokens, CostEvent.budget_scope))).all()
        assert sorted(stored) == [(70, None), (300, "paid_only")]

    async def test_overspend_stays_on_the_paid_row(self, db_session_factory):
        f, tenant, lic = db_session_factory, T("po-oversold"), uuid.uuid4()
        pool = make_budget(tenant=tenant, cap=10_000)
        paid = make_budget(tenant=tenant, cap=100, license_id=lic, scope=PAID)
        await _seed(f, pool, paid)
        async with f() as s:
            await debit_budget(s, None, tenant, 250, license_id=lic, scope=PAID)
        assert (await _consumed(f, paid), await _consumed(f, pool)) == (250, 0)

    @pytest.mark.parametrize("with_licence", [True, False])
    async def test_paid_spend_without_a_paid_row_debits_nothing(
        self, db_session_factory, fake_redis, with_licence
    ):
        f, tenant, lic = db_session_factory, T("po-nobudget"), uuid.uuid4()
        pool = make_budget(tenant=tenant, cap=10_000)
        own = make_budget(tenant=tenant, cap=10_000, license_id=lic)
        await _seed(f, pool, own)
        paid = om.paid_only_budget_debits_total.labels(outcome="no_budget")._value
        shared = om.budget_debits_total.labels(outcome="no_budget")._value
        before = paid.get(), shared.get()
        event = _make_cost(
            tenant_id=tenant,
            license_id=str(lic) if with_licence else "",
            input_tokens="500",
            budget_scope="paid_only",
            reservation_id=str(uuid.uuid4()),
        )
        assert await flush_costs([event], f, fake_redis) == 1  # stored and billed
        assert (await _consumed(f, pool), await _consumed(f, own)) == (0, 0)
        assert (paid.get(), shared.get()) == (before[0] + 1, before[1])

    async def test_an_unknown_scope_is_dead_lettered(self, db_session_factory, fake_redis):
        f, tenant = db_session_factory, T("po-badscope")
        pool = make_budget(tenant=tenant, cap=10_000)
        await _seed(f, pool)
        event = _make_cost(tenant_id=tenant, input_tokens="500", budget_scope="paid", _msg_id="7-1")
        assert await flush_costs([event], f, fake_redis, dead_letter_stream="dlq") == 0
        ((_id, fields),) = await fake_redis.xrange("dlq")
        assert (fields["_dlq_reason"], fields["budget_scope"]) == ("invalid_budget_scope", "paid")
        assert await _consumed(f, pool) == 0

    async def test_every_paid_debit_comes_before_any_shared_one(
        self, db_session_factory, fake_redis, monkeypatch
    ):
        """One order for all flushers: tenant, then scope, then licence."""
        f, tenant, a, b = db_session_factory, T("po-order"), LICENCE_A, LICENCE_B
        await _seed(
            f,
            make_budget(tenant=tenant, cap=10_000),
            make_budget(tenant=tenant, cap=1_000, license_id=b, scope=PAID),
        )
        order = []

        async def spy(*args, **kwargs):
            order.append((kwargs["scope"], kwargs["license_id"]))
            return await debit_budget(*args, **kwargs)

        monkeypatch.setattr(cost_flusher, "debit_budget", spy)
        batch = [_spend(tenant, b), _spend(tenant, a), _spend(tenant, b, paid=True)]
        assert await flush_costs(batch, f, fake_redis) == 3
        assert order == [(PAID, b), (SHARED, a), (SHARED, b)]

    async def test_two_flushers_cannot_deadlock_on_a_paid_row_and_the_pool(
        self, db_session_factory, monkeypatch
    ):
        """Two real connections, each holding its first budget lock when the other asks.

        Flushers that share a licence normally queue on its ``token_usage`` row first. At
        midnight on a Monday the 1st they can hold different week and month keys, so the
        budget locks are all that orders them.
        """
        f, tenant, a, b = db_session_factory, T("po-deadlock"), LICENCE_A, LICENCE_B
        pool = make_budget(tenant=tenant, cap=10_000)
        paid = make_budget(tenant=tenant, cap=1_000, license_id=b, scope=PAID)
        await _seed(f, pool, paid)

        period: ContextVar[date] = ContextVar("period")
        monkeypatch.setattr(cost_flusher, "current_month_start", period.get)
        monkeypatch.setattr(cost_flusher, "current_week_start", period.get)
        holds_first_lock = {date(2027, 1, 1): asyncio.Event(), date(2027, 2, 1): asyncio.Event()}

        async def debit_then_let_the_other_lock(*args, **kwargs):
            done = await debit_budget(*args, **kwargs)
            holds_first_lock[period.get()].set()
            # The timeout is the good case: the other flusher is queued behind this one.
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(1):
                    await asyncio.gather(*(e.wait() for e in holds_first_lock.values()))
            return done

        monkeypatch.setattr(cost_flusher, "debit_budget", debit_then_let_the_other_lock)

        async def flusher(day, *batch):
            period.set(day)
            return await flush_costs(list(batch), f, None)

        before, after = holds_first_lock
        results = await asyncio.gather(
            flusher(before, _spend(tenant, a), _spend(tenant, b, paid=True)),
            flusher(after, _spend(tenant, b), _spend(tenant, b, paid=True)),
            return_exceptions=True,
        )
        assert results == [2, 2]
        assert (await _consumed(f, paid), await _consumed(f, pool)) == (20, 20)

    async def test_paid_spend_never_reaches_a_money_budget(
        self, db_session_factory, fake_redis, monkeypatch
    ):
        f, tenant, lic = db_session_factory, T("po-money"), uuid.uuid4()
        paid = make_budget(tenant=tenant, cap=1_000, license_id=lic, scope=PAID)
        await _seed(f, paid)
        debit = AsyncMock()
        monkeypatch.setattr(cost_flusher.money_svc, "debit_money_budget", debit)
        monkeypatch.setattr(
            cost_flusher.money_svc, "tenant_budget_units", AsyncMock(return_value={tenant: "money"})
        )
        event = _make_cost(
            tenant_id=tenant,
            license_id=str(lic),
            input_tokens="40",
            output_tokens="0",
            usage_extra='{"setup": 1}',
            budget_scope="paid_only",
        )
        assert await flush_costs([event], f, fake_redis) == 1
        debit.assert_not_awaited()
        assert await _consumed(f, paid) == 40


@pytest.fixture
async def redis():
    """Real Redis when ``TEST_REDIS_URL`` names one, else fakeredis as in CI.

    Every test below makes its own tenant, so nothing has to be flushed.
    """
    url = os.getenv("TEST_REDIS_URL")
    conn = Redis.from_url(url, decode_responses=True) if url else FakeRedis(decode_responses=True)
    yield conn
    await conn.aclose()


class TestHoldRelease:
    """A paid hold ends with its call: in full, once, whatever the call used."""

    CAP = 1_000

    async def _tenant(self, factory, *licences: uuid.UUID) -> tuple[str, list[TokenBudget]]:
        tenant = T(f"po-hold-{uuid.uuid4()}")
        rows = [
            make_budget(tenant=tenant, cap=self.CAP, license_id=lic, scope=PAID) for lic in licences
        ]
        await _seed(factory, *rows)
        return tenant, rows

    async def _in_flight(self, factory, redis, tenant, licence=None, scope=PAID) -> int:
        """What the gate counts as held, as a refused reserve reports it."""
        r = await _reserve(factory, redis, tenant, 10**9, licence=licence, scope=scope)
        assert r["reason"] == "over_budget"
        return r["in_flight_reserved_tokens"]

    def _event(self, tenant, licence, tokens, hold, msg=None, **extra) -> dict:
        return _make_cost(
            _msg_id=msg or str(uuid.uuid4()),
            tenant_id=tenant,
            license_id=str(licence),
            input_tokens=str(tokens),
            output_tokens="0",
            **({"reservation_id": hold} if hold else {}),
            **({"budget_scope": "paid_only"} | extra),
        )

    @pytest.mark.parametrize("used", [0, 30, 100, 250])
    async def test_the_whole_hold_goes_once_and_only_usage_is_debited(
        self, db_session_factory, redis, both_protocols, used
    ):
        f, lic = db_session_factory, uuid.uuid4()
        tenant, (paid,) = await self._tenant(f, lic)
        mine = await _reserve(f, redis, tenant, 100, licence=lic, scope=PAID)
        await _reserve(f, redis, tenant, 400, licence=lic, scope=PAID)

        event = self._event(tenant, lic, used, mine["reservation_id"], msg=f"{tenant}-1")
        assert await flush_costs([dict(event)], f, redis) == 1
        assert await self._in_flight(f, redis, tenant, lic) == 400
        assert await _consumed(f, paid) == used

        # The same message again, and a second event of the same call.
        assert await flush_costs([dict(event)], f, redis) == 0
        again = self._event(tenant, lic, 0, mine["reservation_id"])
        assert await flush_costs([again], f, redis) == 1
        assert await self._in_flight(f, redis, tenant, lic) == 400
        assert await _consumed(f, paid) == used

    async def test_concurrent_events_release_each_hold_once(
        self, db_session_factory, redis, both_protocols
    ):
        f, lic = db_session_factory, uuid.uuid4()
        tenant, (paid,) = await self._tenant(f, lic)
        holds = [
            (await _reserve(f, redis, tenant, 100, licence=lic, scope=PAID))["reservation_id"]
            for _ in range(5)
        ]
        # Four of the five calls end, each reported by three events in separate flushes.
        flushes = [
            flush_costs([self._event(tenant, lic, used, hold)], f, redis)
            for hold in holds[:4]
            for used in (0, 0, 10)
        ]
        assert await asyncio.gather(*flushes) == [1] * 12
        assert await self._in_flight(f, redis, tenant, lic) == 100
        assert await _consumed(f, paid) == 40

    @pytest.mark.parametrize("used", [0, 50])
    async def test_a_hold_of_someone_else_or_of_nobody_releases_nothing(
        self, db_session_factory, redis, both_protocols, used
    ):
        f, a, b = db_session_factory, uuid.uuid4(), uuid.uuid4()
        tenant, (paid_a, _) = await self._tenant(f, a, b)
        other, _rows = await self._tenant(f, a)
        pools = [(tenant, a), (tenant, b), (other, a)]
        holds = [
            (await _reserve(f, redis, t, 100, licence=lic, scope=PAID))["reservation_id"]
            for t, lic in pools
        ]
        batch = [
            self._event(tenant, a, used, hold) for hold in (holds[1], holds[2], str(uuid.uuid4()))
        ]
        assert await flush_costs(batch, f, redis) == 3
        assert [await self._in_flight(f, redis, t, lic) for t, lic in pools] == [100] * 3
        assert await _consumed(f, paid_a) == 3 * used

    async def test_an_expired_hold_never_takes_a_live_one_with_it(
        self, db_session_factory, redis, both_protocols
    ):
        f, lic = db_session_factory, uuid.uuid4()
        tenant, _ = await self._tenant(f, lic)
        short = await _reserve(f, redis, tenant, 300, licence=lic, scope=PAID, ttl=1)
        long = await _reserve(f, redis, tenant, 400, licence=lic, scope=PAID, ttl=60)
        await asyncio.sleep(2.1)
        await _reserve(f, redis, tenant, 50, licence=lic, scope=PAID, ttl=60)
        assert await self._in_flight(f, redis, tenant, lic) == 450

        await flush_costs([self._event(tenant, lic, 300, short["reservation_id"])], f, redis)
        assert await self._in_flight(f, redis, tenant, lic) == 450
        await flush_costs([self._event(tenant, lic, 0, long["reservation_id"])], f, redis)
        assert await self._in_flight(f, redis, tenant, lic) == 50

    async def test_a_hold_goes_when_its_budget_was_switched_off_meanwhile(
        self, db_session_factory, redis, both_protocols
    ):
        f, lic = db_session_factory, uuid.uuid4()
        tenant, (paid,) = await self._tenant(f, lic)
        hold = await _reserve(f, redis, tenant, 100, licence=lic, scope=PAID)

        async def switch(active: bool) -> None:
            async with f() as s:
                (await s.get(TokenBudget, paid.id)).active = active
                await s.commit()

        await switch(False)
        await flush_costs([self._event(tenant, lic, 30, hold["reservation_id"])], f, redis)
        await switch(True)
        assert await self._in_flight(f, redis, tenant, lic) == 0
        assert await _consumed(f, paid) == 0

    async def test_paid_spend_that_names_no_hold_leaves_every_hold(
        self, db_session_factory, redis, both_protocols
    ):
        f, lic = db_session_factory, uuid.uuid4()
        tenant, (paid,) = await self._tenant(f, lic)
        await _reserve(f, redis, tenant, 100, licence=lic, scope=PAID)
        assert await flush_costs([self._event(tenant, lic, 70, None)], f, redis) == 1
        assert await self._in_flight(f, redis, tenant, lic) == 100
        assert await _consumed(f, paid) == 70

    async def test_a_shared_hold_is_settled_as_before(
        self, db_session_factory, redis, both_protocols
    ):
        """Zero tokens release nothing; otherwise the protocol in force decides."""
        f, tenant = db_session_factory, T(f"po-hold-{uuid.uuid4()}")
        await _seed(f, make_budget(tenant=tenant, cap=self.CAP))
        hold = (await _reserve(f, redis, tenant, 500))["reservation_id"]
        for used, left in ((0, 500), (70, 0 if both_protocols else 430)):
            event = self._event(tenant, uuid.uuid4(), used, hold, budget_scope="shared")
            assert await flush_costs([event], f, redis) == 1
            assert await self._in_flight(f, redis, tenant, scope=SHARED) == left


class TestReadsAndReset:
    async def test_aggregate_reports_each_scope_apart(self, app_client, db_session_factory):
        tenant, a, b = T("po-status"), uuid.uuid4(), uuid.uuid4()
        await _seed(
            db_session_factory,
            make_budget(tenant=tenant, cap=1_000, consumed=100),
            make_budget(tenant=tenant, cap=500, consumed=200, license_id=a, scope=PAID),
            make_budget(tenant=tenant, cap=300, license_id=b, scope=PAID),
        )
        for path in (f"check?tenant_id={tenant}", f"status/{tenant}"):
            data = app_client.get(f"/api/budget/{path}").json()["data"]
            assert (data["total_remaining"], data["budget_count"]) == (900, 1)
            assert [x["scope"] for x in data["budgets"]] == ["shared"]
            assert {
                (x["license_id"], x["remaining_tokens"], x["scope"])
                for x in data["paid_only_budgets"]
            } == {(str(a), 300, "paid_only"), (str(b), 300, "paid_only")}

    async def test_reset_touches_only_the_named_scope(self, app_client, db_session_factory):
        f, tenant, a, b = db_session_factory, T("po-reset"), uuid.uuid4(), uuid.uuid4()
        pool = make_budget(tenant=tenant, cap=1_000, consumed=10)
        paid_a = make_budget(tenant=tenant, cap=1_000, consumed=20, license_id=a, scope=PAID)
        paid_b = make_budget(tenant=tenant, cap=1_000, consumed=30, license_id=b, scope=PAID)
        await _seed(f, pool, paid_a, paid_b)

        async def consumed():
            return [await _consumed(f, r) for r in (pool, paid_a, paid_b)]

        def reset(**body):
            return app_client.post(f"/api/budget/reset/{tenant}", json=body)

        assert reset().json()["data"]["previous_consumed_total"] == 10
        assert await consumed() == [0, 20, 30]
        one = reset(scope="paid_only", license_id=str(a)).json()["data"]
        assert one["budget_ids"] == [str(paid_a.id)]
        assert await consumed() == [0, 0, 30]
        assert reset(scope="paid_only", license_id=str(uuid.uuid4())).status_code == 404
        for bad in ({"scope": "paid_only"}, {"scope": "paid"}, {"license_id": str(a)}):
            assert reset(**bad).status_code == 422
        assert await consumed() == [0, 0, 30]

    @patch("services.billing.fetch_licenses", new_callable=AsyncMock)
    async def test_monthly_report_keeps_paid_tokens_out_of_the_shared_budget(
        self, mock_fetch, db_session_factory, test_settings
    ):
        from services.billing import generate_billing

        mock_fetch.return_value = []
        f, tenant, lic = db_session_factory, T("po-report"), uuid.uuid4()
        event = {"provider": "p", "model": "m", "service_key": "s", "output_tokens": 0}
        in_month = datetime(2026, 3, 9, tzinfo=UTC)
        await _seed(
            f,
            make_budget(tenant=tenant, cap=1_000, license_id=lic, starts_at=in_month),
            make_budget(tenant=tenant, cap=9_000, license_id=lic, scope=PAID, starts_at=in_month),
            MeteringDaily(
                tenant_id=tenant,
                license_id=lic,
                app_id=uuid.uuid4(),
                plan_id=uuid.uuid4(),
                service_key="s",
                bucket_date=date(2026, 3, 9),
                request_count=1,
                denied_count=0,
            ),
            TokenUsage(
                tenant_id=tenant,
                license_id=lic,
                period_type="monthly",
                period_start=date(2026, 3, 1),
                input_tokens=700,
                output_tokens=0,
                total_tokens=700,
            ),
            CostEvent(
                tenant_id=tenant,
                license_id=lic,
                input_tokens=600,
                budget_scope="paid_only",
                created_at=in_month,
                **event,
            ),
            CostEvent(
                tenant_id=tenant,
                license_id=lic,
                input_tokens=5_000,
                budget_scope="paid_only",
                created_at=in_month + timedelta(days=40),
                **event,
            ),
        )
        async with f() as s:
            report = await generate_billing(tenant, "2026-03", s, test_settings)
        tokens = report["licenses"][0]["tokens"]
        assert tokens["input_tokens"] == 700
        assert (tokens["budget_tokens"], tokens["budget_remaining"], tokens["budget_pct"]) == (
            1_000,
            900,
            10.0,
        )

    async def test_paid_tokens_ignore_events_excluded_from_billing(self, db_session_factory):
        """An excluded event never reached ``token_usage``, so it must not be subtracted."""
        from services.billing import _paid_only_tokens

        f, tenant, lic = db_session_factory, T("po-excluded"), uuid.uuid4()

        def event(tokens, excluded):
            return CostEvent(
                tenant_id=tenant,
                license_id=lic,
                provider="p",
                model="m",
                service_key="s",
                input_tokens=tokens,
                output_tokens=0,
                budget_scope="paid_only",
                excluded_from_billing=excluded,
                created_at=datetime(2026, 3, 9, tzinfo=UTC),
            )

        await _seed(
            f,
            make_budget(tenant=tenant, cap=9_000, license_id=lic, scope=PAID),
            event(600, False),
            event(5_000, True),
        )
        async with f() as s:
            tokens = await _paid_only_tokens(
                s, tenant, start=date(2026, 3, 1), end=date(2026, 4, 1)
            )
        assert tokens == {str(lic): 600}

    def test_audit_keeps_paid_rows_out_of_the_tenant_and_shared_licence_arms(self):
        lic = uuid.uuid4()

        def row(cap, consumed, scope, licence):
            return BudgetUtilisation(
                budget_id=uuid.uuid4(),
                tenant_id="t",
                budget_tokens=cap,
                consumed_tokens=consumed,
                stale=False,
                license_id=licence,
                scope=scope,
            )

        shared = [row(1_000, 100, SHARED, NULL_LICENSE_ID), row(1_000, 100, SHARED, lic)]
        now = datetime.now(UTC)
        base = summarise_budget_utilisation(shared, now)
        both = summarise_budget_utilisation([*shared, row(100, 200, PAID, lic)], now)
        assert (both.tenant_max_ratio, both.tenants_over_limit) == (base.tenant_max_ratio, 0)
        assert (both.licences_considered, both.licences_over_limit) == (
            base.licences_considered + 1,
            1,
        )
        assert (both.over_limit, both.licence_max_ratio) == (1, 2.0)

    async def test_audit_loader_reads_the_scope(self, db_session_factory):
        from services.attribution_audit import _BUDGETS_SQL

        f, tenant = db_session_factory, T("po-audit")
        await _seed(f, make_budget(tenant=tenant, cap=1, license_id=uuid.uuid4(), scope=PAID))
        async with f() as s:
            assert [r.scope for r in (await s.execute(_BUDGETS_SQL)).all()] == ["paid_only"]

    def test_duplicate_cleanup_does_not_pair_the_two_scopes(self):
        from scripts.cleanup_duplicate_budgets import BudgetRow, group_rows

        def row(scope):
            return BudgetRow(
                id=str(uuid.uuid4()),
                tenant_id="t",
                license_id="l",
                period="monthly",
                source="license_sync",
                consumed_tokens=0,
                created_at=datetime.now(UTC),
                scope=scope,
            )

        assert [len(g) for g in group_rows([row("shared"), row("paid_only")]).values()] == [1, 1]
