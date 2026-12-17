"""Inference-router usage keeps its requested identifier, app and licence.

Producer → consumer round-trip: a cost event shaped like inference-router's
``cost-event`` field list (``model`` = caller-facing identifier,
``served_model`` = actual upstream model, ``app_id`` = caller app key,
``license_id`` = verified licence) is flushed, rolled up into
``billing_cost_usage_daily`` and read back through ``GET /api/usage/breakdown``
grouped by requested_model, app, license, served model and provider.
"""

from __future__ import annotations

import uuid
from datetime import UTC, date, datetime, time, timedelta

import pytest
from sqlalchemy import select

import auth
import auth_deps
from models.db import AppRegistry, CostEvent, CostUsageDaily
from services.aggregator import flush_costs, rollup_daily
from tests._aggregator_helpers import _make_cost
from tests.conftest import T

PATH = "/api/usage/breakdown"
BEARER = {"Authorization": "Bearer fake"}


def _token(monkeypatch, roles: list[str], sub: str = "test-sa") -> None:
    payload = {"sub": sub, "realm_access": {"roles": roles}}

    async def _fake_decode(_request):
        return payload

    monkeypatch.setattr(auth, "DASHBOARD_AUTH_ENABLED", True)
    monkeypatch.setattr(auth, "_decode_bearer_token", _fake_decode)
    monkeypatch.setattr(auth_deps, "_decode_bearer_token", _fake_decode)


@pytest.fixture(autouse=True)
def _fresh_resolver_caches():
    from services.license_resolver import reset_cache

    reset_cache()
    yield
    reset_cache()


def _yesterday() -> tuple[date, str]:
    day = (datetime.now(UTC) - timedelta(days=1)).date()
    ts = datetime.combine(day, time(3, 0), tzinfo=UTC).isoformat()
    return day, ts


async def _register_app(db_session_factory, *, app_id: uuid.UUID, app_key: str) -> None:
    async with db_session_factory() as session:
        session.add(AppRegistry(app_id=app_id, app_key=app_key))
        await session.commit()


@pytest.mark.unit
async def test_cost_event_round_trip_keeps_four_identifiers_app_and_licence(
    db_session_factory,
):
    tenant = T("ir-usage-four-identifiers")
    license_id = str(uuid.uuid4())
    app_id = uuid.uuid4()
    app_key = f"workers-{uuid.uuid4().hex[:8]}"
    await _register_app(db_session_factory, app_id=app_id, app_key=app_key)
    day, ts = _yesterday()
    cases = [
        ("local-llm", "pgx-local", "local-llm", "7", "3"),
        ("medium", "pgx-local", "local-llm", "11", "2"),
        ("small", "mini3-local", "openbmb/MiniCPM5-15B-A2.5B-MLX", "5", "4"),
        ("large", "deepseek", "deepseek-v4-flash", "9", "6"),
    ]
    buffer = [
        _make_cost(
            tenant_id=tenant,
            license_id=license_id,
            app_id=app_key,
            service_key="inference-router",
            provider=provider,
            model=model,
            served_model=served_model,
            input_tokens=inp,
            output_tokens=outp,
            cost_usd="0.00000000",
            timestamp=ts,
        )
        for model, provider, served_model, inp, outp in cases
    ]
    assert await flush_costs(buffer, db_session_factory, None) == 4

    async with db_session_factory() as session:
        rows = (
            (await session.execute(select(CostEvent).where(CostEvent.tenant_id == tenant)))
            .scalars()
            .all()
        )
    assert len(rows) == 4
    by_model = {row.model: row for row in rows}
    for model, provider, served_model, inp, outp in cases:
        row = by_model[model]
        assert row.served_model == served_model
        assert row.provider == provider
        assert str(row.app_id) == str(app_id)
        assert str(row.license_id) == license_id
        assert row.input_tokens == int(inp)
        assert row.output_tokens == int(outp)

    await rollup_daily(db_session_factory, target_date=day)

    async with db_session_factory() as session:
        usage = (
            (
                await session.execute(
                    select(CostUsageDaily).where(CostUsageDaily.tenant_id == tenant)
                )
            )
            .scalars()
            .all()
        )
    assert {row.requested_model for row in usage} == {
        "local-llm",
        "medium",
        "small",
        "large",
    }
    assert len(usage) == 4
    assert {str(row.license_id) for row in usage} == {license_id}
    assert {str(row.app_id) for row in usage} == {str(app_id)}
    usage_by_model = {row.requested_model: row for row in usage}
    assert usage_by_model["medium"].served_model == "local-llm"
    assert usage_by_model["medium"].provider == "pgx-local"
    assert usage_by_model["small"].served_model == "openbmb/MiniCPM5-15B-A2.5B-MLX"
    assert usage_by_model["large"].served_model == "deepseek-v4-flash"
    assert {row.service_key for row in usage} == {"inference-router"}


@pytest.mark.integration
class TestBreakdownByRequestedModelAppAndLicence:
    @pytest.fixture(autouse=True)
    def _sa(self, monkeypatch):
        _token(monkeypatch, ["license-admin"])

    async def _seed(self, db_session_factory):
        tenant = T("ir-usage-api")
        license_id = str(uuid.uuid4())
        app_id = uuid.uuid4()
        app_key = f"workers-{uuid.uuid4().hex[:8]}"
        await _register_app(db_session_factory, app_id=app_id, app_key=app_key)
        day, ts = _yesterday()
        cases = [
            ("local-llm", "pgx-local", "local-llm"),
            ("medium", "pgx-local", "local-llm"),
            ("small", "mini3-local", "openbmb/MiniCPM5-15B-A2.5B-MLX"),
            ("large", "deepseek", "deepseek-v4-flash"),
        ]
        buffer = [
            _make_cost(
                tenant_id=tenant,
                license_id=license_id,
                app_id=app_key,
                service_key="inference-router",
                provider=provider,
                model=model,
                served_model=served_model,
                cost_usd="0.00000000",
                timestamp=ts,
            )
            for model, provider, served_model in cases
        ]
        assert await flush_costs(buffer, db_session_factory, None) == 4
        await rollup_daily(db_session_factory, target_date=day)
        return tenant, day, license_id, app_key

    async def test_groups_four_requested_model_identifiers_with_app_and_licence(
        self, app_client, db_session_factory
    ):
        tenant, day, license_id, app_key = await self._seed(db_session_factory)
        response = app_client.get(
            PATH,
            params={
                "tenant_id": tenant,
                "from": day.isoformat(),
                "to": day.isoformat(),
                "group_by": "requested_model,app,license,model,provider",
            },
            headers=BEARER,
        )
        assert response.status_code == 200, response.text
        rows = response.json()["data"]["rows"]
        assert len(rows) == 4
        dims = {row["dims"]["requested_model"]: row["dims"] for row in rows}
        assert set(dims) == {"local-llm", "medium", "small", "large"}
        for model, served, provider in [
            ("local-llm", "local-llm", "pgx-local"),
            ("medium", "local-llm", "pgx-local"),
            ("small", "openbmb/MiniCPM5-15B-A2.5B-MLX", "mini3-local"),
            ("large", "deepseek-v4-flash", "deepseek"),
        ]:
            assert dims[model]["app"] == app_key
            assert dims[model]["license"] == license_id
            assert dims[model]["model"] == served
            assert dims[model]["provider"] == provider

    async def test_service_key_filter_isolates_inference_router_usage(
        self, app_client, db_session_factory
    ):
        tenant, day, license_id, app_key = await self._seed(db_session_factory)
        other = _make_cost(
            tenant_id=tenant,
            license_id=license_id,
            app_id=app_key,
            service_key="other-service",
            provider="pgx-local",
            model="medium",
            served_model="local-llm",
            cost_usd="0.00000000",
            timestamp=datetime.combine(day, time(3, 30), tzinfo=UTC).isoformat(),
        )
        assert await flush_costs([other], db_session_factory, None) == 1
        await rollup_daily(db_session_factory, target_date=day)

        scoped = app_client.get(
            PATH,
            params={
                "tenant_id": tenant,
                "from": day.isoformat(),
                "to": day.isoformat(),
                "group_by": "requested_model,app,license",
                "service_key": "inference-router",
            },
            headers=BEARER,
        )
        assert scoped.status_code == 200, scoped.text
        rows = scoped.json()["data"]["rows"]
        assert {row["dims"]["requested_model"] for row in rows} == {
            "local-llm",
            "medium",
            "small",
            "large",
        }
        assert len(rows) == 4
        assert all(row["dims"]["app"] == app_key for row in rows)
        assert all(row["dims"]["license"] == license_id for row in rows)

        unscoped = app_client.get(
            PATH,
            params={
                "tenant_id": tenant,
                "from": day.isoformat(),
                "to": day.isoformat(),
                "group_by": "service_key",
            },
            headers=BEARER,
        )
        assert unscoped.status_code == 200, unscoped.text
        keys = {
            row["dims"]["service_key"]: row["events"] for row in unscoped.json()["data"]["rows"]
        }
        assert keys == {"inference-router": 4, "other-service": 1}

    async def test_filters_by_requested_model_and_licence(self, app_client, db_session_factory):
        tenant, day, license_id, _app_key = await self._seed(db_session_factory)
        common = {
            "tenant_id": tenant,
            "from": day.isoformat(),
            "to": day.isoformat(),
            "group_by": "requested_model",
        }
        medium = app_client.get(
            PATH, params={**common, "requested_model": "medium"}, headers=BEARER
        )
        assert medium.status_code == 200, medium.text
        medium_rows = medium.json()["data"]["rows"]
        assert [row["dims"]["requested_model"] for row in medium_rows] == ["medium"]

        licensed = app_client.get(PATH, params={**common, "license": license_id}, headers=BEARER)
        assert licensed.status_code == 200, licensed.text
        assert len(licensed.json()["data"]["rows"]) == 4

        unlicensed = app_client.get(PATH, params={**common, "license": "none"}, headers=BEARER)
        assert unlicensed.status_code == 200, unlicensed.text
        assert unlicensed.json()["data"]["rows"] == []


@pytest.mark.unit
async def test_empty_served_model_on_a_failed_attempt_does_not_become_the_requested_model(
    db_session_factory,
):
    tenant = T("ir-usage-failed-attempt")
    license_id = str(uuid.uuid4())
    day, ts = _yesterday()
    buffer = [
        _make_cost(
            tenant_id=tenant,
            license_id=license_id,
            service_key="inference-router",
            provider="stub-fail",
            model="medium",
            served_model="",
            input_tokens="0",
            output_tokens="0",
            cost_usd="0.00000000",
            timestamp=ts,
        )
    ]
    assert await flush_costs(buffer, db_session_factory, None) == 1

    async with db_session_factory() as session:
        row = (
            await session.execute(select(CostEvent).where(CostEvent.tenant_id == tenant))
        ).scalar_one()
    assert row.model == "medium"
    assert row.served_model is None

    await rollup_daily(db_session_factory, target_date=day)
    async with db_session_factory() as session:
        usage = (
            await session.execute(select(CostUsageDaily).where(CostUsageDaily.tenant_id == tenant))
        ).scalar_one()
    assert usage.requested_model == "medium"
    assert usage.served_model == "__unknown__"
    assert str(usage.license_id) == license_id
