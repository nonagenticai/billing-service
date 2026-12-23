"""Dirty-day rollup skipping: catchup_daily re-rolls only days whose sources moved.

``catchup_daily`` re-rolls the trailing ``daily_reconcile_days`` (default 3)
complete days on every daily pass. A day whose inputs have not changed since
the last ``rollup_daily`` pass is skipped: ``rollup_daily`` records a source
fingerprint (``billing_rollup_daily_state``) computed before its aggregates in
the same transaction, and ``catchup_daily`` compares the current fingerprint
against it. ``missing`` days always roll.
"""

from __future__ import annotations

import uuid
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy import delete, func, select

from models.db import CostDaily, CostEvent, MeteringHourly, RollupDailyState
from services.rollup_engine import (
    catchup_daily,
    daily_source_fingerprint,
    rollup_daily,
)
from tests.conftest import T

TODAY = datetime.now(UTC).date()


def _day(n: int) -> date:
    return TODAY - timedelta(days=n)


def _noon(day: date, hour: int = 12) -> datetime:
    return datetime(day.year, day.month, day.day, hour, 0, tzinfo=UTC)


async def _seed_cost(factory, tenant: str, day: date, amount: str = "1.00", hour: int = 12) -> None:
    async with factory() as session:
        session.add(
            CostEvent(
                tenant_id=T(tenant),
                license_id=uuid.uuid4(),
                service_key="inference-router",  # pragma: allowlist secret
                provider="deepseek",
                input_tokens=1000,
                output_tokens=200,
                cost_usd=Decimal(amount),
                created_at=_noon(day, hour),
            )
        )
        await session.commit()


async def _seed_hourly(factory, tenant: str, day: date, request_count: int = 1) -> None:
    async with factory() as session:
        session.add(
            MeteringHourly(
                tenant_id=T(tenant),
                service_key="svc",
                bucket_hour=_noon(day, 10),
                request_count=request_count,
            )
        )
        await session.commit()


async def _fingerprint(factory, day: date) -> str:
    async with factory() as session:
        return await daily_source_fingerprint(session, day)


@pytest.mark.unit
async def test_fingerprint_is_stable_and_moves_with_sources(db_session_factory):
    factory = db_session_factory
    day = _day(3)

    # Empty day: stable across two reads.
    empty1 = await _fingerprint(factory, day)
    empty2 = await _fingerprint(factory, day)
    assert empty1 == empty2

    # New cost event changes it.
    await _seed_cost(factory, "dirty-fp", day)
    with_cost = await _fingerprint(factory, day)
    assert with_cost != empty1

    # Another cost event on the same day changes it again.
    await _seed_cost(factory, "dirty-fp", day, amount="2.00", hour=13)
    with_two = await _fingerprint(factory, day)
    assert with_two != with_cost

    # A metering hourly row for that day changes it.
    await _seed_hourly(factory, "dirty-fp", day, request_count=1)
    with_hourly = await _fingerprint(factory, day)
    assert with_hourly != with_two

    # Rewriting the hourly bucket's counts changes it.
    async with factory() as session:
        row = (
            await session.execute(
                select(MeteringHourly).where(MeteringHourly.tenant_id == T("dirty-fp"))
            )
        ).scalar_one()
        row.request_count = 7
        await session.commit()
    after_update = await _fingerprint(factory, day)
    assert after_update != with_hourly

    # A different day's rows do not affect this day's fingerprint.
    await _seed_cost(factory, "dirty-fp", day + timedelta(days=1))
    assert await _fingerprint(factory, day) == after_update


@pytest.mark.unit
async def test_rollup_daily_records_the_source_fingerprint(db_session_factory):
    factory = db_session_factory
    day = _day(3)
    await _seed_cost(factory, "dirty-state", day)
    before = await _fingerprint(factory, day)

    await rollup_daily(factory, day)

    async with factory() as session:
        state = (
            await session.execute(
                select(RollupDailyState).where(RollupDailyState.bucket_date == day)
            )
        ).scalar_one()
    assert state.source_fingerprint == before, (
        "rollup_daily must record the fingerprint computed before its aggregates "
        "— a recorded digest that differs from the rolled inputs could skip a day"
    )


@pytest.mark.unit
async def test_catchup_skips_unchanged_window_day_and_rolls_a_dirty_one(db_session_factory):
    factory = db_session_factory
    clean = _day(2)
    dirty = _day(3)
    await _seed_cost(factory, "dirty-skip", clean, amount="2.00")
    await _seed_cost(factory, "dirty-skip", dirty, amount="3.00")

    first = await catchup_daily(factory, floor=_day(10), reconcile_days=3, max_days=10)
    # The window includes yesterday (empty, rolled for the first time too).
    assert {clean, dirty} <= set(first.rolled)
    assert first.skipped == []

    # Nothing changed: the next pass skips both window days without calling
    # rollup_daily.
    with patch("services.rollup_engine.rollup_daily", new_callable=AsyncMock) as mocked:
        second = await catchup_daily(factory, floor=_day(10), reconcile_days=3, max_days=10)
    assert mocked.await_count == 0
    assert second.rolled == []
    assert {clean, dirty} <= set(second.skipped)
    assert second.due == 0

    # A late event lands for `dirty` only: that day rolls, `clean` stays skipped.
    await _seed_cost(factory, "dirty-skip", dirty, amount="1.50", hour=15)
    with patch("services.rollup_engine.rollup_daily", wraps=rollup_daily) as wrapped:
        third = await catchup_daily(factory, floor=_day(10), reconcile_days=3, max_days=10)
    assert third.rolled == [dirty]
    assert clean in third.skipped
    assert dirty not in third.skipped
    assert [c.args[1] for c in wrapped.await_args_list] == [dirty]

    # The dirty day's daily sum now includes the late event.
    async with factory() as session:
        total = (
            await session.execute(
                select(func.sum(CostDaily.total_cost_usd)).where(
                    CostDaily.tenant_id == T("dirty-skip"),
                    CostDaily.bucket_date == dirty,
                )
            )
        ).scalar_one()
    assert total == Decimal("4.50")


@pytest.mark.unit
async def test_missing_day_always_rolls_even_with_matching_fingerprint(db_session_factory):
    factory = db_session_factory
    day = _day(2)
    await _seed_cost(factory, "dirty-missing", day)
    await catchup_daily(factory, floor=_day(10), reconcile_days=3, max_days=10)

    # Delete only the daily bucket: the source fingerprint still matches the
    # stored state, but the day is now MISSING and must be rebuilt.
    async with factory() as session:
        await session.execute(
            delete(CostDaily).where(
                CostDaily.tenant_id == T("dirty-missing"), CostDaily.bucket_date == day
            )
        )
        await session.commit()

    result = await catchup_daily(factory, floor=_day(10), reconcile_days=3, max_days=10)
    assert day in result.rolled
    assert day not in result.skipped
