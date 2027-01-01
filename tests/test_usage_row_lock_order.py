"""Concurrent flushes lock the shared usage rows in one order.

As the operator, I want two replicas to flush the same licences at the same time, so that
neither batch is rolled back by a deadlock and replayed.

Both flushers add to usage rows with one multi-row upsert, which locks the rows in the
order they are listed. In arrival order, two batches naming the same licences the other
way round each hold a row the other needs.

These tests use three real connections. ``gate`` holds the row of a licence that both
batches name between the other two, so each flush stops halfway through its statement.
Once both are waiting the gate opens, and the outcome depends on the row order alone.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Callable, Coroutine
from typing import Any

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from models.db import NULL_LICENSE_ID, MeteringMonthlyUsage, TokenUsage
from services.cost_flusher import flush_costs
from services.event_flusher import flush_events
from tests._aggregator_helpers import _make_cost, _make_event
from tests.conftest import T

type Factory = async_sessionmaker[AsyncSession]
type Flush = Callable[[list[dict], Factory, Any], Coroutine[Any, Any, int]]
type UsageTable = type[TokenUsage] | type[MeteringMonthlyUsage]

# Fixed, so that A < B < GATE in every run.
A, B, GATE = (uuid.UUID(int=n) for n in (0xA, 0xB, 0xC))
PLAN = str(uuid.UUID(int=0xD))

_WAITING = text(
    "SELECT count(*) FROM pg_stat_activity "
    "WHERE datname = current_database() AND wait_event_type = 'Lock'"
)


async def _both_are_waiting(factory: Factory) -> None:
    async with asyncio.timeout(20):
        while True:
            async with factory() as s:
                if await s.scalar(_WAITING) == 2:
                    return
            await asyncio.sleep(0.02)


async def _flush_both(
    factory: Factory, model: UsageTable, flush: Flush, first: list[dict], second: list[dict]
) -> list[int | BaseException]:
    """Run two flushes that are both inside their upsert at the same time."""
    async with factory() as gate:
        await gate.execute(select(model.id).where(model.license_id == GATE).with_for_update())
        flushes = [asyncio.create_task(flush(batch, factory, None)) for batch in (first, second)]
        try:
            await _both_are_waiting(factory)
        finally:
            await gate.rollback()
        return await asyncio.gather(*flushes, return_exceptions=True)


async def test_cost_flushes_naming_licences_in_opposite_order_both_commit(db_session_factory):
    f, tenant = db_session_factory, T("usage-order-cost")

    def cost(licence: uuid.UUID | None, tokens: int) -> dict:
        return _make_cost(
            tenant_id=tenant,
            license_id=str(licence) if licence else "",
            input_tokens=str(tokens),
            output_tokens="1",
        )

    assert await flush_costs([cost(GATE, 1)], f, None) == 1
    # A is named twice in each batch: its tokens add up into one row.
    results = await _flush_both(
        f,
        TokenUsage,
        flush_costs,
        [cost(A, 10), cost(GATE, 20), cost(B, 30), cost(A, 40), cost(None, 50)],
        [cost(None, 500), cost(B, 300), cost(GATE, 200), cost(A, 100), cost(A, 400)],
    )
    assert results == [5, 5]

    async with f() as s:
        rows = await s.execute(
            select(
                TokenUsage.license_id,
                TokenUsage.period_type,
                TokenUsage.input_tokens,
                TokenUsage.output_tokens,
                TokenUsage.total_tokens,
            )
        )
        stored = sorted((str(lic), period, *tokens) for lic, period, *tokens in rows)
    expected = {A: (550, 4), B: (330, 2), GATE: (221, 3), NULL_LICENSE_ID: (550, 2)}
    assert stored == sorted(
        (str(lic), period, inp, out, inp + out)
        for lic, (inp, out) in expected.items()
        for period in ("monthly", "weekly")
    )


async def test_event_flushes_naming_licences_in_opposite_order_both_commit(db_session_factory):
    f, tenant = db_session_factory, T("usage-order-event")

    def event(licence: uuid.UUID, status: str = "allowed") -> dict:
        return _make_event(tenant_id=tenant, license_id=str(licence), plan_id=PLAN, status=status)

    assert await flush_events([event(GATE)], f, None) == 1
    results = await _flush_both(
        f,
        MeteringMonthlyUsage,
        flush_events,
        [event(A), event(GATE), event(B), event(A, "denied_budget")],
        [event(B), event(GATE), event(A), event(A)],
    )
    assert results == [4, 4]

    m = MeteringMonthlyUsage
    async with f() as s:
        rows = await s.execute(
            select(m.license_id, m.request_count, m.denied_count, m.budget_denied_count)
        )
        assert sorted(rows.all()) == [(A, 3, 1, 1), (B, 2, 0, 0), (GATE, 3, 0, 0)]
        assert await s.scalar(select(func.count()).select_from(m)) == 3
