"""Concurrent flushes lock the rows they share in one order.

As the operator, I want two replicas to flush the same licences at the same time, so that
neither batch is rolled back by a deadlock and replayed.

Both flushers add to usage rows with one multi-row upsert, which locks the rows in the
order they are listed. In arrival order, two batches naming the same licences the other
way round each hold a row the other needs. The claim of the producers' event keys is one
multi-row insert too, and two batches can carry the same calls when a producer re-emits.

These tests use three real connections. ``gate`` holds a row that both batches name
between the other two, so each flush stops halfway through its statement.
Once both are waiting the gate opens, and the outcome depends on the row order alone.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Callable, Coroutine
from itertools import permutations
from typing import Any

import pytest
from psycopg.errors import DeadlockDetected
from sqlalchemy import Executable, func, insert, select, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from models.db import (
    NULL_LICENSE_ID,
    CostEvent,
    MeteringMonthlyUsage,
    ProcessedCostEventKey,
    ProcessedCostMessage,
    TokenBudget,
    TokenUsage,
)
from services.consumer import ensure_consumer_groups, reclaim_pending
from services.cost_flusher import flush_costs
from services.event_flusher import flush_events
from settings import Settings
from tests._aggregator_helpers import _make_cost, _make_event
from tests._budget_factory import make_budget
from tests.conftest import T

type Factory = async_sessionmaker[AsyncSession]
type Flush = Callable[[list[dict], Factory, Any], Coroutine[Any, Any, int]]

# Fixed, so that A < B < GATE in every run.
A, B, GATE = (uuid.UUID(int=n) for n in (0xA, 0xB, 0xC))
PLAN = str(uuid.UUID(int=0xD))

_WAITING = text(
    "SELECT count(*) FROM pg_stat_activity "
    "WHERE datname = current_database() AND wait_event_type = 'Lock'"
)


async def _are_waiting(factory: Factory, connections: int) -> None:
    async with asyncio.timeout(20):
        while True:
            async with factory() as s:
                if await s.scalar(_WAITING) == connections:
                    return
            await asyncio.sleep(0.02)


async def _flush_both(
    factory: Factory, hold: Executable, flush: Flush, first: list[dict], second: list[dict]
) -> list[int | BaseException]:
    """Run two flushes that both stop inside the statement that needs the row in ``hold``."""
    async with factory() as gate:
        await gate.execute(hold)
        flushes = [asyncio.create_task(flush(batch, factory, None)) for batch in (first, second)]
        try:
            await _are_waiting(factory, 2)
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
        select(TokenUsage.id).where(TokenUsage.license_id == GATE).with_for_update(),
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
    m = MeteringMonthlyUsage
    results = await _flush_both(
        f,
        select(m.id).where(m.license_id == GATE).with_for_update(),
        flush_events,
        [event(A), event(GATE), event(B), event(A, "denied_budget")],
        [event(B), event(GATE), event(A), event(A)],
    )
    assert results == [4, 4]

    async with f() as s:
        rows = await s.execute(
            select(m.license_id, m.request_count, m.denied_count, m.budget_denied_count)
        )
        assert sorted(rows.all()) == [(A, 3, 1, 1), (B, 2, 0, 0), (GATE, 3, 0, 0)]
        assert await s.scalar(select(func.count()).select_from(m)) == 3


def _keys_in_opposite_order() -> tuple[str, str, str]:
    """Three event keys that a ``set`` yields in the order they were added, both ways round.

    The order of strings in a set changes with the hash seed of the process, and two
    replicas have two seeds. In one process, keys whose hashes collide do the same.
    """
    for keys in permutations([f"call-{n}" for n in range(200)], 3):
        back = keys[::-1]
        if tuple(set(keys)) == keys and tuple(set(back)) == back:
            return keys
    raise AssertionError("no colliding keys found")


async def test_cost_flushes_naming_event_keys_in_opposite_order_both_commit(db_session_factory):
    f, tenant = db_session_factory, T("event-key-order")
    first, shared, last = _keys_in_opposite_order()

    def batch(*keys: str) -> list[dict]:
        return [_make_cost(tenant_id=tenant, license_id=str(A), event_key=k) for k in keys]

    # The gate claims the middle key and then gives it up, so both flushes want all three.
    results = await _flush_both(
        f,
        insert(ProcessedCostEventKey).values(event_key=shared),
        flush_costs,
        batch(first, shared, last),
        batch(last, shared, first),
    )
    # One flush claims every call. The other waits for it and then finds them all claimed.
    assert sorted(results, key=str) == [0, 3]
    async with f() as s:
        stored = await s.scalars(select(CostEvent.event_key))
        assert sorted(stored.all()) == sorted([first, shared, last])


async def test_a_batch_rolled_back_by_a_deadlock_is_charged_once_on_replay(
    db_session_factory, fake_redis
):
    """Given a flush that loses a deadlock on its event keys, when its messages are
    replayed, then every call in them is charged once: none twice, none lost.
    """
    f, tenant = db_session_factory, T("event-key-replay")
    settings = Settings(consumer_pel_reclaim_min_idle_seconds=0)
    stream, group = settings.costs_stream, settings.consumer_group
    await ensure_consumer_groups(fake_redis, settings)
    async with f() as s:
        s.add(make_budget(tenant=tenant, cap=1_000_000))
        await s.commit()

    def call(key: str, tokens: int) -> dict:
        return _make_cost(
            tenant_id=tenant,
            license_id=str(A),
            event_key=key,
            input_tokens=str(tokens),
            output_tokens="0",
        )

    async def deliver(*calls: dict) -> None:
        for c in calls:
            await fake_redis.xadd(stream, c)
        await fake_redis.xreadgroup(group, "stopped-pod", {stream: ">"})

    async def replay() -> int:
        costs: list[dict] = []
        await reclaim_pending(fake_redis, settings, [], costs)
        return await flush_costs(costs, f, fake_redis, group)

    async def pending() -> int:
        return (await fake_redis.xpending(stream, group))["pending"]

    async def charged() -> tuple[int, int]:
        async with f() as s:
            budget = await s.scalar(
                select(TokenBudget.consumed_tokens).where(TokenBudget.tenant_id == tenant)
            )
            usage = await s.scalar(
                select(TokenUsage.total_tokens).where(TokenUsage.period_type == "monthly")
            )
        return budget or 0, usage or 0

    await deliver(call("k1", 10), call("k2", 200), call("k3", 3000))
    async with f() as rival:
        await rival.execute(insert(ProcessedCostEventKey).values(event_key="k2"))
        flush = asyncio.create_task(replay())
        # The flush holds k1 and waits for k2; asking for k1 closes the circle. The flush
        # has waited longest, so its own deadlock check fires first and it is rolled back.
        await _are_waiting(f, 1)
        await rival.execute(insert(ProcessedCostEventKey).values(event_key="k1"))
        with pytest.raises(OperationalError) as lost:
            await asyncio.wait_for(flush, 20)
        await rival.rollback()
    assert isinstance(lost.value.orig, DeadlockDetected)

    # Nothing of the batch is stored or charged, and every message is still pending.
    async with f() as s:
        for model in (CostEvent, ProcessedCostEventKey, ProcessedCostMessage):
            assert await s.scalar(select(func.count()).select_from(model)) == 0
    assert await charged() == (0, 0)
    assert await pending() == 3

    # Another replica charges a re-emitted copy of k1 before the replay comes round.
    assert await flush_costs([{**call("k1", 10), "_msg_id": "1-1"}], f, None) == 1
    assert await charged() == (10, 10)

    assert await replay() == 2
    assert await charged() == (3210, 3210)
    assert await pending() == 0

    # The producer sends all three again under new message ids.
    await deliver(call("k1", 10), call("k2", 200), call("k3", 3000))
    assert await replay() == 0
    assert await charged() == (3210, 3210)
    async with f() as s:
        stored = await s.scalars(select(CostEvent.event_key))
        assert sorted(stored.all()) == ["k1", "k2", "k3"]
