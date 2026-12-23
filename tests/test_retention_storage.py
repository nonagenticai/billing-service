"""Retention for previously unbounded tables and exact stream trimming."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text

from services.rollup_engine import (
    cleanup_old_budget_overage_alerts,
    cleanup_old_dlq_archive,
    cleanup_old_metering_hourly,
    cleanup_old_processed_event_keys,
    trim_stream,
)

pytestmark = pytest.mark.unit

_NOW = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)


async def test_cleanup_old_metering_hourly_deletes_only_expired(db_session_factory):
    from models.db import MeteringHourly

    tenant = str(uuid.uuid4())
    async with db_session_factory() as s:
        s.add(
            MeteringHourly(
                tenant_id=tenant,
                service_key="svc",
                bucket_hour=_NOW - timedelta(days=120),
            )
        )
        s.add(
            MeteringHourly(
                tenant_id=tenant,
                service_key="svc",
                bucket_hour=_NOW - timedelta(hours=2),
            )
        )
        await s.commit()

    deleted = await cleanup_old_metering_hourly(db_session_factory, 90, now=_NOW)
    assert deleted == 1

    async with db_session_factory() as s:
        remaining = (
            (
                await s.execute(
                    text("SELECT bucket_hour FROM billing_metering_hourly WHERE tenant_id = :t"),
                    {"t": tenant},
                )
            )
            .scalars()
            .all()
        )
    assert len(remaining) == 1
    assert remaining[0] > _NOW - timedelta(days=1)


async def test_cleanup_old_processed_event_keys_deletes_only_expired(db_session_factory):
    async with db_session_factory() as s:
        await s.execute(
            text(
                "INSERT INTO processed_cost_event_keys (event_key, processed_at) "
                "VALUES ('old-key', :old), ('fresh-key', :fresh)"
            ),
            {"old": _NOW - timedelta(days=120), "fresh": _NOW - timedelta(days=1)},
        )
        await s.commit()

    deleted = await cleanup_old_processed_event_keys(db_session_factory, 90, now=_NOW)
    assert deleted == 1

    async with db_session_factory() as s:
        keys = (
            (
                await s.execute(
                    text(
                        "SELECT event_key FROM processed_cost_event_keys "
                        "WHERE event_key IN ('old-key', 'fresh-key')"
                    )
                )
            )
            .scalars()
            .all()
        )
    assert keys == ["fresh-key"]


async def test_cleanup_old_dlq_archive_deletes_only_expired(db_session_factory):
    async with db_session_factory() as s:
        await s.execute(
            text(
                "INSERT INTO billing_dlq_archive "
                "(archived_at, stream, dead_entry_id, fields) "
                "VALUES (:old, 's', 'old-entry', '{}'::jsonb), "
                "(:fresh, 's', 'fresh-entry', '{}'::jsonb)"
            ),
            {"old": _NOW - timedelta(days=200), "fresh": _NOW - timedelta(days=1)},
        )
        await s.commit()

    deleted = await cleanup_old_dlq_archive(db_session_factory, 180, now=_NOW)
    assert deleted == 1

    async with db_session_factory() as s:
        ids = (
            (
                await s.execute(
                    text("SELECT dead_entry_id FROM billing_dlq_archive WHERE stream = 's'")
                )
            )
            .scalars()
            .all()
        )
    assert ids == ["fresh-entry"]


async def test_cleanup_old_budget_overage_alerts_deletes_only_expired(db_session_factory):
    budget = str(uuid.uuid4())
    tenant = str(uuid.uuid4())
    async with db_session_factory() as s:
        for threshold, period in (
            (50, _NOW - timedelta(days=500)),
            (75, _NOW - timedelta(days=10)),
        ):
            await s.execute(
                text(
                    "INSERT INTO budget_overage_alerts "
                    "(id, tenant_id, budget_id, threshold_pct, period_start) "
                    "VALUES (gen_random_uuid(), :tenant, :budget, :threshold, :period)"
                ),
                {
                    "tenant": tenant,
                    "budget": budget,
                    "threshold": threshold,
                    "period": period,
                },
            )
        await s.commit()

    deleted = await cleanup_old_budget_overage_alerts(db_session_factory, 13, now=_NOW)
    assert deleted == 1

    async with db_session_factory() as s:
        thresholds = (
            (
                await s.execute(
                    text("SELECT threshold_pct FROM budget_overage_alerts WHERE budget_id = :b"),
                    {"b": budget},
                )
            )
            .scalars()
            .all()
        )
    assert thresholds == [75]


class _FakeRedis:
    def __init__(self) -> None:
        self.calls: list[tuple[str, int, bool]] = []

    async def xtrim(self, stream: str, minid: int, approximate: bool = True) -> int:
        self.calls.append((stream, minid, approximate))
        return 3


async def test_trim_stream_is_exact_so_no_entry_outlives_the_inbox_horizon():
    redis = _FakeRedis()
    removed = await trim_stream(redis, "billing:costs", max_age_hours=36)
    assert removed == 3
    assert len(redis.calls) == 1
    stream, _cutoff_ms, approximate = redis.calls[0]
    assert stream == "billing:costs"
    assert approximate is False, (
        "approximate MINID can keep a macro-node older than the cutoff, which can "
        "then age past the processed_* inbox prune and replay without its dedup row"
    )
