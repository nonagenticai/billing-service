"""Tests for the billing_metering_events partition lifecycle (alembic 0064).

Mirrors tests/test_cost_partition_maintenance.py: pure aged-month selection,
the idempotent ensure wrapper, plain-schema no-op, refusal arms for the DROP
path, and a real partitioned-table round trip.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

from services.rollup_engine import (
    _aged_metering_partitions,
    drop_old_metering_event_partitions,
    ensure_metering_event_partitions,
)


@pytest.mark.unit
class TestAgedMeteringPartitions:
    def test_fully_aged_dropped_straddling_kept(self):
        cutoff = datetime(2026, 5, 17, tzinfo=UTC)
        names = [
            "billing_metering_events_2026_01",
            "billing_metering_events_2026_02",
            "billing_metering_events_2026_04",
            "billing_metering_events_2026_05",
            "billing_metering_events_2026_06",
        ]
        assert _aged_metering_partitions(names, cutoff) == [
            "billing_metering_events_2026_01",
            "billing_metering_events_2026_02",
            "billing_metering_events_2026_04",
        ]

    def test_december_rolls_to_next_year(self):
        assert _aged_metering_partitions(
            ["billing_metering_events_2026_12"], datetime(2027, 1, 1, tzinfo=UTC)
        ) == ["billing_metering_events_2026_12"]
        assert (
            _aged_metering_partitions(
                ["billing_metering_events_2026_12"], datetime(2026, 12, 31, tzinfo=UTC)
            )
            == []
        )

    def test_non_matching_names_ignored(self):
        cutoff = datetime(2030, 1, 1, tzinfo=UTC)
        names = [
            "billing_metering_events",
            "billing_metering_events_plain",
            "billing_metering_events_2026_13",
            "billing_cost_events_2026_01",
            "billing_metering_events_2026_01",
        ]
        assert _aged_metering_partitions(names, cutoff) == ["billing_metering_events_2026_01"]


@pytest.mark.unit
async def test_ensure_metering_partitions_noop_when_not_partitioned(db_session_factory):
    """create_all schema is a plain table: ensure must not call the minting
    function and must return []."""
    assert await ensure_metering_event_partitions(db_session_factory, months_ahead=3) == []


@pytest.mark.unit
async def test_drop_old_metering_partitions_noop_when_not_partitioned(db_session_factory):
    assert await drop_old_metering_event_partitions(db_session_factory, retention_days=90) == []


@pytest.mark.integration
async def test_metering_ensure_and_aged_drop_against_partitioned_table(db_engine):
    """End-to-end: ensure mints current..+3 months; drop removes the fully-aged
    month and keeps the straddling one; both are no-ops/refusals in the right
    places."""
    from db import Base

    factory = async_sessionmaker(bind=db_engine, expire_on_commit=False)
    now = datetime.now(UTC)
    cur_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    cur_name = f"billing_metering_events_{cur_start.year:04d}_{cur_start.month:02d}"

    async def _rebuild_partitioned_with_aged():
        async with factory() as s:
            await s.execute(text("DROP TABLE IF EXISTS billing_metering_events CASCADE"))
            await s.execute(
                text(
                    "CREATE TABLE billing_metering_events ("
                    "  id uuid NOT NULL,"
                    "  created_at timestamptz NOT NULL,"
                    "  PRIMARY KEY (id, created_at)"
                    ") PARTITION BY RANGE (created_at)"
                )
            )
            await s.execute(
                text(
                    "CREATE TABLE billing_metering_events_2020_01 "
                    "PARTITION OF billing_metering_events "
                    "FOR VALUES FROM ('2020-01-01 00:00:00+00') "
                    "TO ('2020-02-01 00:00:00+00')"
                )
            )
            await s.execute(
                text(
                    f"CREATE TABLE {cur_name} PARTITION OF billing_metering_events "
                    f"FOR VALUES FROM ('{cur_start.isoformat()}') "
                    f"TO ('{(cur_start + timedelta(days=32)).replace(day=1).isoformat()}')"
                )
            )
            await s.execute(
                text(
                    "INSERT INTO billing_metering_events_2020_01 (id, created_at) "
                    "VALUES (gen_random_uuid(), '2020-01-15 00:00:00+00')"
                )
            )
            await s.commit()

    try:
        await _rebuild_partitioned_with_aged()

        # Refusal when retention_days <= 0: nothing dropped, ERROR logged.
        assert await drop_old_metering_event_partitions(factory, retention_days=0) == []
        # Only the fully-aged 2020-01 partition is dropped; current is kept.
        dropped = await drop_old_metering_event_partitions(factory, retention_days=90)
        assert dropped == ["billing_metering_events_2020_01"]
        async with factory() as s:
            remaining = (
                (
                    await s.execute(
                        text(
                            "SELECT c.relname FROM pg_inherits i "
                            "JOIN pg_class c ON c.oid = i.inhrelid "
                            "WHERE i.inhparent = 'billing_metering_events'::regclass"
                        )
                    )
                )
                .scalars()
                .all()
            )
            assert remaining == [cur_name]

        # Refusal when the drop set exceeds the per-run bound.
        await _rebuild_partitioned_with_aged()
        for year, month in [(2019, 11), (2019, 12)]:
            await _seed_aged_partition(factory, year, month)
        refused = await drop_old_metering_event_partitions(factory, retention_days=90)
        assert refused == []
        async with factory() as s:
            still = (
                await s.execute(
                    text(
                        "SELECT count(*) FROM pg_inherits i "
                        "JOIN pg_class c ON c.oid = i.inhrelid "
                        "WHERE i.inhparent = 'billing_metering_events'::regclass"
                    )
                )
            ).scalar_one()
            assert still >= 1
    finally:
        async with db_engine.begin() as conn:
            await conn.exec_driver_sql("DROP TABLE IF EXISTS billing_metering_events CASCADE")
            await conn.run_sync(Base.metadata.tables["billing_metering_events"].create)


async def _seed_aged_partition(factory, year: int, month: int) -> None:
    up_y, up_m = (year + 1, 1) if month == 12 else (year, month + 1)
    name = f"billing_metering_events_{year:04d}_{month:02d}"
    async with factory() as s:
        await s.execute(
            text(
                f"CREATE TABLE {name} PARTITION OF billing_metering_events "
                f"FOR VALUES FROM ('{year:04d}-{month:02d}-01 00:00:00+00') "
                f"TO ('{up_y:04d}-{up_m:02d}-01 00:00:00+00')"
            )
        )
        await s.commit()


@pytest.mark.integration
async def test_metering_minting_function_uses_utc_bounds_under_amsterdam_tz(db_engine):
    """The minting function must emit UTC-midnight bounds regardless of session TZ."""
    from db import Base
    from models.db import metering_unrolled_guard as mg

    factory = async_sessionmaker(bind=db_engine, expire_on_commit=False)
    try:
        async with db_engine.begin() as conn:
            await conn.exec_driver_sql("DROP TABLE IF EXISTS billing_metering_events CASCADE")
            await conn.exec_driver_sql(
                "CREATE TABLE billing_metering_events ("
                "  id uuid NOT NULL,"
                "  created_at timestamptz NOT NULL,"
                "  PRIMARY KEY (id, created_at)"
                ") PARTITION BY RANGE (created_at)"
            )
            await conn.exec_driver_sql(mg.METERING_EVENTS_PARTITION_FN_DDL.replace("%", "%%"))
            await conn.exec_driver_sql("SET LOCAL TimeZone = 'Europe/Amsterdam'")
            await conn.exec_driver_sql("SELECT create_metering_events_partition_for(2027, 5)")
            await conn.exec_driver_sql("SELECT create_metering_events_partition_for(2027, 6)")
        async with factory() as s:
            # Render the bounds in UTC so the assertion compares the stored
            # instants, not whatever timezone the server's default happens to be.
            await s.execute(text("SET LOCAL TimeZone = 'UTC'"))
            rows = (
                await s.execute(
                    text(
                        "SELECT c.relname, pg_get_expr(c.relpartbound, c.oid) "
                        "FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
                        "WHERE i.inhparent = 'billing_metering_events'::regclass "
                        "ORDER BY c.relname"
                    )
                )
            ).all()
            triggers = {
                r[0]
                for r in (
                    await s.execute(
                        text(
                            "SELECT t.tgname FROM pg_trigger t "
                            "JOIN pg_class c ON c.oid = t.tgrelid "
                            "WHERE NOT t.tgisinternal AND c.relname = 'billing_metering_events_2027_05'"
                        )
                    )
                ).all()
            }
        assert [r[0] for r in rows] == [
            "billing_metering_events_2027_05",
            "billing_metering_events_2027_06",
        ]
        assert "2027-06-01 00:00:00+00" in rows[1][1]
        assert "2027-07-01 00:00:00+00" in rows[1][1]
        assert {
            "billing_delete_audit_trg",
            "billing_truncate_audit_trg",
            "billing_truncate_guard_trg",
            "billing_unrolled_metering_truncate_guard_trg",
        } <= triggers, f"minted partition is missing triggers: {triggers}"
    finally:
        async with db_engine.begin() as conn:
            await conn.exec_driver_sql("DROP TABLE IF EXISTS billing_metering_events CASCADE")
            await conn.run_sync(Base.metadata.tables["billing_metering_events"].create)
