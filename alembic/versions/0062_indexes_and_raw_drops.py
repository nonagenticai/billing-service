"""rollup bucket-leading indexes; drop unused raw metering_events indexes.

``billing_metering_hourly`` had no index leading with ``bucket_hour`` (it is the
7th column of ``uq_hourly``) and both daily rollup tables had none leading with
``bucket_date``, so ``max(bucket_hour)``, the lag/gap scans and ``DELETE ...
WHERE bucket_date = :day`` sequentially scanned tables that grow every hour/day.

``billing_metering_events`` carried six indexes but the service only queries it
on ``created_at`` (rollup windows and retention DELETE) and directly on
``event_ts`` for audits: ``ix_events_tenant_created``, ``ix_events_license_created``
and ``ix_events_subject_created`` had no predicate anywhere in ``src/`` (live
``pg_stat_user_indexes`` scans over the table's lifetime: 33 / 13 / 10 against
12,960 for ``ix_events_created``), and ``ix_metering_events_tenant_name`` served
nothing (``tenant_name`` is only read through ``max()`` aggregates, which a
btree cannot answer). Every one was paid on each metering INSERT.

Revision ID: 0062_indexes_and_raw_drops
Revises: 0061_partition_utc_bounds
Create Date: 2026-12-23
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0062_indexes_and_raw_drops"  # <= 32 chars: alembic_version.version_num
down_revision: str | None = "0061_partition_utc_bounds"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_CREATE = (
    "CREATE INDEX IF NOT EXISTS ix_metering_hourly_bucket_hour "
    "ON billing_metering_hourly (bucket_hour)",
    "CREATE INDEX IF NOT EXISTS ix_metering_daily_bucket_date "
    "ON billing_metering_daily (bucket_date)",
    "CREATE INDEX IF NOT EXISTS ix_cost_daily_bucket_date ON billing_cost_daily (bucket_date)",
)

_DROP = (
    "ix_events_tenant_created",
    "ix_events_license_created",
    "ix_events_subject_created",
    "ix_metering_events_tenant_name",
)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    for stmt in _CREATE:
        op.execute(stmt)
    for index in _DROP:
        op.execute(f"DROP INDEX IF EXISTS {index}")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_events_tenant_created "
        "ON billing_metering_events (tenant_id, created_at)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_events_license_created "
        "ON billing_metering_events (license_id, created_at)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_events_subject_created "
        "ON billing_metering_events (subject_id, created_at)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_metering_events_tenant_name "
        "ON billing_metering_events (tenant_name)"
    )
    for index in (
        "ix_metering_hourly_bucket_hour",
        "ix_metering_daily_bucket_date",
        "ix_cost_daily_bucket_date",
    ):
        op.execute(f"DROP INDEX IF EXISTS {index}")
