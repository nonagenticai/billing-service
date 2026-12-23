"""billing_metering_events: monthly RANGE partitions on created_at.

``billing_metering_events`` was the last raw ledger still plain
(``relkind = 'r'``), with retention as a batched row DELETE over 90 days of
rows. ``billing_cost_events`` is monthly RANGE-partitioned on ``created_at``
with partition-native retention (``drop_old_cost_partitions`` DROPs aged
partitions). This migration gives the metering ledger the same shape:

* renames the existing plain table and its indexes, creates a partitioned
  parent (PK ``(id, created_at)`` — the partition key must be in the PK) with
  the same indexes, copies every row into the matching monthly partition, and
  drops the plain table;
* installs ``public.create_metering_events_partition_for(p_year, p_month)`` with
  explicit UTC bounds and all four statement triggers attached to every minted
  partition (delete audit, truncate audit, intent guard, metering state gate) —
  Postgres does not rely on cloning statement-level triggers to partitions;
* attaches those four triggers to the parent as well;
* creates partitions from the oldest existing row's month (or a 12-month
  historical runway before the current month when the table is empty) through
  three months ahead.

Revision ID: 0064_metering_events_partitions
Revises: 0063_rollup_daily_state
Create Date: 2026-12-23
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0064_metering_events_partitions"  # <= 32 chars: alembic_version.version_num
down_revision: str | None = "0063_rollup_daily_state"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

#: Column list, in the order captured from the pre-migration table. Spelled
#: explicitly on both sides of the copy so the row source and destination can
#: never drift by position.
_COLUMNS = (
    "id, tenant_id, license_id, app_id, plan_id, method, path, service_key, "
    "status, source_ip, created_at, subject_id, plan_code, tenant_name, event_ts, "
    "project_id, retarget_tenant_id, actor_id"
)

_PLAIN_DDL = """
CREATE TABLE public.{name} (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    license_id uuid,
    app_id uuid,
    plan_id uuid,
    method character varying(10) NOT NULL,
    path character varying(512) NOT NULL,
    service_key character varying(64) NOT NULL,
    status character varying(64) NOT NULL,
    source_ip character varying(45),
    created_at timestamp with time zone NOT NULL,
    subject_id uuid,
    plan_code character varying(64),
    tenant_name character varying(255) NOT NULL,
    event_ts timestamp with time zone,
    project_id uuid,
    retarget_tenant_id uuid,
    actor_id uuid,
    CONSTRAINT {pk} PRIMARY KEY (id)
)
"""

_PARTITIONED_DDL = """
CREATE TABLE public.billing_metering_events (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    license_id uuid,
    app_id uuid,
    plan_id uuid,
    method character varying(10) NOT NULL,
    path character varying(512) NOT NULL,
    service_key character varying(64) NOT NULL,
    status character varying(64) NOT NULL,
    source_ip character varying(45),
    created_at timestamp with time zone NOT NULL,
    subject_id uuid,
    plan_code character varying(64),
    tenant_name character varying(255) NOT NULL,
    event_ts timestamp with time zone,
    project_id uuid,
    retarget_tenant_id uuid,
    actor_id uuid,
    CONSTRAINT billing_metering_events_pkey PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at)
"""

_PARENT_TRIGGERS = (
    "DROP TRIGGER IF EXISTS billing_delete_audit_trg ON public.billing_metering_events",
    "CREATE TRIGGER billing_delete_audit_trg AFTER DELETE ON public.billing_metering_events "
    "REFERENCING OLD TABLE AS deleted FOR EACH STATEMENT "
    "EXECUTE FUNCTION public.billing_audit_deleted_rows()",
    "DROP TRIGGER IF EXISTS billing_truncate_audit_trg ON public.billing_metering_events",
    "CREATE TRIGGER billing_truncate_audit_trg AFTER TRUNCATE ON public.billing_metering_events "
    "FOR EACH STATEMENT EXECUTE FUNCTION public.billing_audit_deleted_rows()",
    "DROP TRIGGER IF EXISTS billing_truncate_guard_trg ON public.billing_metering_events",
    "CREATE TRIGGER billing_truncate_guard_trg BEFORE TRUNCATE "
    "ON public.billing_metering_events FOR EACH STATEMENT "
    "EXECUTE FUNCTION public.billing_forbid_truncate()",
    "DROP TRIGGER IF EXISTS billing_unrolled_metering_truncate_guard_trg "
    "ON public.billing_metering_events",
    "CREATE TRIGGER billing_unrolled_metering_truncate_guard_trg BEFORE TRUNCATE "
    "ON public.billing_metering_events FOR EACH STATEMENT "
    "EXECUTE FUNCTION public.billing_forbid_unrolled_metering_truncate()",
)

_PARTITION_FN_DDL = r"""
CREATE OR REPLACE FUNCTION public.create_metering_events_partition_for(p_year integer, p_month integer)
 RETURNS text
 LANGUAGE plpgsql
AS $function$
        DECLARE
            partition_name TEXT;
            from_date TEXT;
            to_date TEXT;
            next_year integer;
            next_month integer;
        BEGIN
            partition_name := format('billing_metering_events_%s_%s',
                lpad(p_year::text, 4, '0'),
                lpad(p_month::text, 2, '0'));
            next_year := CASE WHEN p_month = 12 THEN p_year + 1 ELSE p_year END;
            next_month := CASE WHEN p_month = 12 THEN 1 ELSE p_month + 1 END;
            from_date := format('%s-%s-01 00:00:00+00',
                lpad(p_year::text, 4, '0'),
                lpad(p_month::text, 2, '0'));
            to_date := format('%s-%s-01 00:00:00+00',
                lpad(next_year::text, 4, '0'),
                lpad(next_month::text, 2, '0'));

            EXECUTE format(
                'CREATE TABLE IF NOT EXISTS %I PARTITION OF billing_metering_events
                 FOR VALUES FROM (%L) TO (%L)',
                partition_name, from_date, to_date
            );

            EXECUTE format(
                'DROP TRIGGER IF EXISTS billing_delete_audit_trg ON public.%I',
                partition_name);
            EXECUTE format(
                'CREATE TRIGGER billing_delete_audit_trg AFTER DELETE ON public.%I '
                'REFERENCING OLD TABLE AS deleted FOR EACH STATEMENT '
                'EXECUTE FUNCTION public.billing_audit_deleted_rows()',
                partition_name);
            EXECUTE format(
                'DROP TRIGGER IF EXISTS billing_truncate_audit_trg ON public.%I',
                partition_name);
            EXECUTE format(
                'CREATE TRIGGER billing_truncate_audit_trg AFTER TRUNCATE ON public.%I '
                'FOR EACH STATEMENT EXECUTE FUNCTION public.billing_audit_deleted_rows()',
                partition_name);
            EXECUTE format(
                'DROP TRIGGER IF EXISTS billing_truncate_guard_trg ON public.%I',
                partition_name);
            EXECUTE format(
                'CREATE TRIGGER billing_truncate_guard_trg BEFORE TRUNCATE ON public.%I '
                'FOR EACH STATEMENT EXECUTE FUNCTION public.billing_forbid_truncate()',
                partition_name);
            EXECUTE format(
                'DROP TRIGGER IF EXISTS billing_unrolled_metering_truncate_guard_trg '
                'ON public.%I',
                partition_name);
            EXECUTE format(
                'CREATE TRIGGER billing_unrolled_metering_truncate_guard_trg '
                'BEFORE TRUNCATE ON public.%I FOR EACH STATEMENT '
                'EXECUTE FUNCTION public.billing_forbid_unrolled_metering_truncate()',
                partition_name);

            RETURN partition_name;
        END
        $function$;
"""

_CREATE_PARTITIONS_DO = r"""
DO $do$
DECLARE
    v_min timestamptz;
    v_start date;
    v_end date;
    y int;
    m int;
BEGIN
    SELECT min(created_at) INTO v_min FROM public.billing_metering_events_plain;
    -- Rows exist (the production post-wipe ledger): cover from the oldest row's
    -- month. Empty table (a fresh install / an alembic-built test template):
    -- keep a 12-month historical runway before the current month so backdated
    -- inserts (imported history, fixed-date fixtures) have a partition too.
    IF v_min IS NULL THEN
        v_start := date_trunc('month', now() AT TIME ZONE 'UTC' - interval '12 months')::date;
    ELSE
        v_start := date_trunc('month', v_min)::date;
    END IF;
    v_end := date_trunc('month', (now() AT TIME ZONE 'UTC') + interval '3 months')::date;
    y := extract(year FROM v_start)::int;
    m := extract(month FROM v_start)::int;
    WHILE make_date(y, m, 1) <= v_end LOOP
        PERFORM public.create_metering_events_partition_for(y, m);
        m := m + 1;
        IF m > 12 THEN
            m := 1;
            y := y + 1;
        END IF;
    END LOOP;
END
$do$;
"""


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    # 1. Move the plain table out of the way, freeing its table/index names.
    op.execute("ALTER TABLE public.billing_metering_events RENAME TO billing_metering_events_plain")
    op.execute(
        "ALTER TABLE public.billing_metering_events_plain "
        "RENAME CONSTRAINT metering_events_pkey TO metering_events_plain_pkey"
    )
    op.execute("ALTER INDEX public.ix_events_created RENAME TO ix_events_created_plain")
    op.execute("ALTER INDEX public.ix_events_event_ts RENAME TO ix_events_event_ts_plain")

    # 2. New partitioned parent + its partitioned indexes.
    op.execute(_PARTITIONED_DDL)
    op.execute(
        "CREATE INDEX ix_events_created ON public.billing_metering_events USING btree (created_at)"
    )
    op.execute(
        "CREATE INDEX ix_events_event_ts ON public.billing_metering_events "
        "USING btree (event_ts) WHERE event_ts IS NOT NULL"
    )

    # 3. Parent-level triggers. Created before the partitions so any cloning
    #    happens cleanly; the minting function re-asserts all four on each child.
    for stmt in _PARENT_TRIGGERS:
        op.execute(stmt)

    # 4. Minting function and the partitions covering existing rows through +3 months.
    op.execute(_PARTITION_FN_DDL)
    op.execute(_CREATE_PARTITIONS_DO)

    # 5. Copy existing rows, then drop the plain table (and its temp indexes).
    op.execute(
        f"INSERT INTO public.billing_metering_events ({_COLUMNS}) "
        f"SELECT {_COLUMNS} FROM public.billing_metering_events_plain"
    )
    op.execute("DROP TABLE public.billing_metering_events_plain")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(_PLAIN_DDL.format(name="billing_metering_events_plain", pk="metering_events_pkey"))
    op.execute(
        f"INSERT INTO public.billing_metering_events_plain ({_COLUMNS}) "
        f"SELECT {_COLUMNS} FROM public.billing_metering_events"
    )
    op.execute("DROP TABLE public.billing_metering_events")
    op.execute("ALTER TABLE public.billing_metering_events_plain RENAME TO billing_metering_events")
    op.execute(
        "CREATE INDEX ix_events_created ON public.billing_metering_events USING btree (created_at)"
    )
    op.execute(
        "CREATE INDEX ix_events_event_ts ON public.billing_metering_events "
        "USING btree (event_ts) WHERE event_ts IS NOT NULL"
    )
    for stmt in _PARENT_TRIGGERS:
        op.execute(stmt)
    op.execute(
        "DROP FUNCTION IF EXISTS public.create_metering_events_partition_for(integer, integer)"
    )
