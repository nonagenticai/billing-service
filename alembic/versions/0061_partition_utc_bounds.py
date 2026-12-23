"""create_cost_events_partition_for: explicit UTC partition bounds.

The function derived its FROM/TO bounds from unqualified YYYY-MM-01 date
literals. PostgreSQL casts those in the session TimeZone, which in production is
Europe/Amsterdam (pgbouncer session), so a month minted there starts at
YYYY-MM-02 00:00+02 = YYYY-MM-01 22:00 UTC and overlaps the previous
month's partition, whose stored bound is UTC midnight. PostgreSQL refuses the
overlap, the exception aborts the daily pass before catchup and retention, and
after MAX_CONSECUTIVE_ROLLUP_FAILURES leadership is handed over to a replica
that hits the same failure. The first month beyond the frozen baseline
partitions is 2027-06, minted in 2027-03 at cost_partition_months_ahead=3.

The bounds are now explicit +00 timestamptz literals computed by calendar
month arithmetic, independent of the session timezone. Triggers attached by
this body are unchanged from migration 0019 (audit, intent guard and watermark
gate on every minted partition).

Revision ID: 0061_partition_utc_bounds
Revises: 0060_laya_app_cost_rate
Create Date: 2026-12-23
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0061_partition_utc_bounds"  # <= 32 chars: alembic_version.version_num
down_revision: str | None = "0060_laya_app_cost_rate"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

#: The complete function, frozen here exactly as models.db.unrolled_guard
#: derives it (audit + intent guard + watermark gate attachments).
_PARTITION_FN_WITH_UTC_BOUNDS_DDL = r"""

CREATE OR REPLACE FUNCTION public.create_cost_events_partition_for(p_year integer, p_month integer)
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
            partition_name := format('billing_cost_events_%s_%s',
                lpad(p_year::text, 4, '0'),
                lpad(p_month::text, 2, '0'));
            next_year := CASE WHEN p_month = 12 THEN p_year + 1 ELSE p_year END;
            next_month := CASE WHEN p_month = 12 THEN 1 ELSE p_month + 1 END;
            -- Explicit UTC bounds: unqualified timestamps are interpreted in the
            -- session TimeZone (Europe/Amsterdam in production), which shifts the
            -- bounds into an overlap with the previous partition and aborts the
            -- daily pass (the 2027-06 mint would start 2027-05-31 22:00 UTC).
            from_date := format('%s-%s-01 00:00:00+00',
                lpad(p_year::text, 4, '0'),
                lpad(p_month::text, 2, '0'));
            to_date := format('%s-%s-01 00:00:00+00',
                lpad(next_year::text, 4, '0'),
                lpad(next_month::text, 2, '0'));

            EXECUTE format(
                'CREATE TABLE IF NOT EXISTS %I PARTITION OF billing_cost_events
                 FOR VALUES FROM (%L) TO (%L)',
                partition_name, from_date, to_date
            );

            -- Issue #92: a delete aimed at a partition does not fire the
            -- parent's statement trigger, so every minted partition carries
            -- its own. DROP IF EXISTS first keeps this idempotent under the
            -- CREATE TABLE IF NOT EXISTS above.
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

            -- A TRUNCATE aimed at a partition does not fire the parent's
            -- trigger, so every minted partition carries its own guard --
            -- exactly as it carries its own audit trigger above. A partition
            -- created without this is a hole in the control, in precisely the
            -- place the 2026-09-05 truncation landed.
            EXECUTE format(
                'DROP TRIGGER IF EXISTS billing_truncate_guard_trg ON public.%I',
                partition_name);
            EXECUTE format(
                'CREATE TRIGGER billing_truncate_guard_trg BEFORE TRUNCATE ON public.%I '
                'FOR EACH STATEMENT EXECUTE FUNCTION public.billing_forbid_truncate()',
                partition_name);

            -- A TRUNCATE aimed at a partition does not fire the parent's
            -- trigger, so every minted partition carries the watermark gate too
            -- -- exactly as it carries the audit and intent triggers above. A
            -- partition minted without this is a hole in the control in
            -- precisely the place the 2026-09-05 truncation landed.
            EXECUTE format(
                'DROP TRIGGER IF EXISTS billing_unrolled_truncate_guard_trg ON public.%I',
                partition_name);
            EXECUTE format(
                'CREATE TRIGGER billing_unrolled_truncate_guard_trg BEFORE TRUNCATE ON public.%I '
                'FOR EACH STATEMENT EXECUTE FUNCTION public.billing_forbid_unrolled_truncate()',
                partition_name);

            RETURN partition_name;
        END
        $function$;

"""


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(_PARTITION_FN_WITH_UTC_BOUNDS_DDL)


_PREVIOUS_PARTITION_FN_DDL = r"""
CREATE OR REPLACE FUNCTION public.create_cost_events_partition_for(p_year integer, p_month integer)
 RETURNS text
 LANGUAGE plpgsql
AS $function$
        DECLARE
            partition_name TEXT;
            from_date TEXT;
            to_date TEXT;
        BEGIN
            partition_name := format('billing_cost_events_%s_%s',
                lpad(p_year::text, 4, '0'),
                lpad(p_month::text, 2, '0'));
            from_date := format('%s-%s-01',
                lpad(p_year::text, 4, '0'),
                lpad(p_month::text, 2, '0'));
            -- Compute the next month's start by adding 1 month then truncating.
            to_date := to_char(
                (from_date::timestamp + interval '1 month')::date,
                'YYYY-MM-01'
            );

            EXECUTE format(
                'CREATE TABLE IF NOT EXISTS %I PARTITION OF billing_cost_events
                 FOR VALUES FROM (%L) TO (%L)',
                partition_name, from_date, to_date
            );

            -- Issue #92: a delete aimed at a partition does not fire the
            -- parent's statement trigger, so every minted partition carries
            -- its own. DROP IF EXISTS first keeps this idempotent under the
            -- CREATE TABLE IF NOT EXISTS above.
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

            -- A TRUNCATE aimed at a partition does not fire the parent's
            -- trigger, so every minted partition carries its own guard --
            -- exactly as it carries its own audit trigger above. A partition
            -- created without this is a hole in the control, in precisely the
            -- place the 2026-09-05 truncation landed.
            EXECUTE format(
                'DROP TRIGGER IF EXISTS billing_truncate_guard_trg ON public.%I',
                partition_name);
            EXECUTE format(
                'CREATE TRIGGER billing_truncate_guard_trg BEFORE TRUNCATE ON public.%I '
                'FOR EACH STATEMENT EXECUTE FUNCTION public.billing_forbid_truncate()',
                partition_name);

            -- A TRUNCATE aimed at a partition does not fire the parent's
            -- trigger, so every minted partition carries the watermark gate too
            -- -- exactly as it carries the audit and intent triggers above. A
            -- partition minted without this is a hole in the control in
            -- precisely the place the 2026-09-05 truncation landed.
            EXECUTE format(
                'DROP TRIGGER IF EXISTS billing_unrolled_truncate_guard_trg ON public.%I',
                partition_name);
            EXECUTE format(
                'CREATE TRIGGER billing_unrolled_truncate_guard_trg BEFORE TRUNCATE ON public.%I '
                'FOR EACH STATEMENT EXECUTE FUNCTION public.billing_forbid_unrolled_truncate()',
                partition_name);

            RETURN partition_name;
        END
        $function$;
"""


def downgrade() -> None:
    # Restores the 0019 body verbatim (session-timezone-dependent bounds);
    # it is kept only so a rollback of THIS migration leaves the same function
    # the previous revision installed.
    op.execute(_PREVIOUS_PARTITION_FN_DDL)
