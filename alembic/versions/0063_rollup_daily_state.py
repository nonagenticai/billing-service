"""billing_rollup_daily_state: per-day source fingerprint for dirty-day rollup skipping.

``catchup_daily`` re-rolls the trailing ``daily_reconcile_days`` (default 3)
complete days on every daily pass so a day first rolled from incomplete sources
is restated. That re-roll is idempotent but pays a delete + re-aggregate for
days whose inputs have not changed. This table records, per rolled day, the
source fingerprint computed as the first statement of ``rollup_daily``'s
transaction; ``catchup_daily`` skips a reconcile-window day whose current
fingerprint still matches the recorded one.

The table is created both here and (byte-compatibly) in ``db.ADDITIVE_MIGRATIONS``
so a pod booting ahead of this migration can still write state.

Revision ID: 0063_rollup_daily_state
Revises: 0062_indexes_and_raw_drops
Create Date: 2026-12-23
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0063_rollup_daily_state"  # <= 32 chars: alembic_version.version_num
down_revision: str | None = "0062_indexes_and_raw_drops"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_CREATE = (
    "CREATE TABLE IF NOT EXISTS billing_rollup_daily_state ("
    "bucket_date DATE PRIMARY KEY, "
    "source_fingerprint VARCHAR(128) NOT NULL, "
    "rolled_at TIMESTAMPTZ NOT NULL DEFAULT now())"
)


_ARM_TRUNCATE_GUARD = r"""
DO $do$
BEGIN
    IF to_regprocedure('public.billing_forbid_truncate()') IS NOT NULL
       AND NOT EXISTS (
           SELECT 1 FROM pg_trigger
            WHERE tgrelid = to_regclass('public.billing_rollup_daily_state')
              AND tgname = 'billing_truncate_guard_trg') THEN
        EXECUTE 'CREATE TRIGGER billing_truncate_guard_trg BEFORE TRUNCATE ON '
                'public.billing_rollup_daily_state FOR EACH STATEMENT '
                'EXECUTE FUNCTION public.billing_forbid_truncate()';
    END IF;
END
$do$;
"""


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(_CREATE)
    # 0043's lesson: a table born after 0018 gets the guard trigger explicitly.
    op.execute(_ARM_TRUNCATE_GUARD)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS billing_rollup_daily_state")
