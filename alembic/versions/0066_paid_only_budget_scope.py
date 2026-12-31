"""``token_budgets.scope``: a paid-only allowance beside the shared one.

A licence can hold a separate token budget for paid models. It lives in its own
row, so the key that allows one active ``license_sync`` row per (licence, period)
becomes one per (licence, period, scope). Without that, pushing the paid-only
budget would overwrite the shared one.

``billing_cost_events.budget_scope`` records which allowance an event spent. NULL
means the emitter named none, which is ``shared``.

LOCKS. One transaction, ``lock_timeout`` 5s: on contention it aborts and rolls back
whole. ``billing_cost_events`` is locked BEFORE ``token_budgets``, the order the cost
flusher uses, so the two cannot deadlock. Both ADD COLUMNs are catalogue-only (nullable,
or a constant default), so nothing is rewritten or backfilled: existing rows read
``shared``. The CHECKs and the new index scan ``token_budgets`` under ACCESS EXCLUSIVE;
that is a configuration table, not the event ledger. The new unique index exists before
the old one is dropped, and nobody can write in between.

DOWNGRADE. The old schema cannot express ``paid_only``, so a paid-only row that stayed
active would become shared allowance. Active ones are deactivated first (kept as rows,
recorded by the 0046 audit trigger), then the column goes.

Revision ID: 0066_paid_only_budget_scope
Revises: 0065_quota_unlimited_null
Create Date: 2026-12-31
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0066_paid_only_budget_scope"  # <= 32 chars: alembic_version.version_num
down_revision: str | None = "0065_quota_unlimited_null"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# Both mirrored byte-identically in src/db.py ADDITIVE_MIGRATIONS.
_ADD_EVENT_COLUMN = (
    "ALTER TABLE billing_cost_events ADD COLUMN IF NOT EXISTS budget_scope VARCHAR(16)"
)
_ADD_SCOPE_COLUMN = (
    "ALTER TABLE token_budgets ADD COLUMN IF NOT EXISTS scope VARCHAR(16) NOT NULL DEFAULT 'shared'"
)

_NIL = "'00000000-0000-0000-0000-000000000000'::uuid"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(_ADD_EVENT_COLUMN)
    op.execute(_ADD_SCOPE_COLUMN)
    op.execute(
        "ALTER TABLE token_budgets ADD CONSTRAINT ck_token_budgets_scope "
        "CHECK (scope IN ('shared', 'paid_only'))"
    )
    op.execute(
        "ALTER TABLE token_budgets ADD CONSTRAINT ck_token_budgets_paid_only_licence "
        f"CHECK (scope <> 'paid_only' OR license_id <> {_NIL})"
    )
    op.execute(
        "CREATE UNIQUE INDEX uq_token_budgets_license_sync_scope_active "
        "ON token_budgets (license_id, period, scope) "
        f"WHERE source = 'license_sync' AND active AND license_id <> {_NIL}"
    )
    op.execute("DROP INDEX IF EXISTS uq_token_budgets_license_sync_active")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    # Same lock order as upgrade().
    op.execute("ALTER TABLE billing_cost_events DROP COLUMN IF EXISTS budget_scope")
    op.execute(
        "UPDATE token_budgets SET active = false, updated_at = now() "
        "WHERE scope = 'paid_only' AND active"
    )
    op.execute(
        "CREATE UNIQUE INDEX uq_token_budgets_license_sync_active "
        "ON token_budgets (license_id, period) "
        f"WHERE source = 'license_sync' AND active AND license_id <> {_NIL}"
    )
    op.execute("DROP INDEX uq_token_budgets_license_sync_scope_active")
    op.execute("ALTER TABLE token_budgets DROP CONSTRAINT ck_token_budgets_paid_only_licence")
    op.execute("ALTER TABLE token_budgets DROP CONSTRAINT ck_token_budgets_scope")
    op.execute("ALTER TABLE token_budgets DROP COLUMN scope")
