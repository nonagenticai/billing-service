"""billing_cost_usage_daily: requested_model + license_id dimensions.

The cross rollup previously carried only the served model and derived the app
from the licence; it could not answer "which caller-facing model identifier was
used" (local-llm vs medium, large vs deepseek-v4-flash collapse on served_model)
or group by licence. Both columns are additive; existing rows receive the
explicit unknown sentinels and the trailing reconcile window re-rolls complete
days with the new grain.

Revision ID: 0057_cost_usage_model_license
Revises: 0056_tenant_config_name_default
Create Date: 2026-12-17
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0057_cost_usage_model_license"  # <= 32 chars: alembic_version.version_num
down_revision: str | None = "0056_tenant_config_name_default"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_NULL_LICENSE = "00000000-0000-0000-0000-000000000000"

ADD_REQUESTED_MODEL = (
    "ALTER TABLE billing_cost_usage_daily ADD COLUMN IF NOT EXISTS "
    "requested_model VARCHAR(128) NOT NULL DEFAULT '__unknown__'"
)
ADD_LICENSE_ID = (
    "ALTER TABLE billing_cost_usage_daily ADD COLUMN IF NOT EXISTS "
    f"license_id UUID NOT NULL DEFAULT '{_NULL_LICENSE}'::uuid"
)
DROP_CONSTRAINT = (
    "ALTER TABLE billing_cost_usage_daily DROP CONSTRAINT IF EXISTS uq_cost_usage_daily"
)
ADD_CONSTRAINT = (
    "ALTER TABLE billing_cost_usage_daily ADD CONSTRAINT uq_cost_usage_daily UNIQUE ("
    "bucket_date, tenant_id, license_id, project_id, actor_id, app_id, funding, provider, "
    "requested_model, served_model)"
)
ADD_OLD_CONSTRAINT = (
    "ALTER TABLE billing_cost_usage_daily ADD CONSTRAINT uq_cost_usage_daily UNIQUE ("
    "bucket_date, tenant_id, project_id, actor_id, app_id, funding, provider, served_model)"
)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(ADD_REQUESTED_MODEL)
    op.execute(ADD_LICENSE_ID)
    op.execute(DROP_CONSTRAINT)
    op.execute(ADD_CONSTRAINT)


def downgrade() -> None:
    op.execute(DROP_CONSTRAINT)
    op.execute("ALTER TABLE billing_cost_usage_daily DROP COLUMN IF EXISTS requested_model")
    op.execute("ALTER TABLE billing_cost_usage_daily DROP COLUMN IF EXISTS license_id")
    op.execute(ADD_OLD_CONSTRAINT)
