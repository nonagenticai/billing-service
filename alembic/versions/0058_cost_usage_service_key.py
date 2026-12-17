"""billing_cost_usage_daily: service_key dimension.

The cross rollup carries every service_key together in one table; the usage
breakdown read needs to isolate one emitting service (inference-router) while
grouping by requested_model, app and licence. Additive column + unique-key
replacement; older rows receive the explicit 'unknown' sentinel until re-rolled.

Revision ID: 0058_cost_usage_service_key
Revises: 0057_cost_usage_model_license
Create Date: 2026-12-17
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0058_cost_usage_service_key"  # <= 32 chars: alembic_version.version_num
down_revision: str | None = "0057_cost_usage_model_license"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

ADD_SERVICE_KEY = (
    "ALTER TABLE billing_cost_usage_daily ADD COLUMN IF NOT EXISTS "
    "service_key VARCHAR(64) NOT NULL DEFAULT 'unknown'"
)
DROP_CONSTRAINT = (
    "ALTER TABLE billing_cost_usage_daily DROP CONSTRAINT IF EXISTS uq_cost_usage_daily"
)
ADD_CONSTRAINT = (
    "ALTER TABLE billing_cost_usage_daily ADD CONSTRAINT uq_cost_usage_daily UNIQUE ("
    "bucket_date, tenant_id, service_key, license_id, project_id, actor_id, app_id, funding, "
    "provider, requested_model, served_model)"
)
ADD_PREVIOUS_CONSTRAINT = (
    "ALTER TABLE billing_cost_usage_daily ADD CONSTRAINT uq_cost_usage_daily UNIQUE ("
    "bucket_date, tenant_id, license_id, project_id, actor_id, app_id, funding, provider, "
    "requested_model, served_model)"
)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(ADD_SERVICE_KEY)
    op.execute(DROP_CONSTRAINT)
    op.execute(ADD_CONSTRAINT)


def downgrade() -> None:
    op.execute(DROP_CONSTRAINT)
    op.execute("ALTER TABLE billing_cost_usage_daily DROP COLUMN IF EXISTS service_key")
    op.execute(ADD_PREVIOUS_CONSTRAINT)
