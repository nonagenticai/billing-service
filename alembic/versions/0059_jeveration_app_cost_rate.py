"""billing_app_cost_rates: seed the ``jeveration`` app-request rate.

The public route https://api.nonagentic.ai/jeveration/ meters under the
``service_key`` ``jeveration`` (SERVICE_KEY_MAP in ``src/services/consumer.py``).
Invoice close refuses a period whose billable requests carry a service_key
with NO ``billing_app_cost_rates`` row — a missing row cannot be told apart
from a deliberately free service on an immutable invoice. Jeveration is a
self-hosted GPU model on our own hardware (no per-request upstream cost), so
its rate is the deliberate zero the other self-hosted rows carry.

Idempotent and non-clobbering: ``ON CONFLICT (app_key) DO NOTHING`` leaves an
operator-set price untouched if one was created before this revision ran.
Downgrade removes the row only while it still holds the zero inserted here.

Revision ID: 0059_jeveration_app_cost_rate
Revises: 0058_cost_usage_service_key
Create Date: 2026-12-20
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0059_jeveration_app_cost_rate"  # <= 32 chars: alembic_version.version_num
down_revision: str | None = "0058_cost_usage_service_key"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_INSERT_RATE = (
    "INSERT INTO billing_app_cost_rates (id, app_key, cost_per_request_usd, updated_at) "
    "VALUES (gen_random_uuid(), 'jeveration', 0, now()) "
    "ON CONFLICT (app_key) DO NOTHING"
)
_DELETE_INSERTED_RATE = (
    "DELETE FROM billing_app_cost_rates WHERE app_key = 'jeveration' AND cost_per_request_usd = 0"
)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(_INSERT_RATE)


def downgrade() -> None:
    op.execute(_DELETE_INSERTED_RATE)
