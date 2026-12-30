"""``request_quota_config.quota_monthly`` becomes nullable: NULL = unlimited.

Unlimited was the ABSENCE of a row. But the licence resolver attributes spend to
a licence through that row, so an unlimited licence's spend named no licence:
measured 2026-12-30, all 29 licences with an unlimited token budget had no row.

``DROP NOT NULL`` is a catalogue-only change. The CHECK ``quota_monthly >= 0``
already admits NULL, and a pod still on the previous image reads NULL as
"no limit", so the rollout order does not matter for reads.

Revision ID: 0065_quota_unlimited_null
Revises: 0064_metering_events_partitions
Create Date: 2026-12-30
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0065_quota_unlimited_null"  # <= 32 chars: alembic_version.version_num
down_revision: str | None = "0064_metering_events_partitions"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER TABLE request_quota_config ALTER COLUMN quota_monthly DROP NOT NULL")


def downgrade() -> None:
    # Fails loudly while an unlimited row exists: neither inventing a limit nor
    # dropping the row that attributes the licence's spend is ours to choose.
    op.execute("ALTER TABLE request_quota_config ALTER COLUMN quota_monthly SET NOT NULL")
