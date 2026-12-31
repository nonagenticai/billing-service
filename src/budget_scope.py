"""Token-budget scope: which allowance a budget row, a reserve or a cost event belongs to.

``shared``    The allowance every call may draw on: a licence's own rows plus the
              tenant-level pool. The default everywhere, so a caller that names no
              scope behaves exactly as it did before scopes existed.
``paid_only`` A licence's separate allowance for paid models (alembic 0066). It is
              reached only by naming it, belongs to exactly one licence, and never
              falls back to ``shared``.

⛔ ``paid_only`` is the ONE wire name. The licences introspection answer calls its
add-on scope ``paid``; that is a different vocabulary, and a caller translates it
before it calls billing. Do not add ``paid`` as an alias here.
"""

from __future__ import annotations

import uuid
from enum import StrEnum


class BudgetScope(StrEnum):
    shared = "shared"
    paid_only = "paid_only"


def require_paid_only_licence(license_id: uuid.UUID | None) -> uuid.UUID:
    """The licence a paid-only budget belongs to, or ``ValueError``.

    The all-zero id is the tenant-level pool sentinel (``NULL_LICENSE_ID``), so it
    names no licence and is refused like an absent one.
    """
    if license_id is None or license_id.int == 0:
        raise ValueError("license_id is required when scope='paid_only'")
    return license_id


def reservation_pool_id(tenant_id: str, scope: BudgetScope, license_id: uuid.UUID | None) -> str:
    """The id the Redis reservation keys are built from.

    ``shared`` is the bare tenant id, so its keys are unchanged. ``paid_only`` gets
    one pool per licence: an in-flight paid reservation can neither shrink the shared
    headroom nor another licence's.
    """
    if scope is BudgetScope.paid_only:
        return f"{tenant_id}:{scope.value}:{require_paid_only_licence(license_id)}"
    return tenant_id
