"""Which cost events from the inference-router are NOT requests.

Verified against the router's contract (conveyor project/T13 @ 784c86332f,
``apps/inference-router/src/router/completions.rs`` and
``apps/inference-router/src/metering.rs``). The router's cost event carries no
ledger status field — status 529 (overloaded) and the 580 s stop status live
only in the router's own ``inference_call`` ledger row. What the cost event
carries is:

* ``usage_extra.hold_release = 1`` — the unused-reserve release event. It names
  its reservation, has 0 tokens and cost 0, and is not a request.
* ``usage_extra.estimated = 1`` — stamped on every paid attempt whose provider
  had the request and whose cost was settled at an estimate, including a
  completed call that reported no usage.
* ``budget_scope = 'paid_only'`` — every paid call's events (inference-router
  ``PAID_ONLY_SCOPE``); shared-budget events omit it.
* 0 tokens — an overloaded provider (ledger status 529) and a paid call the
  router's own 580 s limit ended before anything was produced both book 0
  tokens and 0 cost, carry ``reservation_id``, and carry neither ``hold_release``
  nor ``estimated``. A paid attempt that could have been charged is estimated,
  so it carries ``estimated = 1`` (even when the prompt estimate is 0).

So a cost event is a non-request when it is the hold-release event, OR when it
is a paid-only zero-token event with no ``estimated`` marker. A real 0-token
request — a shared-budget call (no ``budget_scope``) or a paid call settled at
an estimate — still counts. Tokens, cost and ``reservation_id`` are untouched:
the events are still stored and their hold is still settled by the cost flusher.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from sqlalchemy import and_, func, or_

PAID_ONLY_SCOPE = "paid_only"


def _is_marked(value: Any) -> bool:
    """True for the router's numeric ``1`` marker (and its string/boolean twins)."""
    if isinstance(value, bool):
        return value
    if isinstance(value, int | float):
        return value == 1
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true"}
    return False


def is_non_request_event(
    *,
    usage_extra: Mapping[str, Any] | None,
    budget_scope: str | None,
    input_tokens: int = 0,
    output_tokens: int = 0,
    cache_creation_input_tokens: int = 0,
    cache_read_input_tokens: int = 0,
) -> bool:
    """Whether one cost event is a router event that is not a request."""
    extra = usage_extra if isinstance(usage_extra, Mapping) else {}
    if _is_marked(extra.get("hold_release")):
        return True
    if budget_scope != PAID_ONLY_SCOPE:
        return False
    total_tokens = (
        int(input_tokens or 0)
        + int(output_tokens or 0)
        + int(cache_creation_input_tokens or 0)
        + int(cache_read_input_tokens or 0)
    )
    if total_tokens != 0:
        return False
    return not _is_marked(extra.get("estimated"))


def _marked(column: Any) -> Any:
    """SQL twin of :func:`_is_marked` for a JSONB expression's text."""
    return func.lower(func.coalesce(column, "")).in_(("1", "true"))


def non_request_sql(model: Any) -> Any:
    """SQL predicate matching :func:`is_non_request_event` on a cost-event model."""
    hold_release = _marked(model.usage_extra["hold_release"].astext)
    estimated = _marked(model.usage_extra["estimated"].astext)
    zero_tokens = (
        model.input_tokens
        + model.output_tokens
        + model.cache_creation_input_tokens
        + model.cache_read_input_tokens
    ) == 0
    return or_(
        hold_release,
        and_(model.budget_scope == PAID_ONLY_SCOPE, zero_tokens, ~estimated),
    )
