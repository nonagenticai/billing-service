"""Unit tests for ``services.licence_limits``: per-licence override wins over plan."""

from __future__ import annotations

import pytest

from services.licence_limits import (
    UNLIMITED_TOKEN_BUDGET_CAP,
    effective_limit,
    licence_budget_cap,
)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("override", "plan_value", "expected"),
    [
        # override present → override, including 0 (zero-allowance, not unlimited)
        (100_000, 50_000_000, 100_000),
        (0, 50_000_000, 0),
        (7, None, 7),
        # override None / absent (older licences deploy) → plan value, raw
        (None, 50_000_000, 50_000_000),
        (None, 0, 0),
        # unlimited is returned raw, never coerced
        (None, None, None),
    ],
)
def test_effective_limit(override, plan_value, expected):
    assert effective_limit(override, plan_value, field="quota_override") == expected


@pytest.mark.unit
@pytest.mark.parametrize("bad", [-1, True, False, "100", 1.5])
def test_malformed_override_falls_back_to_plan(bad):
    assert effective_limit(bad, 9, field="token_budget_override", license_id="x") == 9


@pytest.mark.unit
@pytest.mark.parametrize(
    ("plan_code", "effective", "stated", "expected"),
    [
        ("standard", 70, True, 70),
        ("standard", 0, True, 0),
        ("unlimited", None, True, UNLIMITED_TOKEN_BUDGET_CAP),
        # draws from the tenant's own budget; an unlimited row would lift it
        ("tenant-pooled", None, True, None),
        ("tenant-pooled", 70, True, 70),
        # an upstream that did not send the field said nothing about the limit
        ("unlimited", None, False, None),
        ("standard", -5, True, None),
    ],
)
def test_licence_budget_cap(plan_code, effective, stated, expected):
    assert licence_budget_cap(plan_code, effective, plan_states_budget=stated) == expected
