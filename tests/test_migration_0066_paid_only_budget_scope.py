"""alembic 0066 against the REAL chain: upgrade, contention, downgrade, re-upgrade."""

from __future__ import annotations

import asyncio
import os
import time
import uuid
from collections.abc import Iterator
from pathlib import Path

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from sqlalchemy.exc import IntegrityError, OperationalError

from db import ADDITIVE_MIGRATIONS
from tests.conftest import throwaway_db_name

REPO_ROOT = Path(__file__).resolve().parent.parent
_DB = throwaway_db_name("_billing_0066_check")
REVISION = "0066_paid_only_budget_scope"
PREVIOUS = "0065_quota_unlimited_null"
NIL = uuid.UUID(int=0)
TENANT = "0195f48b-0000-7000-8000-000000000066"


@pytest.fixture
def chain() -> Iterator[tuple[sa.engine.Engine, Config]]:
    """A private database at 0065, plus the alembic config that points at it."""
    dsn = os.getenv("TEST_DATABASE_URL") or os.getenv("DATABASE_URL")
    assert dsn
    server = sa.make_url(dsn).set(database="postgres")
    admin = sa.create_engine(server, isolation_level="AUTOCOMMIT")
    with admin.connect() as conn:
        conn.execute(sa.text(f'DROP DATABASE IF EXISTS "{_DB}" WITH (FORCE)'))
        conn.execute(sa.text(f'CREATE DATABASE "{_DB}"'))
    url = server.set(database=_DB)
    rendered = url.render_as_string(hide_password=False)
    cfg = Config(str(REPO_ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(REPO_ROOT / "alembic"))
    cfg.set_main_option("sqlalchemy.url", rendered)
    saved = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = rendered
    eng = sa.create_engine(url)
    try:
        command.upgrade(cfg, PREVIOUS)
        yield eng, cfg
    finally:
        eng.dispose()
        if saved is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = saved
        with admin.connect() as conn:
            conn.execute(sa.text(f'DROP DATABASE IF EXISTS "{_DB}" WITH (FORCE)'))
        admin.dispose()


def _insert(eng: sa.engine.Engine, licence: uuid.UUID, tokens: int, **cols: str) -> uuid.UUID:
    row_id = uuid.uuid4()
    names = "".join(f", {c}" for c in cols)
    binds = "".join(f", :{c}" for c in cols)
    with eng.begin() as conn:
        conn.execute(
            sa.text(
                "INSERT INTO token_budgets (id, tenant_id, license_id, budget_tokens, period, "
                "includes_input, includes_output, active, source, consumed_tokens, created_at, "
                f"updated_at{names}) VALUES (:id, CAST(:t AS uuid), :l, :b, 'monthly', true, "
                f"true, true, 'license_sync', 7, now(), now(){binds})"
            ),
            {"id": row_id, "t": TENANT, "l": licence, "b": tokens, **cols},
        )
    return row_id


def _all(eng: sa.engine.Engine, sql: str) -> list[tuple]:
    with eng.connect() as conn:
        return [tuple(r) for r in conn.execute(sa.text(sql))]


@pytest.mark.integration
def test_upgrade_downgrade_and_reupgrade(chain: tuple[sa.engine.Engine, Config]) -> None:
    eng, cfg = chain
    lic = uuid.uuid4()
    shared = _insert(eng, lic, 1_000)
    before = _all(eng, "SELECT * FROM token_budgets")
    # The defect: at 0065 a second row for the licence and period cannot exist.
    with pytest.raises(IntegrityError, match="uq_token_budgets_license_sync_active"):
        _insert(eng, lic, 50)

    command.upgrade(cfg, REVISION)
    (row,) = _all(eng, "SELECT * FROM token_budgets")
    assert row == (*before[0], "shared")

    paid = _insert(eng, lic, 50, scope="paid_only")
    for scope in ("shared", "paid_only"):
        with pytest.raises(IntegrityError, match="uq_token_budgets_license_sync_scope_active"):
            _insert(eng, lic, 60, scope=scope)
    with pytest.raises(IntegrityError, match="ck_token_budgets_scope"):
        _insert(eng, uuid.uuid4(), 1, scope="paid")
    with pytest.raises(IntegrityError, match="ck_token_budgets_paid_only_licence"):
        _insert(eng, NIL, 1, scope="paid_only")

    command.downgrade(cfg, PREVIOUS)
    # The paid row is kept as history but can never be read as shared allowance.
    assert dict(_all(eng, "SELECT id, active FROM token_budgets")) == {shared: True, paid: False}
    assert _all(eng, "SELECT * FROM token_budgets WHERE active") == before
    columns = _all(
        eng,
        "SELECT table_name, column_name FROM information_schema.columns "
        "WHERE (table_name, column_name) IN "
        "(('token_budgets', 'scope'), ('billing_cost_events', 'budget_scope'))",
    )
    assert columns == []
    with pytest.raises(IntegrityError, match="uq_token_budgets_license_sync_active"):
        _insert(eng, lic, 50)

    command.upgrade(cfg, REVISION)
    assert _all(eng, "SELECT id, scope FROM token_budgets WHERE active") == [(shared, "shared")]


@pytest.mark.integration
def test_upgrade_works_after_a_pod_already_added_the_columns(
    chain: tuple[sa.engine.Engine, Config],
) -> None:
    eng, cfg = chain
    mirrored = [s for s in ADDITIVE_MIGRATIONS if "scope VARCHAR(16)" in s]
    assert len(mirrored) == 2
    with eng.begin() as conn:
        for statement in mirrored:
            conn.exec_driver_sql(statement)
    lic = uuid.uuid4()
    _insert(eng, lic, 1_000)
    # New code on the old index: a paid-only push fails, it does not overwrite.
    with pytest.raises(IntegrityError, match="uq_token_budgets_license_sync_active"):
        _insert(eng, lic, 50, scope="paid_only")
    command.upgrade(cfg, REVISION)
    _insert(eng, lic, 50, scope="paid_only")


@pytest.mark.integration
async def test_a_blocked_upgrade_gives_up_and_changes_nothing(
    chain: tuple[sa.engine.Engine, Config],
) -> None:
    eng, cfg = chain
    with eng.connect() as blocker:
        blocker.execute(sa.text("SELECT count(*) FROM token_budgets"))  # holds ACCESS SHARE
        started = time.monotonic()
        with pytest.raises(OperationalError, match="lock timeout"):
            await asyncio.to_thread(command.upgrade, cfg, REVISION)
        assert time.monotonic() - started < 20
        blocker.rollback()
    assert _all(eng, "SELECT version_num FROM alembic_version") == [(PREVIOUS,)]
    assert (
        _all(
            eng,
            "SELECT 1 FROM information_schema.columns "
            "WHERE table_name = 'billing_cost_events' AND column_name = 'budget_scope'",
        )
        == []
    )
