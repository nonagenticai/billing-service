"""alembic 0059 against the REAL chain: the ``jeveration`` app-request rate row.

* single head, descends from 0058, revision id fits ``varchar(32)``;
* at 0058 the ``jeveration`` row is absent; after ``upgrade head`` it exists
  with ``cost_per_request_usd = 0`` and any bystander row is untouched;
* an operator price set at 0058 (non-zero) is NOT overwritten by the upgrade;
* downgrade removes only the row this revision inserted (the zero one), and a
  re-upgrade restores it.

MUTATION THAT TURNS THIS RED: drop ``op.execute(_INSERT_RATE)`` from
``upgrade()`` — the head lookup raises ``NoResultFound``; drop
``ON CONFLICT DO NOTHING`` and the pre-priced row makes the upgrade raise
``UniqueViolation``; widen the downgrade DELETE and the pre-priced row
disappears.
"""

from __future__ import annotations

import asyncio
import os
from decimal import Decimal
from pathlib import Path

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory

from tests.conftest import throwaway_db_name

REPO_ROOT = Path(__file__).resolve().parent.parent
REVISION = "0059_jeveration_app_cost_rate"
PREVIOUS = "0058_cost_usage_service_key"


def _cfg(url: sa.engine.URL | None = None) -> Config:
    cfg = Config(str(REPO_ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(REPO_ROOT / "alembic"))
    if url is not None:
        cfg.set_main_option(
            "sqlalchemy.url", url.render_as_string(hide_password=False)
        )  # pragma: allowlist secret
    return cfg


def test_single_head_descends_from_0059() -> None:
    script = ScriptDirectory.from_config(_cfg())
    heads = script.get_heads()
    assert len(heads) == 1
    chain = {rev.revision for rev in script.walk_revisions(base="base", head=heads[0])}
    assert REVISION in chain
    rev = script.get_revision(REVISION)
    assert rev is not None
    assert rev.down_revision == PREVIOUS
    assert len(REVISION) <= 32


async def _build_db(stem: str) -> tuple[sa.engine.URL, sa.engine.Engine, sa.engine.Engine, str]:
    dsn = os.getenv("TEST_DATABASE_URL") or os.getenv("DATABASE_URL")
    assert dsn
    server = sa.make_url(dsn).set(database="postgres")
    admin = sa.create_engine(server, isolation_level="AUTOCOMMIT", future=True)
    name = throwaway_db_name(stem)
    with admin.connect() as conn:
        conn.execute(sa.text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
        conn.execute(sa.text(f'CREATE DATABASE "{name}"'))
    url = server.set(database=name)
    eng = sa.create_engine(url, future=True)
    return url, eng, admin, name


def _rate(eng: sa.engine.Engine) -> Decimal | None:
    with eng.connect() as conn:
        value = conn.execute(
            sa.text(
                "SELECT cost_per_request_usd FROM billing_app_cost_rates "
                "WHERE app_key = 'jeveration'"
            )
        ).scalar_one_or_none()
    return None if value is None else Decimal(value)


@pytest.mark.integration
async def test_0059_seeds_jeveration_rate_at_zero_and_downgrade_removes_it() -> None:
    url, eng, admin, name = await _build_db("_billing_0059_fresh")
    saved = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = url.render_as_string(hide_password=False)
    try:
        await asyncio.to_thread(command.upgrade, _cfg(url), PREVIOUS)
        with eng.begin() as conn:
            conn.execute(
                sa.text(
                    "INSERT INTO billing_app_cost_rates "
                    "(id, app_key, cost_per_request_usd, updated_at) "
                    "VALUES (gen_random_uuid(), 'workers', 0, now())"
                )
            )
        assert _rate(eng) is None

        await asyncio.to_thread(command.upgrade, _cfg(url), "head")
        assert _rate(eng) == Decimal(0)
        with eng.connect() as conn:
            assert (
                # workers (bystander) + jeveration (0059) + laya (0060 at head)
                conn.execute(sa.text("SELECT count(*) FROM billing_app_cost_rates")).scalar_one()
                == 3
            )

        await asyncio.to_thread(command.downgrade, _cfg(url), PREVIOUS)
        assert _rate(eng) is None
        with eng.connect() as conn:
            assert (
                conn.execute(
                    sa.text("SELECT count(*) FROM billing_app_cost_rates WHERE app_key = 'workers'")
                ).scalar_one()
                == 1
            )

        await asyncio.to_thread(command.upgrade, _cfg(url), "head")
        assert _rate(eng) == Decimal(0)
    finally:
        eng.dispose()
        if saved is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = saved
        with admin.connect() as conn:
            conn.execute(sa.text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
        admin.dispose()


@pytest.mark.integration
async def test_0059_never_overwrites_an_operator_price() -> None:
    url, eng, admin, name = await _build_db("_billing_0059_priced")
    saved = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = url.render_as_string(hide_password=False)
    try:
        await asyncio.to_thread(command.upgrade, _cfg(url), PREVIOUS)
        with eng.begin() as conn:
            conn.execute(
                sa.text(
                    "INSERT INTO billing_app_cost_rates "
                    "(id, app_key, cost_per_request_usd, updated_at) "
                    "VALUES (gen_random_uuid(), 'jeveration', 0.25, now())"
                )
            )

        await asyncio.to_thread(command.upgrade, _cfg(url), "head")
        assert _rate(eng) == Decimal("0.25")

        await asyncio.to_thread(command.downgrade, _cfg(url), PREVIOUS)
        assert _rate(eng) == Decimal("0.25")
    finally:
        eng.dispose()
        if saved is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = saved
        with admin.connect() as conn:
            conn.execute(sa.text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
        admin.dispose()
