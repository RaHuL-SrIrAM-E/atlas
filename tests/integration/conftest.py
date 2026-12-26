import os
from collections.abc import Iterator
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import Engine, make_url, text
from sqlalchemy.orm import Session, sessionmaker

from atlas.infrastructure.db.engine import create_db_engine, create_session_factory

ROOT = Path(__file__).resolve().parents[2]
TABLES = (
    "transaction_annotations, transaction_events, provider_operations, "
    "idempotency_records, booking_transactions"
)


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    for item in items:
        if "tests/integration" in str(item.path).replace("\\", "/"):
            item.add_marker(pytest.mark.integration)


def alembic_config(url: str) -> Config:
    cfg = Config(str(ROOT / "alembic.ini"))
    cfg.set_main_option("sqlalchemy.url", url.replace("%", "%%"))
    return cfg


@pytest.fixture(scope="session")
def db_url() -> str:
    url = os.environ.get("ATLAS_TEST_DATABASE_URL")
    if not url:
        pytest.skip(
            "ATLAS_TEST_DATABASE_URL is not set: PostgreSQL integration tests were NOT run "
            "(see README for the Docker command)",
            allow_module_level=False,
        )
    name = make_url(url).database or ""
    if "test" not in name:
        pytest.exit(f"refusing to run: database name {name!r} must contain 'test' (tables are truncated)")
    return url


@pytest.fixture(scope="session")
def engine(db_url: str) -> Iterator[Engine]:
    cfg = alembic_config(db_url)
    command.downgrade(cfg, "base")  # also exercises the downgrade path
    command.upgrade(cfg, "head")
    eng = create_db_engine(db_url, pool_size=30)
    yield eng
    eng.dispose()


@pytest.fixture
def session_factory(engine: Engine) -> Iterator[sessionmaker[Session]]:
    _wipe(engine)
    yield create_session_factory(engine)
    _wipe(engine)


def _wipe(engine: Engine) -> None:
    """Test-only cleanup. The append-only trigger is disabled just for the TRUNCATE."""
    with engine.begin() as conn:
        conn.execute(text("ALTER TABLE transaction_events DISABLE TRIGGER USER"))
        conn.execute(text("ALTER TABLE transaction_annotations DISABLE TRIGGER USER"))
        conn.execute(text(f"TRUNCATE {TABLES}"))
        conn.execute(text("ALTER TABLE transaction_annotations ENABLE TRIGGER USER"))
        conn.execute(text("ALTER TABLE transaction_events ENABLE TRIGGER USER"))


@pytest.fixture
def harness(session_factory: sessionmaker[Session]):  # type: ignore[no-untyped-def]
    from tests.harness import Harness

    return Harness.build(session_factory)
