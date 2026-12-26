import pytest
from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from sqlalchemy import Engine, inspect, text

from atlas.infrastructure.db.orm import Base
from tests.integration.conftest import alembic_config


def test_orm_metadata_matches_migrated_schema(engine: Engine) -> None:
    with engine.connect() as conn:
        diff = compare_metadata(MigrationContext.configure(conn), Base.metadata)
    assert diff == []


def test_expected_tables_and_constraints_exist(engine: Engine) -> None:
    insp = inspect(engine)
    assert {"booking_transactions", "transaction_events", "provider_operations",
            "idempotency_records"} <= set(insp.get_table_names())
    uniques = {u["name"] for u in insp.get_unique_constraints("transaction_events")}
    assert "uq_transaction_events_sequence" in uniques
    fks = {f["name"] for f in insp.get_foreign_keys("transaction_events")}
    assert "fk_transaction_events_operation_same_transaction" in fks


def test_append_only_triggers_installed(engine: Engine) -> None:
    with engine.connect() as conn:
        names = set(
            conn.scalars(
                text(
                    "SELECT tgname FROM pg_trigger WHERE tgrelid = 'transaction_events'::regclass "
                    "AND NOT tgisinternal"
                )
            )
        )
    assert names == {"trg_transaction_events_append_only", "trg_transaction_events_no_truncate"}


def test_downgrade_and_upgrade_roundtrip(engine: Engine, db_url: str) -> None:
    cfg = alembic_config(db_url)
    command.downgrade(cfg, "base")
    assert "booking_transactions" not in inspect(engine).get_table_names()
    command.upgrade(cfg, "head")
    assert "booking_transactions" in inspect(engine).get_table_names()
    with engine.connect() as conn:
        assert conn.scalar(text("SELECT count(*) FROM pg_proc WHERE proname = 'atlas_forbid_event_mutation'")) == 1


@pytest.mark.parametrize("table", ["booking_transactions", "provider_operations", "idempotency_records"])
def test_no_cascading_deletes(engine: Engine, table: str) -> None:
    for fk in inspect(engine).get_foreign_keys(table):
        assert (fk.get("options") or {}).get("ondelete") == "RESTRICT"
