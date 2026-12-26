"""Which database errors say nothing about the data (infrastructure) and which do."""

import pytest
from sqlalchemy import exc as sa_exc

from atlas.infrastructure.db.unit_of_work import is_infrastructure_failure


class Driver(Exception):
    pass


@pytest.mark.parametrize(
    "error",
    [
        sa_exc.OperationalError("SELECT 1", {}, Driver("connection refused")),
        sa_exc.InterfaceError("SELECT 1", {}, Driver("connection already closed")),
        sa_exc.TimeoutError("QueuePool limit reached"),
        sa_exc.DBAPIError("SELECT 1", {}, Driver("lost"), connection_invalidated=True),
    ],
)
def test_connection_pool_and_server_side_operational_failures_are_infrastructure(error: Exception) -> None:
    assert is_infrastructure_failure(error)


@pytest.mark.parametrize(
    "error",
    [
        sa_exc.IntegrityError("INSERT", {}, Driver("duplicate key")),
        sa_exc.DataError("INSERT", {}, Driver("value too long")),
        sa_exc.ProgrammingError("SELECT", {}, Driver("no such column")),
        sa_exc.DBAPIError("SELECT", {}, Driver("x"), connection_invalidated=False),
        ValueError("a bug"),
        KeyError("a bug"),
    ],
)
def test_data_integrity_and_programming_errors_are_not_infrastructure(error: Exception) -> None:
    assert not is_infrastructure_failure(error)
