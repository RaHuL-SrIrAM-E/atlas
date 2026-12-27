"""Persisted time comes from the database. The application layer must not read a process clock."""

import re
from datetime import timedelta
from pathlib import Path

import pytest

from atlas.application.provider import ProviderCapabilities

APPLICATION = Path(__file__).resolve().parents[3] / "src" / "atlas" / "application"

# Anything that reads the application host's wall/monotonic clock directly.
FORBIDDEN = [
    r"datetime\.now\(", r"datetime\.utcnow\(", r"\.utcnow\(", r"time\.time\(", r"time\.monotonic\(",
    r"time\.perf_counter\(", r"SystemClock", r"date\.today\(",
]


@pytest.mark.parametrize("pattern", FORBIDDEN)
def test_application_layer_never_reads_a_process_clock(pattern: str) -> None:
    offenders = [
        f"{path.name}:{n}: {line.strip()}"
        for path in sorted(APPLICATION.glob("*.py"))
        for n, line in enumerate(path.read_text().splitlines(), 1)
        if re.search(pattern, line) and not line.lstrip().startswith("#")
    ]
    assert offenders == []


def test_dispatcher_orchestrator_and_reconciliation_take_no_clock() -> None:
    import inspect

    from atlas.application.dispatcher import OperationDispatcher
    from atlas.application.orchestrator import BookingOrchestrator
    from atlas.application.reconciliation import ReconciliationService

    for cls in (OperationDispatcher, BookingOrchestrator, ReconciliationService):
        assert "clock" not in inspect.signature(cls.__init__).parameters


# ---- capability contract ------------------------------------------------------------------------


def test_capabilities_default_to_no_guarantees() -> None:
    c = ProviderCapabilities()
    assert not c.enforces_request_expiry and c.max_request_duration is None
    assert not c.consistent_lookups and c.operation_scoped_status == frozenset()
    assert not c.not_found_is_authoritative and not c.idempotent_writes


def test_capabilities_validate_their_durations() -> None:
    with pytest.raises(ValueError):
        ProviderCapabilities(request_expiry_tolerance=timedelta(seconds=-1))
    with pytest.raises(ValueError):
        ProviderCapabilities(max_request_duration=timedelta(0))
