import os

TEST_DB_ENV = "ATLAS_TEST_DATABASE_URL"


def pytest_report_header(config):  # type: ignore[no-untyped-def]
    if os.environ.get(TEST_DB_ENV):
        return "PostgreSQL integration tests: ENABLED (ATLAS_TEST_DATABASE_URL set)"
    return "PostgreSQL integration tests: DISABLED (ATLAS_TEST_DATABASE_URL not set)"


def pytest_terminal_summary(terminalreporter):  # type: ignore[no-untyped-def]
    if not os.environ.get(TEST_DB_ENV):
        skipped = [r for r in terminalreporter.stats.get("skipped", [])]
        terminalreporter.section("INTEGRATION TESTS NOT RUN", sep="!", red=True, bold=True)
        terminalreporter.write_line(
            f"{TEST_DB_ENV} is not set: {len(skipped)} PostgreSQL integration test(s) were "
            "SKIPPED. This is a unit-only run and is NOT complete verification."
        )
