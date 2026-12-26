from datetime import timedelta

from atlas.application.retry import ExponentialBackoff


def test_exponential_backoff_is_deterministic_and_capped() -> None:
    p = ExponentialBackoff(max_attempts=5, base=timedelta(seconds=1), cap=timedelta(seconds=5))
    assert [p.delay(n).total_seconds() for n in range(0, 6)] == [0, 1, 2, 4, 5, 5]
    assert p.max_attempts == 5
