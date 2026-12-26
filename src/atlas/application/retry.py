from dataclasses import dataclass
from datetime import timedelta


@dataclass(frozen=True)
class ExponentialBackoff:
    """Deterministic (no jitter) capped exponential backoff. attempts_made is 1-based."""

    max_attempts: int = 3
    base: timedelta = timedelta(seconds=1)
    cap: timedelta = timedelta(minutes=5)

    def delay(self, attempts_made: int) -> timedelta:
        if attempts_made < 1:
            return timedelta(0)
        return min(self.cap, self.base * (2 ** (attempts_made - 1)))
