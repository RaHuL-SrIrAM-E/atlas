"""Failure classes the application layer reacts to, without knowing any infrastructure library."""


class InfrastructureUnavailableError(Exception):
    """The database (or its connection) failed: refused/lost connection, pool timeout, deadlock,
    statement timeout, ... It says nothing about the booking being processed, so recovery must
    never count it against that booking or park it. The original error is `__cause__`."""


class LostRaceError(Exception):
    """A concurrent worker legitimately won (optimistic check failed). Not a failure: the item
    is skipped and retried on a later pass if still due."""
