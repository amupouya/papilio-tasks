"""Job declarations shared by producers and workers."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Job[P, R]:
    """Typed wire contract that can be imported without a worker."""

    name: str
    payload: type[P]
    result: type[R]

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("A job needs a stable name")


def job[P, R](name: str, *, payload: type[P], result: type[R]) -> Job[P, R]:
    """Declare one payload and result under a stable task name."""
    return Job(name, payload, result)
