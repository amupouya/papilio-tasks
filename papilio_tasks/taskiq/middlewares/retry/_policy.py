from collections.abc import Callable
from dataclasses import dataclass
from typing import TypeVar

_Task = TypeVar("_Task", bound=Callable[..., object])
_POLICY = "__papilio_retry_policy__"


def _is_exception_type(value: object) -> bool:
    return isinstance(value, type) and issubclass(value, Exception)


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Choose matching exceptions and the retries allowed after the first attempt."""

    max_retries: int
    exceptions: tuple[type[Exception], ...]

    def __post_init__(self) -> None:
        if type(self.max_retries) is not int or self.max_retries < 0:
            raise ValueError("max_retries must be a non-negative integer.")
        if not self.exceptions or not all(map(_is_exception_type, self.exceptions)):
            raise ValueError("exceptions must contain one or more Exception types.")
        object.__setattr__(self, "exceptions", tuple(self.exceptions))


def retry_with(policy: RetryPolicy) -> Callable[[_Task], _Task]:
    """Attach a worker-local policy to a task without wrapping its signature."""

    def declare(handler: _Task) -> _Task:
        setattr(handler, _POLICY, policy)
        return handler

    return declare


def policy_for(handler: Callable[..., object]) -> RetryPolicy | None:
    policy = getattr(handler, _POLICY, None)
    return policy if isinstance(policy, RetryPolicy) else None
