from collections.abc import Callable
from dataclasses import dataclass
from typing import TypeVar

from ...options import Retry

_Task = TypeVar("_Task", bound=Callable[..., object])
_POLICY = "__papilio_retry_policy__"


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Choose matching exceptions and the retries allowed after the first attempt."""

    max_retries: int
    exceptions: tuple[type[Exception], ...]

    def __post_init__(self) -> None:
        policy = Retry(self.max_retries, self.exceptions)
        object.__setattr__(self, "exceptions", policy.on)


def retry_with(policy: RetryPolicy) -> Callable[[_Task], _Task]:
    """Attach a worker-local policy to a task without wrapping its signature."""

    def declare(handler: _Task) -> _Task:
        setattr(handler, _POLICY, policy)
        return handler

    return declare


def policy_for(handler: Callable[..., object]) -> RetryPolicy | None:
    policy = getattr(handler, _POLICY, None)
    return policy if isinstance(policy, RetryPolicy) else None
