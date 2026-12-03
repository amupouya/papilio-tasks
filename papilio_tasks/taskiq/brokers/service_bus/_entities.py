from dataclasses import dataclass
from typing import TypeAlias


def _validate_name(name: str) -> None:
    if not name or name != name.strip():
        raise ValueError(f"Invalid Service Bus entity name {name!r}.")


@dataclass(frozen=True, slots=True)
class Queue:
    """A Service Bus queue for publishing and processing tasks."""

    name: str

    def __post_init__(self) -> None:
        _validate_name(self.name)


@dataclass(frozen=True, slots=True)
class Topic:
    """A Service Bus topic for publishing tasks to its subscriptions."""

    name: str

    def __post_init__(self) -> None:
        _validate_name(self.name)


@dataclass(frozen=True, slots=True)
class Subscription:
    """A Service Bus topic subscription for processing tasks."""

    topic: str
    name: str

    def __post_init__(self) -> None:
        _validate_name(self.topic)
        _validate_name(self.name)


Destination: TypeAlias = Queue | Topic
Source: TypeAlias = Queue | Subscription
