from collections.abc import Callable
from dataclasses import dataclass
from typing import (
    Concatenate,
    Generic,
    Literal,
    NotRequired,
    ParamSpec,
    TypedDict,
    TypeVar,
)

from faststream import AckPolicy

from ._event import KafkaPayload, NativeTopic, TopicEvent

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")
OffsetReset = Literal["latest", "earliest", "none"]


class SubscriptionOptions(TypedDict):
    group_id: str
    auto_offset_reset: OffsetReset
    max_workers: int | None
    ack_policy: NotRequired[AckPolicy]


@dataclass(frozen=True, slots=True)
class Subscription(Generic[NativeTopic]):
    topic: NativeTopic
    group_id: str
    auto_offset_reset: OffsetReset
    ack_policy: AckPolicy | None
    max_workers: int | None
    handler: Callable[..., object]

    def options(self) -> SubscriptionOptions:
        options: SubscriptionOptions = {
            "group_id": self.group_id,
            "auto_offset_reset": self.auto_offset_reset,
            "max_workers": self.max_workers,
        }
        if self.ack_policy is not None:
            options["ack_policy"] = self.ack_policy
        return options


class GroupRouter(Generic[NativeTopic]):
    """Collect module subscriptions without binding to a running broker."""

    def __init__(
        self,
        *,
        group_id: str | None = None,
        auto_offset_reset: OffsetReset = "latest",
        ack_policy: AckPolicy | None = None,
        max_workers: int | None = None,
    ) -> None:
        self._group_id = group_id
        self._auto_offset_reset: OffsetReset = auto_offset_reset
        self._ack_policy = ack_policy
        self._max_workers = max_workers
        self._subscriptions: list[Subscription[NativeTopic]] = []

    @property
    def declarations(self) -> tuple[Subscription[NativeTopic], ...]:
        """Return the declarations currently included by an application."""
        return tuple(self._subscriptions)

    def subscriber(
        self,
        event: TopicEvent[KafkaPayload, NativeTopic],
        /,
        *,
        group_id: str | None = None,
        auto_offset_reset: OffsetReset | None = None,
        ack_policy: AckPolicy | None = None,
        max_workers: int | None = None,
    ) -> Callable[
        [Callable[Concatenate[KafkaPayload, _Parameters], _Result]],
        Callable[Concatenate[KafkaPayload, _Parameters], _Result],
    ]:
        """Register a typed handler in a consumer group."""
        group = self._group_id if group_id is None else group_id
        if not group:
            raise ValueError("A Kafka subscriber requires a consumer group.")

        def decorate(
            handler: Callable[Concatenate[KafkaPayload, _Parameters], _Result],
        ) -> Callable[Concatenate[KafkaPayload, _Parameters], _Result]:
            subscription = Subscription(
                topic=event.topic,
                group_id=group,
                auto_offset_reset=(
                    self._auto_offset_reset
                    if auto_offset_reset is None
                    else auto_offset_reset
                ),
                ack_policy=self._ack_policy if ack_policy is None else ack_policy,
                max_workers=self._max_workers if max_workers is None else max_workers,
                handler=handler,
            )
            self._subscriptions.append(subscription)
            return handler

        return decorate
