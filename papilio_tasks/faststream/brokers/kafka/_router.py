from collections.abc import Callable
from dataclasses import dataclass
from typing import Concatenate, Literal, ParamSpec, TypeVar

from ._event import KafkaEvent, KafkaPayload
from ._native import AckPolicy, Topic

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")
OffsetReset = Literal["latest", "earliest", "none"]


@dataclass(frozen=True, slots=True)
class Subscription:
    topic: Topic
    group_id: str
    auto_offset_reset: OffsetReset
    ack_policy: AckPolicy | None
    max_workers: int | None
    handler: Callable[..., object]


class KafkaRouter:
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
        self._subscriptions: list[Subscription] = []

    @property
    def declarations(self) -> tuple[Subscription, ...]:
        """Return the declarations currently included by an application."""
        return tuple(self._subscriptions)

    def subscriber(
        self,
        event: KafkaEvent[KafkaPayload],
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
