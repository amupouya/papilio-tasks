from collections.abc import Callable
from dataclasses import dataclass
from typing import Concatenate, ParamSpec, TypedDict, TypeVar

from ._event import MQTTEvent, Payload
from ._native import (
    AckPolicy,
    MQTTBroker,
    NativeRouter,
    QoS,
    build_mqtt_address,
    topic_matches,
)

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")


class SubscriberOptions(TypedDict, total=False):
    ack_policy: AckPolicy


@dataclass(frozen=True, slots=True)
class Subscription:
    topic_filter: str
    broker_filter: str
    qos: QoS
    shared: str | None
    ack_policy: AckPolicy | None
    max_workers: int
    handler: Callable[..., object]

    def register(self, broker: NativeRouter | MQTTBroker) -> None:
        options: SubscriberOptions = {}
        if self.ack_policy is not None:
            options["ack_policy"] = self.ack_policy
        subscriber = broker.subscriber(
            self.topic_filter,
            qos=self.qos,
            shared=self.shared,
            max_workers=self.max_workers,
            **options,
        )
        subscriber(self.handler)


class MQTTRouter:
    """Collect a feature's MQTT subscriptions before the broker is built."""

    def __init__(
        self,
        *,
        shared: str | None = None,
        qos: QoS | None = None,
        ack_policy: AckPolicy | None = None,
    ) -> None:
        self._shared = shared
        self._qos = qos
        self._ack_policy = ack_policy
        self._subscriptions: list[Subscription] = []

    @property
    def declarations(self) -> tuple[Subscription, ...]:
        return tuple(self._subscriptions)

    def subscriber(
        self,
        event: MQTTEvent[Payload],
        /,
        *,
        topic_filter: str | None = None,
        qos: QoS | None = None,
        shared: str | None = None,
        ack_policy: AckPolicy | None = None,
        max_workers: int = 1,
    ) -> Callable[
        [Callable[Concatenate[Payload, _Parameters], _Result]],
        Callable[Concatenate[Payload, _Parameters], _Result],
    ]:
        """Register a typed handler using an optional FastStream topic filter."""
        selected = topic_filter
        if selected is None:
            selected = event.topic.replace("{", "{{").replace("}", "}}")
        if selected.startswith("$share/"):
            raise ValueError("Set the MQTT shared subscription group with shared.")
        address = build_mqtt_address(selected)
        broker_filter = address.broker_address
        if not broker_filter or not topic_matches(broker_filter, event.topic):
            raise ValueError(f"The MQTT filter must match {event.topic!r}.")
        effective_qos = self._qos if qos is None else qos
        if effective_qos is None:
            effective_qos = event.qos
        group = self._shared if shared is None else shared

        def decorate(
            handler: Callable[Concatenate[Payload, _Parameters], _Result],
        ) -> Callable[Concatenate[Payload, _Parameters], _Result]:
            declaration = Subscription(
                topic_filter=selected,
                broker_filter=broker_filter,
                qos=effective_qos,
                shared=group,
                ack_policy=self._ack_policy if ack_policy is None else ack_policy,
                max_workers=max_workers,
                handler=handler,
            )
            self._subscriptions.append(declaration)
            return handler

        return decorate
