from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Concatenate, ParamSpec, TypedDict, TypeVar

from faststream.context import ContextRepo
from nats.aio.msg import Msg
from nats.errors import NotJSMessageError

from ..._message import retry_pending
from ._event import NatsEvent, Payload
from ._native import (
    AckPolicy,
    ConsumerConfig,
    JStream,
    NativeRouter,
    NatsBroker,
    PullSub,
)

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")
SubscriptionKey = tuple[str, str, str | int]


class SubscriberOptions(TypedDict, total=False):
    ack_policy: AckPolicy


@dataclass(frozen=True, slots=True)
class Subscription:
    subject: str
    stream: JStream | None
    queue: str
    durable: str | None
    config: ConsumerConfig | None
    pull_sub: bool | PullSub
    ack_policy: AckPolicy | None
    max_workers: int | None
    handler: Callable[..., object]

    @property
    def key(self) -> SubscriptionKey:
        if self.stream is not None:
            consumer = self.durable if self.pull_sub else self.queue or self.durable
            if consumer:
                return ("durable", self.stream.name, consumer)
        if self.stream is None and self.queue:
            return ("queue", self.subject, self.queue)
        return ("subscriber", self.subject, id(self))

    def register(self, broker: NativeRouter | NatsBroker) -> None:
        # FastStream fills in defaults on the consumer config during registration.
        config = replace(self.config) if self.config is not None else None
        options: SubscriberOptions = {}
        if self.ack_policy is not None:
            options["ack_policy"] = self.ack_policy
        subscriber = broker.subscriber(
            self.subject,
            queue=self.queue,
            stream=self.stream,
            durable=self.durable,
            config=config,
            pull_sub=self.pull_sub,
            max_workers=self.max_workers,
            **options,
        )
        subscriber(self.handler)


class NatsRouter:
    """Collect a feature's Core NATS and JetStream subscriptions."""

    def __init__(self, *, queue: str = "", ack_policy: AckPolicy | None = None) -> None:
        self._queue = queue
        self._ack_policy = ack_policy
        self._subscriptions: list[Subscription] = []

    @property
    def declarations(self) -> tuple[Subscription, ...]:
        return tuple(self._subscriptions)

    def subscriber(
        self,
        event: NatsEvent[Payload],
        /,
        *,
        queue: str | None = None,
        durable: str | None = None,
        config: ConsumerConfig | None = None,
        pull_sub: bool | PullSub = False,
        ack_policy: AckPolicy | None = None,
        max_workers: int | None = None,
    ) -> Callable[
        [Callable[Concatenate[Payload, _Parameters], _Result]],
        Callable[Concatenate[Payload, _Parameters], _Result],
    ]:
        """Register a typed handler while preserving its original signature."""
        if config is not None and config.durable_name is not None:
            if durable is not None and durable != config.durable_name:
                raise ValueError(
                    "The JetStream durable and consumer config must agree."
                )
            durable = config.durable_name
        default_queue = "" if pull_sub else self._queue

        def decorate(
            handler: Callable[Concatenate[Payload, _Parameters], _Result],
        ) -> Callable[Concatenate[Payload, _Parameters], _Result]:
            subscription = Subscription(
                subject=event.subject,
                stream=event.stream,
                queue=default_queue if queue is None else queue,
                durable=durable,
                config=config,
                pull_sub=pull_sub,
                ack_policy=self._ack_policy if ack_policy is None else ack_policy,
                max_workers=max_workers,
                handler=handler,
            )
            self._subscriptions.append(subscription)
            return handler

        return decorate


@retry_pending.register
def _jetstream_retry(
    raw: Msg, context: ContextRepo, error: Exception, nack: bool
) -> bool:
    if not nack:
        return False
    try:
        delivered = raw.metadata.num_delivered
    except NotJSMessageError:
        return False
    consumer: ConsumerConfig = context.resolve("handler_.config")
    limit = consumer.max_deliver
    return limit is None or limit <= 0 or delivered < limit
