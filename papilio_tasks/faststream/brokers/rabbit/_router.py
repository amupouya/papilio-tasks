from collections.abc import Callable
from dataclasses import dataclass
from typing import Concatenate, ParamSpec, TypeVar

from ._event import RabbitEvent
from ._native import (
    AckPolicy,
    AioPikaSendableMessage,
    Channel,
    NativeRouter,
    RabbitBroker,
    RabbitExchange,
    RabbitQueue,
)
from ._retry_middleware import RetryFailures
from .retry import RabbitRetryQueue

_Payload = TypeVar("_Payload", bound=AioPikaSendableMessage)
_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")


@dataclass(frozen=True, slots=True)
class Subscription:
    queue: RabbitQueue
    exchange: RabbitExchange
    channel: Channel | None
    ack_policy: AckPolicy | None
    handler: Callable[..., object]

    def register(self, router: NativeRouter | RabbitBroker) -> None:
        if isinstance(self.queue, RabbitRetryQueue):
            if self.ack_policy not in (None, AckPolicy.REJECT_ON_ERROR):
                raise ValueError("RabbitRetryQueue requires AckPolicy.REJECT_ON_ERROR.")
            middleware = RetryFailures(self.queue.retry_on)
            retrying = NativeRouter(middlewares=[middleware])
            subscriber = retrying.subscriber(
                self.queue,
                self.exchange,
                channel=self.channel,
                ack_policy=AckPolicy.REJECT_ON_ERROR,
            )
            subscriber(self.handler)
            router.include_router(retrying)
            return
        if self.ack_policy is None:
            subscriber = router.subscriber(
                self.queue, self.exchange, channel=self.channel
            )
        else:
            subscriber = router.subscriber(
                self.queue,
                self.exchange,
                channel=self.channel,
                ack_policy=self.ack_policy,
            )
        subscriber(self.handler)


class RabbitRouter:
    """Collect module subscriptions independently of any running broker."""

    def __init__(
        self,
        *,
        queue: RabbitQueue | str | None = None,
        channel: Channel | None = None,
        ack_policy: AckPolicy | None = None,
    ) -> None:
        self._queue = queue
        self._channel = channel
        self._ack_policy = ack_policy
        self._subscriptions: list[Subscription] = []

    @property
    def declarations(self) -> tuple[Subscription, ...]:
        """Return the declarations currently included by an application."""
        return tuple(self._subscriptions)

    def subscriber(
        self,
        event: RabbitEvent[_Payload],
        /,
        *,
        queue: RabbitQueue | str | None = None,
        channel: Channel | None = None,
        ack_policy: AckPolicy | None = None,
    ) -> Callable[
        [Callable[Concatenate[_Payload, _Parameters], _Result]],
        Callable[Concatenate[_Payload, _Parameters], _Result],
    ]:
        """Register a typed handler and return its original callable."""
        selected = self._queue if queue is None else queue
        if selected is None or selected == "":
            raise ValueError("A subscriber requires a named queue.")
        resolved = (
            RabbitQueue(selected, routing_key=event.routing_key)
            if isinstance(selected, str)
            else selected
        )
        if not resolved.name:
            raise ValueError("A subscriber requires a named queue.")
        if resolved.declare and resolved.routing() != event.routing_key:
            raise ValueError(
                f"Queue {resolved.name!r} must bind to {event.routing_key!r}."
            )

        def decorate(
            handler: Callable[Concatenate[_Payload, _Parameters], _Result],
        ) -> Callable[Concatenate[_Payload, _Parameters], _Result]:
            subscription = Subscription(
                queue=resolved,
                exchange=event.exchange,
                channel=self._channel if channel is None else channel,
                ack_policy=self._ack_policy if ack_policy is None else ack_policy,
                handler=handler,
            )
            self._subscriptions.append(subscription)
            return handler

        return decorate
