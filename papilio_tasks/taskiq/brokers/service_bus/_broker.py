from asyncio import Lock, timeout
from collections.abc import AsyncGenerator, Callable, Iterable, Sequence
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from functools import partial
from logging import getLogger
from math import isfinite
from typing import cast

from ._entities import Destination, Queue, Source
from ._native import (
    AckableMessage,
    AmqpMessageBodyType,
    AsyncBroker,
    AutoLockRenewer,
    BrokerMessage,
    ServiceBusClient,
    ServiceBusMessage,
    ServiceBusReceivedMessage,
    ServiceBusReceiver,
    ServiceBusSender,
)

ENTITY_LABEL = "entity_name"
_logger = getLogger(__name__)


@dataclass(slots=True)
class _Sender:
    sender: ServiceBusSender
    lock: Lock = field(default_factory=Lock)


def _delay(label: object) -> float | None:
    if label is None:
        return None
    if isinstance(label, (int, float, str)) and not isinstance(label, bool):
        try:
            seconds = float(label)
        except (OverflowError, ValueError):
            pass
        else:
            if isfinite(seconds):
                return seconds
    raise ValueError("The Service Bus delay label must be a finite number of seconds.")


class ServiceBusBroker(AsyncBroker):
    """Taskiq delivery through scoped Azure Service Bus senders and receivers."""

    def __init__(
        self,
        client_factory: Callable[[], ServiceBusClient],
        *,
        destinations: Sequence[Destination],
        source: Source | None = None,
        max_lock_renewal_duration: float = 300,
        prefetch_count: int = 0,
        operation_timeout: float = 30,
    ) -> None:
        super().__init__()
        self._client_factory = client_factory
        entities: dict[str, Destination] = {}
        for destination in destinations:
            name = destination.name.casefold()
            previous = entities.setdefault(name, destination)
            if previous != destination:
                raise ValueError(
                    f"Conflicting Service Bus entity {destination.name!r}."
                )
        if not entities:
            raise ValueError("A Service Bus broker requires a publish destination.")
        values = entities.values()
        self.destinations = tuple(values)
        self.source = source
        self._entities = entities
        self._max_lock_renewal_duration = max_lock_renewal_duration
        self._prefetch_count = prefetch_count
        self._operation_timeout = operation_timeout
        self._client: ServiceBusClient | None = None
        self._receiver: ServiceBusReceiver | None = None
        self._receive_lock = Lock()
        self._senders: dict[Destination, _Sender] = {}
        self._resources: AsyncExitStack | None = None
        self._taskiq_started = False

    async def startup(self) -> None:
        if self._resources is not None:
            raise RuntimeError("The Service Bus broker is already running.")

        resources = AsyncExitStack()
        self._resources = resources
        try:
            client = self._client_factory()
            resources.push_async_callback(client.close)
            await client.__aenter__()
            self._client = client
            if self.source is not None:
                renewer = AutoLockRenewer(
                    max_lock_renewal_duration=self._max_lock_renewal_duration
                )
                resources.push_async_callback(renewer.close)
                if isinstance(self.source, Queue):
                    self._receiver = client.get_queue_receiver(
                        self.source.name,
                        auto_lock_renewer=renewer,
                        prefetch_count=self._prefetch_count,
                    )
                else:
                    self._receiver = client.get_subscription_receiver(
                        self.source.topic,
                        self.source.name,
                        auto_lock_renewer=renewer,
                        prefetch_count=self._prefetch_count,
                    )
                async with timeout(self._operation_timeout):
                    await self._receiver.__aenter__()
            self._taskiq_started = True
            await super().startup()
        except BaseException:
            try:
                await self.shutdown()
            except Exception:
                _logger.exception("Service Bus cleanup after failed startup")
            raise

    async def shutdown(self) -> None:
        resources = self._resources
        if resources is None:
            return

        self._resources = None
        try:
            if self._taskiq_started:
                self._taskiq_started = False
                await super().shutdown()
        finally:
            self._client = None
            self._receiver = None
            self._senders.clear()
            await resources.aclose()

    def _sender(self, label: object) -> _Sender:
        client = self._client
        if client is None:
            raise RuntimeError("The Service Bus broker requires an active startup.")
        name = self.destinations[0].name if label is None else label
        destination = None
        if isinstance(name, str):
            normalized = name.casefold()
            destination = self._entities.get(normalized)
        if destination is None:
            raise ValueError(f"Unconfigured Service Bus entity {label!r}.")

        active = self._senders.get(destination)
        if active is None:
            if isinstance(destination, Queue):
                sender = client.get_queue_sender(destination.name)
            else:
                sender = client.get_topic_sender(destination.name)
            active = _Sender(sender)
            self._senders[destination] = active
        return active

    async def kick(self, message: BrokerMessage) -> None:
        delay = message.labels.get("delay")
        seconds = _delay(delay)
        payload = ServiceBusMessage(
            message.message,
            application_properties={
                "__task_id": message.task_id,
                "__task_name": message.task_name,
                **message.labels,
            },
        )
        value = message.labels.get(ENTITY_LABEL)
        active = self._sender(value)
        async with active.lock:
            if seconds is None:
                await active.sender.send_messages(
                    payload, timeout=self._operation_timeout
                )
            else:
                scheduled_at = datetime.now(UTC) + timedelta(seconds=seconds)
                await active.sender.schedule_messages(
                    payload, scheduled_at, timeout=self._operation_timeout
                )

    async def _complete(
        self, receiver: ServiceBusReceiver, message: ServiceBusReceivedMessage
    ) -> None:
        async with self._receive_lock:
            async with timeout(self._operation_timeout):
                await receiver.complete_message(message)

    async def listen(self) -> AsyncGenerator[AckableMessage, None]:
        receiver = self._receiver
        if receiver is None:
            raise RuntimeError("Service Bus requires a running queue or subscription.")

        while self._receiver is receiver:
            # Bound the receive so settling a previous task can take the same lock.
            async with self._receive_lock:
                messages = await receiver.receive_messages(
                    max_message_count=1, max_wait_time=0.25
                )
            for message in messages:
                if message.body_type is not AmqpMessageBodyType.DATA:
                    raise TypeError(
                        "Service Bus task messages require an AMQP data body."
                    )
                chunks = cast(Iterable[bytes], message.body)
                data = b"".join(chunks)
                acknowledge = partial(self._complete, receiver, message)
                yield AckableMessage(data=data, ack=acknowledge)
