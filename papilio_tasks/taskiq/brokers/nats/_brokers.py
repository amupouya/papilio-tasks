from collections.abc import AsyncGenerator
from typing import TypeVar, cast

from ._native import (
    AsyncBroker,
    BaseJetStreamBroker,
    BrokerMessage,
    ConsumerConfig,
    JetStreamContext,
    NotFoundError,
)
from ._native import NatsBroker as _NativeNatsBroker
from ._native import PullBasedJetStreamBroker as _NativePullBroker
from ._native import PushBasedJetStreamBroker as _NativePushBroker

_Subscription = TypeVar("_Subscription")


def _destination(message: BrokerMessage, default: str) -> str:
    subject = message.labels.get("nats_subject", default)
    if not isinstance(subject, str):
        raise TypeError("The nats_subject label must be a string.")
    return subject


class NatsBroker(_NativeNatsBroker):
    """Taskiq's Core NATS broker with per-message subject routing."""

    async def kick(self, message: BrokerMessage) -> None:
        subject = _destination(message, self.subject)
        await self.client.publish(
            subject, payload=message.message, headers=message.labels
        )

    async def listen(self) -> AsyncGenerator[bytes, None]:
        subscription = await self.client.subscribe(  # pyright: ignore[reportUnknownMemberType]
            self.subject, queue=self.queue or ""
        )
        try:
            await self.client.flush()
            async for message in subscription.messages:
                yield message.data
        finally:
            if not self.client.is_closed:
                await subscription.unsubscribe()


class _JetStreamPublisher(BaseJetStreamBroker[_Subscription]):
    async def startup(self) -> None:
        if not self.is_scheduler_process:
            await super().startup()
            return
        try:
            await self.startup_publisher()
        except BaseException:
            await self.shutdown()
            raise

    async def startup_publisher(self) -> None:
        """Start the native broker client and stream without subscribing."""
        await AsyncBroker.startup(self)
        await self.client.connect(self.servers, **self.connection_kwargs)
        self.js = JetStreamContext(self.client)
        if self.stream_config.name is None:
            self.stream_config.name = self.stream_name
        if not self.stream_config.subjects:
            self.stream_config.subjects = [self.subject]
        await self._add_or_reuse_stream()

    async def kick(self, message: BrokerMessage) -> None:
        subject = _destination(message, self.subject)
        stream = self.stream_config.name or self.stream_name
        await self.js.publish(
            subject,
            payload=message.message,
            stream=stream,
            headers=message.labels.copy(),
        )

    async def _validate_consumer(self, config: ConsumerConfig, name: str) -> None:
        stream = self.stream_config.name or self.stream_name
        try:
            existing = await self.js.consumer_info(stream, name)
        except NotFoundError:
            return
        if (
            existing.config.filter_subject != config.filter_subject
            or existing.config.filter_subjects
        ):
            raise ValueError(
                f"JetStream consumer {name!r} already has a different subject filter."
            )


class PullBasedJetStreamBroker(
    _JetStreamPublisher[JetStreamContext.PullSubscription], _NativePullBroker
):
    """Taskiq's JetStream pull broker with a producer-only startup path."""

    async def _startup_consumer(self) -> None:
        config = cast("ConsumerConfig | None", self.consumer_config)
        if (
            config is None
            or config.filter_subject != self.subject
            or config.durable_name is None
        ):
            await super()._startup_consumer()
            return
        durable = config.durable_name
        await self._validate_consumer(config, durable)
        stream = self.stream_config.name or self.stream_name
        await self.js.add_consumer(stream, config=config)  # pyright: ignore[reportUnknownMemberType]
        self.consumer = await self.js.pull_subscribe(
            self.subject, durable=durable, stream=stream
        )


class PushBasedJetStreamBroker(
    _JetStreamPublisher[JetStreamContext.PushSubscription], _NativePushBroker
):
    """Taskiq's JetStream push broker with a producer-only startup path."""

    async def _startup_consumer(self) -> None:
        config = cast("ConsumerConfig | None", self.consumer_config)
        if (
            config is not None
            and config.filter_subject == self.subject
            and config.durable_name
        ):
            await self._validate_consumer(config, config.durable_name)
            stream = self.stream_config.name or self.stream_name
            self.consumer = await self.js.subscribe(
                self.subject,
                queue=self.queue or "",
                durable=config.durable_name,
                stream=stream,
                config=config,
                manual_ack=True,
            )
        else:
            await super()._startup_consumer()
