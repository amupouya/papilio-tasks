from asyncio import AbstractEventLoop, to_thread
from collections.abc import Callable, Iterable
from contextlib import AsyncExitStack
from typing import Protocol, TypeVar, cast

from ._admin import TopicAdmin
from ._native import AioKafkaBroker as _NativeBroker
from ._native import (
    AsyncBroker,
    AsyncResultBackend,
    DefaultPartitioner,
    KafkaAdminClient,
    NewTopic,
    RoundRobinPartitionAssignor,
    Topic,
    TopicConfig,
)

TopicType = str | NewTopic | Topic
_Result = TypeVar("_Result")


class _Stoppable(Protocol):
    async def stop(self) -> None: ...


def _topic_declaration(topic: Topic) -> NewTopic:
    config = topic.topic_config
    replicas = config.replica_assignments or None
    return NewTopic(
        topic.name,
        num_partitions=-1 if replicas else config.num_partitions,
        replication_factor=-1 if replicas else config.replication_factor,
        replica_assignments=replicas,
        topic_configs=config.topic_configs,
    )


class AioKafkaBroker(_NativeBroker):
    """Taskiq's Kafka broker with deferred topic administration and scoped cleanup."""

    def __init__(
        self,
        bootstrap_servers: str | list[str] | None,
        kafka_topic: TopicType | None = None,
        kafka_topics: Iterable[TopicType] | None = None,
        result_backend: AsyncResultBackend[_Result] | None = None,
        task_id_generator: Callable[[], str] | None = None,
        kafka_admin_client: KafkaAdminClient | None = None,
        loop: AbstractEventLoop | None = None,
        delete_topic_on_shutdown: bool = False,
    ) -> None:
        self._admin = TopicAdmin(bootstrap_servers, kafka_admin_client)

        def declared(topic: TopicType) -> Topic | NewTopic:
            if not isinstance(topic, str):
                return topic
            config = TopicConfig(declare=True)
            return Topic(topic, config)

        extra_topics = (declared(topic) for topic in kafka_topics or ())
        # Taskiq uses the admin facade's snapshot during its native startup.
        snapshot = cast(KafkaAdminClient, self._admin)
        super().__init__(
            bootstrap_servers or "localhost:9092",
            kafka_topic=kafka_topic,
            kafka_topics=extra_topics,
            result_backend=result_backend,
            task_id_generator=task_id_generator,
            kafka_admin_client=snapshot,
            loop=loop,
        )
        if isinstance(kafka_topic, Topic) and not kafka_topic.topic_config.declare:
            self._kafka_topics[kafka_topic.name] = kafka_topic
        self._remove_topics = delete_topic_on_shutdown
        self._running = False
        self._taskiq_started = False

    @classmethod
    def _normalize_default_topic(cls, kafka_topic: TopicType | None) -> NewTopic:
        if isinstance(kafka_topic, Topic) and kafka_topic.topic_config.declare:
            return _topic_declaration(kafka_topic)
        return super()._normalize_default_topic(kafka_topic)

    @classmethod
    def _get_declaration_topic(cls, topic: TopicType) -> NewTopic | None:
        if isinstance(topic, Topic) and topic.topic_config.declare:
            return _topic_declaration(topic)
        return super()._get_declaration_topic(topic)

    @property
    def topics(self) -> tuple[str, ...]:
        """Kafka topics that the native worker subscribes to."""
        return tuple(self._kafka_topics)

    async def startup(self) -> None:
        self._running = True
        try:
            declarations = [
                candidate
                for topic in self._kafka_topics.values()
                if (candidate := self._get_declaration_topic(topic)) is not None
            ]
            await to_thread(self._admin.prepare, declarations)
            if self._aiokafka_producer_params.partitioner is None:
                self._aiokafka_producer_params.partitioner = DefaultPartitioner()
            if self._aiokafka_consumer_params.partition_assignment_strategy is None:
                self._aiokafka_consumer_params.partition_assignment_strategy = (
                    RoundRobinPartitionAssignor,
                )
            self._taskiq_started = True
            await super().startup()
        except BaseException:
            await self.shutdown()
            raise

    async def shutdown(self) -> None:
        if not self._running:
            return
        self._running = False
        deletes = (
            self.topics if self._remove_topics and self._is_producer_started else ()
        )
        raw_aiokafka_producer = getattr(self, "_aiokafka_producer", None)
        producer = cast("_Stoppable | None", raw_aiokafka_producer)
        raw_aiokafka_consumer = getattr(self, "_aiokafka_consumer", None)
        consumer = cast("_Stoppable | None", raw_aiokafka_consumer)
        try:
            async with AsyncExitStack() as cleanup:
                cleanup.push_async_callback(to_thread, self._admin.finish, deletes)
                if producer is not None:
                    cleanup.push_async_callback(producer.stop)
                if consumer is not None:
                    cleanup.push_async_callback(consumer.stop)
                if self._taskiq_started:
                    await AsyncBroker.shutdown(self)
        finally:
            self._taskiq_started = False
            self._is_producer_started = False
            self._is_consumer_started = False
