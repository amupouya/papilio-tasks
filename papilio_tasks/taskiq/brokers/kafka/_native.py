try:
    from aiokafka.coordinator.assignors.roundrobin import RoundRobinPartitionAssignor  # pyright: ignore[reportMissingTypeStubs]
    from aiokafka.partitioner import DefaultPartitioner  # pyright: ignore[reportMissingTypeStubs]
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError
    from taskiq import AsyncBroker, AsyncResultBackend
    from taskiq_aio_kafka import AioKafkaBroker  # pyright: ignore[reportMissingTypeStubs]
    from taskiq_aio_kafka.constants import TASK_TOPIC_LABEL  # pyright: ignore[reportMissingTypeStubs]
    from taskiq_aio_kafka.kicker import AioKafkaKicker  # pyright: ignore[reportMissingTypeStubs]
    from taskiq_aio_kafka.topic import Topic, TopicConfig  # pyright: ignore[reportMissingTypeStubs]
except ModuleNotFoundError as error:
    if error.name not in {"aiokafka", "kafka", "taskiq", "taskiq_aio_kafka"}:
        raise
    raise ModuleNotFoundError(
        "The Kafka broker requires the Taskiq Kafka adapter. "
        "Install papilio-tasks[taskiq-kafka].",
        name=error.name,
    ) from error

__all__ = [
    "TASK_TOPIC_LABEL",
    "AioKafkaBroker",
    "AioKafkaKicker",
    "AsyncBroker",
    "AsyncResultBackend",
    "DefaultPartitioner",
    "KafkaAdminClient",
    "NewTopic",
    "RoundRobinPartitionAssignor",
    "Topic",
    "TopicAlreadyExistsError",
    "TopicConfig",
]
