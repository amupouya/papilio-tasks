try:
    from faststream import AckPolicy
    from faststream.kafka import KafkaBroker, RecordMetadata, Topic, TopicPartition
    from faststream.kafka import KafkaRouter as NativeRouter
except ImportError as error:
    missing = error if isinstance(error, ModuleNotFoundError) else error.__cause__
    if not isinstance(missing, ModuleNotFoundError) or missing.name not in {
        "faststream",
        "aiokafka",
    }:
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-kafka] to use FastStream with AIOKafka.",
        name=missing.name,
    ) from error

__all__ = [
    "AckPolicy",
    "KafkaBroker",
    "NativeRouter",
    "RecordMetadata",
    "Topic",
    "TopicPartition",
]
