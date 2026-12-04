try:
    from confluent_kafka import Message
    from faststream import AckPolicy
    from faststream.confluent import ConfluentConfig, KafkaBroker, Topic, TopicPartition
except ImportError as error:
    missing = error if isinstance(error, ModuleNotFoundError) else error.__cause__
    if not isinstance(missing, ModuleNotFoundError) or missing.name not in {
        "faststream",
        "confluent_kafka",
    }:
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-confluent] to use FastStream with Confluent Kafka.",
        name=missing.name,
    ) from error

__all__ = [
    "AckPolicy",
    "ConfluentConfig",
    "KafkaBroker",
    "Message",
    "Topic",
    "TopicPartition",
]
