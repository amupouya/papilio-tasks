from asyncio import Future

from .._kafka._producer import TopicProducer
from ._native import KafkaBroker, RecordMetadata, Topic

PublishResult = RecordMetadata | Future[RecordMetadata]


def _confirmed(result: PublishResult) -> bool:
    # AIOKafka's acks=0 path can return None despite the driver's annotation.
    return isinstance(result, RecordMetadata) and result.offset >= 0


class KafkaProducer(TopicProducer[Topic, PublishResult]):
    """Publish typed events through AIOKafka."""

    def __init__(self, broker: KafkaBroker) -> None:
        super().__init__(broker.publish, _confirmed)
