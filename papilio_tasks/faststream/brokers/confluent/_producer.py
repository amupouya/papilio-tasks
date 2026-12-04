from asyncio import Future

from .._kafka._producer import TopicProducer
from ._native import KafkaBroker, Message, Topic

PublishResult = Message | None | Future[Message | None]


def _confirmed(result: PublishResult) -> bool:
    if not isinstance(result, Message) or result.error() is not None:
        return False
    offset = result.offset()
    return offset is not None and offset >= 0


class KafkaProducer(TopicProducer[Topic, PublishResult]):
    """Publish typed events through Confluent's Kafka driver."""

    def __init__(self, broker: KafkaBroker) -> None:
        super().__init__(broker.publish, _confirmed)
