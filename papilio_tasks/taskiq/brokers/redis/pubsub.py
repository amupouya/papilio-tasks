from ._base import BrokerFactory, RedisApplication
from ._native import PubSubBroker
from ._sentinel import PubSubSentinelBroker

PubSubTransport = PubSubBroker | PubSubSentinelBroker


class RedisPubSubApp(RedisApplication[PubSubTransport]):
    """Compose Taskiq workers backed by Redis Pub/Sub."""

    def __init__(
        self,
        url: str | None = None,
        *,
        queue: str,
        broker_factory: BrokerFactory[PubSubTransport] | None = None,
    ) -> None:
        factory = broker_factory
        if factory is None:
            if url is None:
                raise ValueError("Provide a Redis URL or a Pub/Sub broker factory.")
            factory = _pubsub_factory(url)
        super().__init__(queue=queue, broker_factory=factory)


def _pubsub_factory(url: str) -> BrokerFactory[PubSubBroker]:
    def create(*, queue_name: str) -> PubSubBroker:
        return PubSubBroker(url, queue_name=queue_name)

    return create
