from ._base import BrokerFactory, RedisApplication
from ._native import RedisStreamBroker, RedisStreamClusterBroker
from ._sentinel import RedisStreamSentinelBroker

StreamBroker = RedisStreamBroker | RedisStreamClusterBroker | RedisStreamSentinelBroker


class RedisStreamApp(RedisApplication[StreamBroker]):
    """Compose Taskiq workers backed by Redis Streams."""

    def __init__(
        self,
        url: str | None = None,
        *,
        queue: str,
        consumer_id: str = "0",
        broker_factory: BrokerFactory[StreamBroker] | None = None,
    ) -> None:
        factory = broker_factory
        if factory is None:
            if url is None:
                raise ValueError("Provide a Redis URL or a stream broker factory.")
            factory = _stream_factory(url, consumer_id)
        super().__init__(queue=queue, broker_factory=factory)

    def _worker_queues(self, broker: StreamBroker, queue: str) -> set[str]:
        return stream_queues(broker, queue)


def stream_queues(broker: StreamBroker, queue: str) -> set[str]:
    queues = {queue, *broker.additional_streams}
    if isinstance(broker, RedisStreamClusterBroker):
        slots = {broker.redis.keyslot(name) for name in queues}
        if len(slots) > 1:
            raise ValueError("Redis Cluster worker streams must share a hash slot.")
    return queues


def _stream_factory(url: str, consumer_id: str) -> BrokerFactory[RedisStreamBroker]:
    def create(*, queue_name: str) -> RedisStreamBroker:
        return RedisStreamBroker(url, queue_name=queue_name, consumer_id=consumer_id)

    return create
