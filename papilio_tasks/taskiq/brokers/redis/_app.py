from ._base import Broker, RedisApplication
from ._native import RedisStreamBroker, RedisStreamClusterBroker
from ._sentinel import RedisStreamSentinelBroker
from .lists import RedisListApp
from .pubsub import RedisPubSubApp
from .streams import RedisStreamApp, stream_queues


class RedisApp(RedisApplication[Broker]):
    """Compatibility entry point for published Taskiq Redis applications."""

    @staticmethod
    def streams(url: str, *, queue: str, consumer_id: str = "0") -> RedisStreamApp:
        return RedisStreamApp(url, queue=queue, consumer_id=consumer_id)

    @staticmethod
    def lists(url: str, *, queue: str) -> RedisListApp:
        return RedisListApp(url, queue=queue)

    @staticmethod
    def pubsub(url: str, *, queue: str) -> RedisPubSubApp:
        return RedisPubSubApp(url, queue=queue)

    def _worker_queues(self, broker: Broker, queue: str) -> set[str]:
        if isinstance(
            broker,
            (RedisStreamBroker, RedisStreamClusterBroker, RedisStreamSentinelBroker),
        ):
            return stream_queues(broker, queue)
        return {queue}
