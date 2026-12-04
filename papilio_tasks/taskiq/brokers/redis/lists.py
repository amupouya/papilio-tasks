from ._base import BrokerFactory, RedisApplication
from ._native import ListQueueBroker, ListQueueClusterBroker
from ._sentinel import ListQueueSentinelBroker

ListBroker = ListQueueBroker | ListQueueClusterBroker | ListQueueSentinelBroker


class RedisListApp(RedisApplication[ListBroker]):
    """Compose Taskiq workers backed by Redis Lists."""

    def __init__(
        self,
        url: str | None = None,
        *,
        queue: str,
        broker_factory: BrokerFactory[ListBroker] | None = None,
    ) -> None:
        factory = broker_factory
        if factory is None:
            if url is None:
                raise ValueError("Provide a Redis URL or a list broker factory.")
            factory = _list_factory(url)
        super().__init__(queue=queue, broker_factory=factory)


def _list_factory(url: str) -> BrokerFactory[ListQueueBroker]:
    def create(*, queue_name: str) -> ListQueueBroker:
        return ListQueueBroker(url, queue_name=queue_name)

    return create
