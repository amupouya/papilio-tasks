from collections.abc import Callable, Iterable

from .._kafka._app import GroupApp
from .._kafka._router import Subscription
from ._native import KafkaBroker, NativeRouter, Topic
from ._producer import KafkaProducer

BrokerFactory = Callable[[tuple[str, ...]], KafkaBroker]


def _create_broker(servers: tuple[str, ...]) -> KafkaBroker:
    return KafkaBroker(servers, acks="all")


class KafkaApp(GroupApp[Topic, KafkaBroker, KafkaProducer]):
    """Run Kafka feature routers and open independent producer scopes."""

    def __init__(
        self,
        bootstrap_servers: str | Iterable[str],
        *,
        broker_factory: BrokerFactory = _create_broker,
    ) -> None:
        super().__init__(bootstrap_servers, broker_factory)
        self.add_broker(self._consumer)

    def _include(self, declarations: tuple[Subscription[Topic], ...]) -> None:
        router = NativeRouter()
        for declaration in declarations:
            self._register(router, declaration)
        self._consumer.include_router(router)

    def _register(
        self, broker: KafkaBroker | NativeRouter, subscription: Subscription[Topic]
    ) -> None:
        options = subscription.options()
        subscriber = broker.subscriber(subscription.topic, **options)
        subscriber(subscription.handler)

    def _wrap(self, broker: KafkaBroker) -> KafkaProducer:
        return KafkaProducer(broker)
