from collections import ChainMap
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass

from ..._tools.registration import registration_name, registration_options
from ...schedulers.triggers import Cron, Interval
from ._native import Exchange, ExchangeType, Queue
from ._router import RabbitRouter


@dataclass(frozen=True, slots=True)
class Route:
    handler: Callable[..., object]
    name: str
    exchange: Exchange
    queue: Queue
    schedule: Cron | Interval | None
    labels: Mapping[str, object]

    @property
    def routing_key(self) -> str:
        return self.queue.routing_key or self.queue.name


def exchange_config(exchange: Exchange | str) -> Exchange:
    if isinstance(exchange, str):
        exchange = Exchange(name=exchange, type=ExchangeType.DIRECT)
    if not exchange.name:
        raise ValueError("RabbitApp requires a named exchange.")
    if exchange.type not in {ExchangeType.DIRECT, ExchangeType.TOPIC}:
        raise ValueError(
            "RabbitApp requires a direct or topic exchange for queue routing."
        )
    return exchange


def queue_config(queue: Queue | str) -> Queue:
    if isinstance(queue, str):
        queue = Queue(name=queue)
    if not queue.name:
        raise ValueError("RabbitApp requires a named queue.")
    return queue


class Topology:
    """Stage one router's task and binding checks before committing its routes."""

    def __init__(self) -> None:
        self.routes: dict[str, Route] = {}
        self._handlers: set[int] = set()
        self._exchanges: dict[str, Exchange] = {}
        self._bindings: dict[str, tuple[str, Queue]] = {}
        self._routing_keys: dict[tuple[str, str], str] = {}

    def include(
        self, router: RabbitRouter, default_exchange: Exchange, default_queue: Queue
    ) -> None:
        exchange = (
            default_exchange
            if router.exchange is None
            else exchange_config(router.exchange)
        )
        router_queue = (
            default_queue if router.queue is None else queue_config(router.queue)
        )
        routes: dict[str, Route] = {}
        handlers: set[int] = set()
        for declaration in router.declarations:
            task, options = declaration.handler, declaration.options
            name = registration_name(task, options)
            if name in self.routes or name in routes:
                raise ValueError(f"Task {name!r} is already registered.")
            task_id = id(task)
            if task_id in self._handlers or task_id in handlers:
                raise ValueError(f"Task handler for {name!r} is already registered.")
            queue = (
                router_queue
                if declaration.queue is None
                else queue_config(declaration.queue)
            )
            schedule, labels = registration_options(
                name, options, route_labels={"queue_name"}
            )
            routes[name] = Route(task, name, exchange, queue, schedule, labels)
            handlers.add(task_id)

        pending = routes.values()
        self._bind(pending)
        self.routes.update(routes)
        self._handlers.update(handlers)

    def _bind(self, routes: Iterable[Route]) -> None:
        exchanges = ChainMap({}, self._exchanges)
        queue_bindings = ChainMap({}, self._bindings)
        routing_keys = ChainMap({}, self._routing_keys)
        for route in routes:
            exchange = route.exchange
            queue = route.queue
            existing_exchange = exchanges.setdefault(exchange.name, exchange)
            if existing_exchange != exchange:
                raise ValueError(
                    f"Conflicting configuration for exchange {exchange.name!r}."
                )
            binding = (exchange.name, queue)
            existing_binding = queue_bindings.setdefault(queue.name, binding)
            if existing_binding != binding:
                raise ValueError(f"Conflicting configuration for queue {queue.name!r}.")
            routing_key = route.routing_key
            if exchange.type == ExchangeType.TOPIC and any(
                word in {"*", "#"} for word in routing_key.split(".")
            ):
                raise ValueError(
                    f"RabbitApp requires a concrete routing key for {queue.name!r}."
                )
            key = (exchange.name, routing_key)
            existing_queue = routing_keys.setdefault(key, queue.name)
            if existing_queue != queue.name:
                raise ValueError(
                    f"Routing key {routing_key!r} addresses multiple queues on {exchange.name!r}."
                )
        self._exchanges.update(exchanges.maps[0])
        self._bindings.update(queue_bindings.maps[0])
        self._routing_keys.update(routing_keys.maps[0])


def worker_routes(
    routes: Iterable[Route], exchange: str, queues: Sequence[str] | None
) -> list[Route]:
    selected = [route for route in routes if route.exchange.name == exchange]
    if not selected:
        raise ValueError(f"No tasks are registered on exchange {exchange!r}.")
    if queues is None:
        return selected

    requested = {queues} if isinstance(queues, str) else set(queues)
    available = {route.queue.name for route in selected}
    if not requested or requested - available:
        raise ValueError(f"Invalid worker queue selection on exchange {exchange!r}.")
    return [route for route in selected if route.queue.name in requested]
