from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import cast

from ..._tools.retry import RETRY_LABELS, retry_labels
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


def _validate_topology(routes: Iterable[Route]) -> None:
    exchanges: dict[str, Exchange] = {}
    queue_bindings: dict[str, tuple[str, Queue]] = {}
    routing_keys: dict[tuple[str, str], str] = {}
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


def include_routes(
    existing: dict[str, Route],
    router: RabbitRouter,
    default_exchange: Exchange,
    default_queue: Queue,
) -> dict[str, Route]:
    exchange = (
        default_exchange
        if router.exchange is None
        else exchange_config(router.exchange)
    )
    router_queue = default_queue if router.queue is None else queue_config(router.queue)
    routes = existing.copy()
    handlers = {id(route.handler) for route in existing.values()}
    for declaration in router.declarations:
        task, options = declaration.handler, declaration.options
        name = options.get("name")
        if name is None:
            name = f"{task.__module__}:{task.__name__}"
        if not name.strip():
            raise ValueError("A task name must be nonempty.")
        if name in routes:
            raise ValueError(f"Task {name!r} is already registered.")
        if id(task) in handlers:
            raise ValueError(f"Task handler for {name!r} is already registered.")
        queue = (
            router_queue
            if declaration.queue is None
            else queue_config(declaration.queue)
        )
        schedule = cast("Mapping[str, object]", options).get("schedule")
        if schedule is not None and not isinstance(schedule, (Cron, Interval)):
            raise TypeError(f"Task {name!r} requires a Cron or Interval schedule.")
        labels = dict(options.get("labels", {}))
        reserved = {"queue_name", "task_name", "func"}
        if schedule is not None:
            reserved.add("schedule")
        if "retry" in options:
            reserved.update(RETRY_LABELS)
        conflicts = reserved.intersection(labels)
        if conflicts:
            raise ValueError(f"Task {name!r} uses reserved labels {sorted(conflicts)}.")
        if "retry" in options:
            labels.update(retry_labels(options["retry"]))
        routes[name] = Route(task, name, exchange, queue, schedule, labels)
        handlers.add(id(task))
    _validate_topology(routes.values())
    return routes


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
