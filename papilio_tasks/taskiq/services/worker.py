"""Assemble execution routers on a caller-selected Taskiq broker."""

from collections.abc import Sequence

from dishka import Provider, make_async_container
from dishka.integrations.taskiq import TaskiqProvider
from taskiq import AsyncBroker

from papilio_tasks.infra.taskiq.application import setup_container
from papilio_tasks.infra.taskiq.brokers.base import Broker
from papilio_tasks.tools.bootstrap import Bootstrapper

from ..tools.router import Router


def create_worker[B: AsyncBroker](
    broker: B,
    *,
    modules: Sequence[str] = (),
    routers: Sequence[Router] = (),
    providers: Sequence[Provider] = (),
) -> B:
    """Discover tasks/scheduler routers and bind them before broker startup."""
    if "papilio_container" in broker.state:
        raise ValueError("Broker already has a Papilio application")
    discovery = Bootstrapper(modules)
    discovered = discovery.routers("tasks.scheduler", Router)
    selected = dict.fromkeys([*discovered, *routers])
    handlers = {}
    for router in selected:
        for name, handler in router._handlers.items():
            if name in handlers or broker.find_task(name) is not None:
                raise ValueError(f"Duplicate job name: {name}")
            handlers[name] = handler

    integration = TaskiqProvider()
    container = make_async_container(integration, *providers)
    transport = Broker(broker)
    try:
        for handler in handlers.values():
            handler.register(transport)
        setup_container(broker, container)
    except Exception:
        # Preflight verified these names were free before registration.
        for name in handlers:
            broker.local_task_registry.pop(name, None)
        raise
    return broker
