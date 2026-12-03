from collections.abc import AsyncIterator
from importlib import import_module

import pytest

from papilio_tasks.taskiq import (
    InMemoryBroker,
    Jobs,
    Provider,
    Router,
    Scope,
    create_worker,
    job,
    provide,
)


class Prices:
    pass


class Resources(Provider):
    def __init__(self):
        super().__init__()
        self.closed = []

    @provide(scope=Scope.REQUEST)
    async def prices(self) -> AsyncIterator[Prices]:
        service = Prices()
        try:
            yield service
        finally:
            self.closed.append(service)


async def test_discovered_handler_direct_and_on_independent_workers(
    tmp_path, monkeypatch
):
    root = tmp_path / "example_prices"
    tasks = root / "tasks"
    tasks.mkdir(parents=True)
    (root / "__init__.py").touch()
    (tasks / "__init__.py").touch()
    events = tasks / "events"
    events.mkdir()
    (events / "__init__.py").write_text("raise AssertionError('wrong role')")
    (tasks / "scheduler.py").write_text(
        "from papilio_tasks.taskiq import Router, Inject, job\n"
        "from test_job_worker import Prices\n"
        "refresh = job('prices.refresh', payload=int, result=int)\n"
        "router = Router()\n"
        "@router.task(refresh)\n"
        "async def run(value: int, *, prices: Inject[Prices]) -> int:\n"
        "    assert isinstance(prices, Prices)\n"
        "    return value + 1\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    first = Resources()
    broker = InMemoryBroker(await_inplace=True)
    create_worker(broker, modules=["example_prices"], providers=[first])
    module = import_module("example_prices.tasks.scheduler")
    assert await module.run(1, prices=Prices()) == 2

    second = Resources()
    other = InMemoryBroker(await_inplace=True)
    create_worker(
        other,
        modules=["example_prices"],
        routers=[module.router],
        providers=[second],
    )
    for_client = Jobs(broker)
    other_client = Jobs(other)
    await broker.startup()
    await other.startup()
    try:
        job_id = await for_client.enqueue(module.refresh, 17)
        assert (
            await for_client.wait_result(module.refresh, job_id, timeout=1)
            == 18
        )
    finally:
        await broker.shutdown()
    try:
        job_id = await other_client.enqueue(module.refresh, 23)
        assert (
            await other_client.wait_result(module.refresh, job_id, timeout=1)
            == 24
        )
    finally:
        await other.shutdown()
    assert len(first.closed) == len(second.closed) == 1
    assert first.closed[0] is not second.closed[0]


def test_contract_and_name_conflicts():
    refresh = job("prices.refresh", payload=int, result=int)
    router = Router()
    with pytest.raises(TypeError, match="payload"):

        @router.task(refresh)
        async def wrong(value: str) -> int:
            return 0

    with pytest.raises(TypeError, match="result"):

        @router.task(refresh)
        async def wrong_result(value: int) -> str:
            return str(value)

    @router.task(refresh)
    async def run(value: int) -> int:
        return value

    other = Router()
    other.task(refresh)(run)
    broker = InMemoryBroker()
    with pytest.raises(ValueError, match="prices.refresh"):
        create_worker(broker, routers=[router, other])
    assert broker.find_task(refresh.name) is None


def test_failed_registration_can_retry_on_same_broker(monkeypatch):
    broker = InMemoryBroker()
    router = Router()
    first = job("prices.first", payload=int, result=int)
    second = job("prices.second", payload=int, result=int)

    async def echo(value: int) -> int:
        return value

    router.task(first)(echo)
    router.task(second)(echo)
    register = broker.register_task

    def fail_second(*args, **kwargs):
        if kwargs["task_name"] == second.name:
            raise RuntimeError("registration failed")
        return register(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(broker, "register_task", fail_second)
        with pytest.raises(RuntimeError, match="registration failed"):
            create_worker(broker, routers=[router])
    assert broker.find_task(first.name) is None
    create_worker(broker, routers=[router])
    assert broker.find_task(second.name) is not None
