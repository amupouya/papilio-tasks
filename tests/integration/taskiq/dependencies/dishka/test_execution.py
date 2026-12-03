from asyncio import CancelledError, Event, gather, run, sleep, timeout
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from inspect import signature
from typing import Annotated, assert_type

import pytest
from dishka import Provider, Scope, make_async_container
from taskiq import Context, TaskiqDepends, TaskiqMessage
from taskiq.kicker import AsyncKicker
from taskiq.task import AsyncTaskiqTask

from papilio_tasks.taskiq.brokers.memory import InMemoryApp, InMemoryBroker
from papilio_tasks.taskiq.dependencies.dishka import (
    FromDishka,
    TaskiqProvider,
    inject,
    setup_dishka,
)


@dataclass(frozen=True)
class _Request:
    task_id: str


@dataclass(frozen=True)
class _AppService:
    value: str = "shared"


def test_dishka_resolves_each_task_context_and_closes_its_scope() -> None:
    created: dict[str, _Request] = {}
    closed: dict[str, BaseException | None] = {}
    roots: list[_AppService] = []
    root_closed = False

    async def service() -> AsyncGenerator[_AppService, None]:
        nonlocal root_closed
        root = _AppService()
        roots.append(root)
        try:
            yield root
        finally:
            root_closed = True

    async def request(
        message: TaskiqMessage, _service: _AppService
    ) -> AsyncGenerator[_Request, BaseException | None]:
        current = _Request(message.task_id)
        created[message.task_id] = current
        failure = yield current
        await sleep(0)
        closed[message.task_id] = failure

    both_running = Event()
    observed: set[str] = set()

    @inject
    async def report(request: FromDishka[_Request], /, value: str) -> str:
        observed.add(request.task_id)
        if len(observed) == 2:
            both_running.set()
        await both_running.wait()
        if value == "error":
            raise ValueError(f"{request.task_id} failed")
        return f"{value}:{request.task_id}"

    @inject
    async def cancelled(request: FromDishka[_Request], /) -> str:
        await sleep(20)
        return request.task_id

    async def verify() -> None:
        provider = Provider()
        provider.provide(service, scope=Scope.APP)
        provider.provide(request, scope=Scope.REQUEST)
        container = make_async_container(provider, TaskiqProvider())

        def broker_factory() -> InMemoryBroker:
            broker = InMemoryBroker()
            setup_dishka(container, broker)
            return broker

        app = InMemoryApp(broker_factory=broker_factory)
        app.include_tasks(report, cancelled)
        try:
            async with timeout(6), app.run() as worker:
                assert tuple(signature(report).parameters) == ("value",)
                active = worker.task(report)
                assert "request" not in signature(active.original_func).parameters
                passed = await active.kiq("ok")
                assert_type(passed, AsyncTaskiqTask[str])
                failed = await active.kiq("error")
                timed_out = (
                    await worker.task(cancelled).kicker().with_labels(timeout=0.1).kiq()
                )

                success, failure, cancellation = await gather(
                    passed.wait_result(timeout=3),
                    failed.wait_result(timeout=3),
                    timed_out.wait_result(timeout=3),
                )
                assert success.return_value == f"ok:{passed.task_id}"
                assert isinstance(failure.error, ValueError)
                assert failed.task_id in str(failure.error)
                assert isinstance(cancellation.error, TimeoutError)

                assert observed == {passed.task_id, failed.task_id}
                assert len(roots) == 1
                assert len(created) == 3
                assert set(created) == set(closed)
                assert closed[passed.task_id] is None
                assert isinstance(closed[failed.task_id], ValueError)
                assert isinstance(closed[timed_out.task_id], CancelledError)
            assert not root_closed
        finally:
            await container.close()
        assert root_closed

    run(verify())


def test_dishka_preserves_native_parameters_and_rejects_rebinding() -> None:
    def app_service() -> _AppService:
        return _AppService()

    def request(message: TaskiqMessage) -> _Request:
        return _Request(message.task_id)

    def mixed(
        service: FromDishka[_AppService],
        /,
        prefix: str = "value",
        *,
        request: FromDishka[_Request],
        context: Annotated[Context, TaskiqDepends()],
        suffix: str = "done",
    ) -> tuple[str, str, str]:
        assert context.message.task_id == request.task_id
        return f"{prefix}:{service.value}", suffix, request.task_id

    async def verify() -> None:
        provider = Provider(scope=Scope.REQUEST)
        provider.provide(app_service)
        provider.provide(request)
        container = make_async_container(provider, TaskiqProvider())
        another = make_async_container(provider, TaskiqProvider())

        def factory() -> InMemoryBroker:
            broker = InMemoryBroker()
            assert setup_dishka(container, broker) is broker
            assert setup_dishka(container, broker) is broker
            with pytest.raises(ValueError, match="another Dishka container"):
                setup_dishka(another, broker)
            return broker

        app = InMemoryApp(broker_factory=factory)
        app.include_tasks(mixed)
        try:
            async with timeout(5), app.run() as worker:
                task = worker.task(mixed)
                parameters = signature(task.original_func).parameters
                assert "service" not in parameters
                assert "request" not in parameters
                kicker: AsyncKicker[..., tuple[str, str, str]] = task.kicker()
                job = await kicker.kiq("custom")
                result = await job.wait_result(timeout=3)
                assert result.return_value == ("custom:shared", "done", job.task_id)
        finally:
            await container.close()
            await another.close()

    run(verify())
