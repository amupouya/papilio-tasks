from asyncio import Event, run, timeout
from typing import assert_type

import pytest
from taskiq import TaskiqResult
from taskiq.exceptions import TaskiqResultTimeoutError

from papilio_tasks.taskiq.brokers.memory import InMemoryApp, InMemoryBroker
from papilio_tasks.taskiq.results.local import InMemoryResultBackend
from papilio_tasks.taskiq.results.reader import ResultReader


def test_reader_wait_deadline_and_native_in_memory_eviction() -> None:
    async def verify() -> None:
        backend = InMemoryResultBackend[int](max_stored_results=1)
        reader = ResultReader(backend)
        gate = Event()

        def factory() -> InMemoryBroker:
            broker = InMemoryBroker()
            return broker.with_result_backend(backend)

        async def invoice(value: int) -> int:
            await gate.wait()
            return value

        app = InMemoryApp(broker_factory=factory)
        app.include_tasks(invoice)
        async with app.run() as runner:
            task = runner.task(invoice)
            issued = await task.kiq(41)
            detached = reader.task(issued.task_id)
            try:
                assert not await detached.is_ready()
                async with timeout(2):
                    with pytest.raises(TaskiqResultTimeoutError):
                        await detached.wait_result(check_interval=10, timeout=0.05)
            finally:
                gate.set()
            result = await detached.wait_result(timeout=2)
            assert_type(result, TaskiqResult[int])
            assert result.return_value == 41

            next_job = await task.kiq(42)
            newest = reader.task(next_job.task_id)
            assert (await newest.wait_result(timeout=2)).return_value == 42
            assert not await detached.is_ready()

    run(verify())
