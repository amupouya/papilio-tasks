from asyncio import run
from typing import assert_type

from papilio_tasks.taskiq.brokers.memory import InMemoryBroker


def test_in_memory_brokers_keep_task_registrations_independent() -> None:
    async def round_trip() -> None:
        first = InMemoryBroker(max_stored_results=10)
        second = InMemoryBroker(max_stored_results=20)

        @first.task(task_name="increment")
        async def increment_once(value: int) -> int:
            return value + 1

        @second.task(task_name="increment")
        async def increment_twice(value: int) -> int:
            return value + 2

        async with first, second:
            first_job = await increment_once.kiq(40)
            second_job = await increment_twice.kiq(40)
            first_result = await first_job.wait_result(timeout=5)
            second_result = await second_job.wait_result(timeout=5)

        assert_type(first_result.return_value, int)
        assert first_result.return_value == 41
        assert second_result.return_value == 42

    run(round_trip())
