import pytest

from papilio_tasks.taskiq import (
    InMemoryBroker,
    Jobs,
    TaskiqResultTimeoutError,
    job,
)


@pytest.mark.asyncio
async def test_job_result_can_be_read_by_another_client():
    broker = InMemoryBroker(await_inplace=True)

    @broker.task(task_name="prices.refresh")
    async def refresh(catalog_id: int) -> int:
        return catalog_id + 1

    definition = job("prices.refresh", payload=int, result=int)
    sender = Jobs(broker)
    reader = Jobs(broker)
    identifier = await sender.enqueue(definition, 17)
    assert await reader.wait_result(definition, identifier, timeout=1) == 18


@pytest.mark.asyncio
async def test_job_failure_and_wait_timeout():
    broker = InMemoryBroker(await_inplace=True)

    @broker.task(task_name="prices.refresh")
    async def refresh(catalog_id: int) -> int:
        raise ValueError("unavailable")

    definition = job("prices.refresh", payload=int, result=int)
    client = Jobs(broker)
    identifier = await client.enqueue(definition, 17)
    with pytest.raises(ValueError, match="unavailable"):
        await client.wait_result(definition, identifier, timeout=1)
    with pytest.raises(TaskiqResultTimeoutError):
        await client.wait_result(definition, "missing", timeout=0.01)
