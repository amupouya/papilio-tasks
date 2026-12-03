from typing import assert_type

from taskiq import AsyncTaskiqTask

from papilio_tasks.taskiq import AsyncBroker, Job


async def submit(broker: AsyncBroker) -> None:
    ping = Job[[], int]("ping", result=int)
    refresh = Job[[int, str], int]("prices.refresh", result=int)
    bulk = Job[[list[int]], int]("prices.bulk", result=int)
    assert_type(await ping.enqueue(broker), str)
    assert_type(await refresh.enqueue(broker, 17, "IRR"), str)
    assert_type(await bulk.enqueue(broker, [17, 18]), str)
    sender = refresh.sender(broker)
    assert_type(await sender.kiq(17, "IRR"), AsyncTaskiqTask[int])
