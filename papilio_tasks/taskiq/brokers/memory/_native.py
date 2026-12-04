try:
    from taskiq import InMemoryBroker, ScheduleSource
except ModuleNotFoundError as error:
    if error.name != "taskiq":
        raise
    raise ModuleNotFoundError(
        "The in-memory broker requires Taskiq. Install papilio-tasks[taskiq].",
        name=error.name,
    ) from error

__all__ = ["InMemoryBroker", "ScheduleSource", "drain_tasks"]


async def drain_tasks(broker: InMemoryBroker) -> None:
    await broker.wait_all()
    # Taskiq 0.13 takes a snapshot in wait_all(). A task can enqueue a retry
    # while that snapshot is running.
    while any(
        not task.done()
        for task in broker._running_tasks  # pyright: ignore[reportPrivateUsage]
    ):
        await broker.wait_all()
