try:
    from taskiq import InMemoryBroker
except ModuleNotFoundError as error:
    if error.name != "taskiq":
        raise
    raise ModuleNotFoundError(
        "The in-memory broker requires Taskiq. Install papilio-tasks[taskiq].",
        name=error.name,
    ) from error

__all__ = ["InMemoryBroker"]
