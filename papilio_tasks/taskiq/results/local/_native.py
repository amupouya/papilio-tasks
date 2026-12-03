try:
    from taskiq.brokers.inmemory_broker import (
        InmemoryResultBackend as InMemoryResultBackend,
    )
    from taskiq.result_backends.dummy import DummyResultBackend
except ModuleNotFoundError as error:
    if error.name != "taskiq":
        raise
    raise ModuleNotFoundError(
        "Local result backends require papilio-tasks[taskiq].", name=error.name
    ) from error

__all__ = ["DummyResultBackend", "InMemoryResultBackend"]
