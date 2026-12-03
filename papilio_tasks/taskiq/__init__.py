"""Public Taskiq job API."""

try:
    from taskiq import AsyncBroker, InMemoryBroker, SendTaskError
except ModuleNotFoundError as error:
    if error.name != "taskiq":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[taskiq] to use the Taskiq integration",
        name="taskiq",
    ) from error

from .job import Job

__all__ = ["AsyncBroker", "InMemoryBroker", "Job", "SendTaskError"]
