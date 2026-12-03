"""Public contracts and client for Taskiq jobs."""

from dishka import FromDishka as Inject
from dishka import Provider, Scope, provide
from taskiq import (
    AsyncBroker,
    InMemoryBroker,
    SendTaskError,
    TaskiqResultTimeoutError,
)

from .schemas.jobs import Job, job
from .services.jobs import Jobs
from .services.worker import create_worker
from .tools.router import Router

__all__ = [
    "AsyncBroker",
    "InMemoryBroker",
    "Inject",
    "Job",
    "Jobs",
    "Provider",
    "Router",
    "Scope",
    "SendTaskError",
    "TaskiqResultTimeoutError",
    "create_worker",
    "job",
    "provide",
]
