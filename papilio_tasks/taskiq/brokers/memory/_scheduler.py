from logging import getLogger
from typing import cast

from ...schedulers import Scheduler
from ._native import InMemoryBroker, drain_tasks

_logger = getLogger(__name__)


class LocalScheduler(Scheduler):
    """Own the local Taskiq broker that executes jobs dispatched by beat."""

    async def startup(self) -> None:
        try:
            await super().startup()
        except BaseException:
            try:
                await super().shutdown()
            except Exception:
                _logger.exception("InMemory broker cleanup after failed beat startup")
            raise

    async def shutdown(self) -> None:
        try:
            broker = cast(InMemoryBroker, self.broker)
            await drain_tasks(broker)
        finally:
            await super().shutdown()
