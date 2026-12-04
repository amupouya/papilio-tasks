from asyncio import run
from typing import cast
from unittest.mock import create_autospec

import pytest

from papilio_tasks.taskiq.brokers.memory import InMemoryApp, InMemoryBroker


def test_in_memory_app_rejects_duplicate_registration_atomically() -> None:
    broker = create_autospec(InMemoryBroker(), spec_set=True)
    broker._running_tasks = set()
    native_broker = cast(InMemoryBroker, broker)
    app = InMemoryApp(broker_factory=lambda: native_broker)

    async def invoice() -> str:
        return "INV-42"

    async def report() -> int:
        return 2

    app.include_tasks(invoice)
    with pytest.raises(ValueError, match="already registered"):
        app.include_tasks(report, invoice)

    async def verify() -> None:
        async with app.run() as runner:
            with pytest.raises(ValueError, match="not registered"):
                runner.task(report)

    run(verify())
    broker.register_task.assert_called_once()


def test_in_memory_app_shuts_down_after_startup_failure() -> None:
    broker = create_autospec(InMemoryBroker, instance=True, spec_set=True)
    broker.startup.side_effect = RuntimeError("Startup failed.")
    native_broker = cast(InMemoryBroker, broker)
    app = InMemoryApp(broker_factory=lambda: native_broker)

    async def enter_app() -> None:
        async with app.run():
            pytest.fail("The app yielded a runner after startup failure.")

    with pytest.raises(RuntimeError, match="Startup failed"):
        run(enter_app())
    broker.shutdown.assert_awaited_once_with()
