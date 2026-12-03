from asyncio import TaskGroup, run, sleep
from unittest.mock import AsyncMock, MagicMock

import pytest
from taskiq import BrokerMessage

from papilio_tasks.taskiq.brokers.service_bus import Queue, ServiceBusBroker


def test_service_bus_reuses_and_serializes_a_destination_sender() -> None:
    client = MagicMock()
    client.close = AsyncMock()
    sender = client.get_queue_sender.return_value
    pending = 0

    async def send(_message: object, **_options: object) -> None:
        nonlocal pending
        pending += 1
        assert pending == 1
        await sleep(0)
        pending -= 1

    sender.send_messages = AsyncMock(side_effect=send)
    broker = ServiceBusBroker(lambda: client, destinations=(Queue("billing"),))

    async def verify() -> None:
        async with broker, TaskGroup() as publications:
            for task_id in ("first", "second", "third"):
                message = BrokerMessage(
                    task_id=task_id,
                    task_name="billing.invoice",
                    message=b"task",
                    labels={},
                )
                publications.create_task(broker.kick(message))

    run(verify())
    client.get_queue_sender.assert_called_once_with("billing")
    assert sender.send_messages.await_count == 3
    client.close.assert_awaited_once()


def test_service_bus_closes_client_and_renewer_when_receiver_startup_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = MagicMock()
    client.close = AsyncMock()
    receiver = client.get_queue_receiver.return_value
    receiver.__aenter__.side_effect = RuntimeError("Could not open receiver")
    renewer = MagicMock()
    renewer.close = AsyncMock()
    monkeypatch.setattr(
        "papilio_tasks.taskiq.brokers.service_bus._broker.AutoLockRenewer",
        MagicMock(return_value=renewer),
    )
    queue = Queue("billing")
    broker = ServiceBusBroker(lambda: client, destinations=(queue,), source=queue)

    with pytest.raises(RuntimeError, match="Could not open receiver"):
        run(broker.startup())
    run(broker.shutdown())
    renewer.close.assert_awaited_once()
    client.close.assert_awaited_once()
