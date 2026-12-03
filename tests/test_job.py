import asyncio
from unittest.mock import AsyncMock

import pytest

from papilio_tasks.taskiq import InMemoryBroker, Job, SendTaskError


def test_independent_submissions():
    broker = InMemoryBroker()
    broker.kick = AsyncMock()
    refresh = Job[[int], int]("prices.refresh", result=int)
    first = asyncio.run(refresh.enqueue(broker, 17))
    sender = refresh.sender(
        broker, execution_id="second", labels={"queue_name": "prices"}
    )
    second = asyncio.run(sender.kiq(23))
    messages = [
        broker.formatter.loads(call.args[0].message)
        for call in broker.kick.await_args_list
    ]
    assert broker.find_task(refresh.name) is None
    assert [m.task_name for m in messages] == [refresh.name, refresh.name]
    assert [m.task_id for m in messages] == [first, second.task_id]
    assert first != second.task_id == "second"
    assert [m.args for m in messages] == [[17], [23]]
    assert messages[0].labels == {}
    assert messages[1].labels["queue_name"] == "prices"


def test_publication_failure():
    broker = InMemoryBroker()
    broker.kick = AsyncMock(side_effect=ConnectionError("offline"))
    ping = Job[[], int]("ping", result=int)
    with pytest.raises(SendTaskError) as failure:
        asyncio.run(ping.enqueue(broker))
    assert isinstance(failure.value.__cause__, ConnectionError)


def test_keyword_payload_preserves_names():
    broker = InMemoryBroker()
    broker.kick = AsyncMock()
    update = Job[..., int]("update", result=int)
    asyncio.run(update.enqueue(broker, broker="branch", execution_id="business-id"))
    wire = broker.kick.await_args.args[0]
    message = broker.formatter.loads(wire.message)
    assert message.kwargs == {"broker": "branch", "execution_id": "business-id"}
    assert message.task_id != "business-id"


def test_blank_name_is_rejected():
    with pytest.raises(ValueError, match="nonempty"):
        Job[[], int](" ", result=int)
