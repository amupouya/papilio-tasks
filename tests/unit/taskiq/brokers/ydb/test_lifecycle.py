from asyncio import TaskGroup, run
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from taskiq import BrokerMessage
from ydb.issues import AlreadyExists, SchemeError

from papilio_tasks.taskiq.brokers.ydb import DriverConfig, YdbBroker


def _mock_driver(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    driver = MagicMock()
    driver.wait = AsyncMock()
    driver.stop = AsyncMock()
    driver.topic_client.describe_topic = AsyncMock()
    monkeypatch.setattr(
        "papilio_tasks.taskiq.brokers.ydb._broker.Driver",
        MagicMock(return_value=driver),
    )
    return driver


def test_ydb_reuses_one_writer_for_concurrent_sends_until_scope_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver = _mock_driver(monkeypatch)
    writer = driver.topic_client.writer.return_value
    writer.write_with_ack = AsyncMock()
    writer.close = AsyncMock()
    config = DriverConfig("grpc://localhost:2136", "/local")
    broker = YdbBroker(config, topic_path="billing")
    driver.wait.assert_not_awaited()

    def message(task_id: str) -> BrokerMessage:
        return BrokerMessage(
            task_id=task_id, task_name="billing.invoice", message=b"payload", labels={}
        )

    async def verify() -> None:
        async with broker, TaskGroup() as publications:
            publications.create_task(broker.kick(message("invoice-1")))
            publications.create_task(broker.kick(message("invoice-2")))

    run(verify())
    driver.topic_client.writer.assert_called_once()
    assert writer.write_with_ack.await_count == 2
    writer.close.assert_awaited_once()
    driver.stop.assert_awaited_once()


def test_ydb_stops_driver_when_a_configured_topic_is_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver = _mock_driver(monkeypatch)
    error = SchemeError("Topic does not exist")
    driver.topic_client.describe_topic.side_effect = error
    config = DriverConfig("grpc://localhost:2136", "/local")
    broker = YdbBroker(config, topic_path="billing", declare=False)

    with pytest.raises(SchemeError) as failure:
        run(broker.startup())
    assert failure.value is error
    run(broker.shutdown())
    driver.stop.assert_awaited_once()


def test_ydb_waits_for_a_concurrently_created_topic_to_be_visible(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver = _mock_driver(monkeypatch)
    consumer = SimpleNamespace(name="billing-consumer")
    driver.topic_client.describe_topic.side_effect = [
        SchemeError("Topic does not exist"),
        SchemeError("Topic is not visible yet"),
        SimpleNamespace(consumers=[consumer]),
    ]
    driver.topic_client.create_topic = AsyncMock(side_effect=AlreadyExists("billing"))
    config = DriverConfig("grpc://localhost:2136", "/local")
    broker = YdbBroker(config, topic_path="billing", consumer=consumer.name)
    broker.is_worker_process = True

    async def verify() -> None:
        async with broker:
            pass

    run(verify())
    driver.topic_client.create_topic.assert_awaited_once_with(
        "billing", consumers=[consumer.name]
    )
    assert driver.topic_client.describe_topic.await_count == 3
