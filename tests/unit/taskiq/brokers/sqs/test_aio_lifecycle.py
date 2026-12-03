from asyncio import run
from unittest.mock import AsyncMock, MagicMock

import pytest

from papilio_tasks.taskiq.brokers.sqs.aio import SQSBroker


@pytest.mark.parametrize("fail_s3_startup", (False, True))
def test_aio_closes_every_entered_sdk_client_once(
    monkeypatch: pytest.MonkeyPatch, fail_s3_startup: bool
) -> None:
    sqs = MagicMock()
    s3 = MagicMock()
    sqs.__aenter__.return_value.get_queue_url = AsyncMock(
        return_value={"QueueUrl": "http://example.test/queue"}
    )
    if fail_s3_startup:
        s3.__aenter__.side_effect = RuntimeError("S3 client failed to open")

    def open_client(service: str, **_options: object) -> MagicMock:
        return {"sqs": sqs, "s3": s3}[service]

    session = MagicMock()
    session.create_client.side_effect = open_client
    monkeypatch.setattr("taskiq_aio_sqs.sqs_broker.get_session", lambda: session)

    async def verify() -> None:
        broker = SQSBroker("queue")
        if fail_s3_startup:
            with pytest.raises(RuntimeError, match="S3 client failed to open"):
                await broker.startup()
        else:
            await broker.startup()
        await broker.shutdown()
        await broker.shutdown()

    run(verify())
    sqs.__aexit__.assert_awaited_once()
    if fail_s3_startup:
        s3.__aexit__.assert_not_awaited()
    else:
        s3.__aexit__.assert_awaited_once()
