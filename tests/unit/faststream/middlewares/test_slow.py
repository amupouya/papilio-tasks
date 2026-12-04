from asyncio import run
from logging import WARNING

import pytest
from faststream import SourceType, StreamMessage
from faststream.context import ContextRepo

from papilio_tasks.faststream.middlewares import SlowMessageMiddleware, slow


def test_slow_consumer_logs_timing_without_swallowing_the_original_error(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    times = iter((0.0, 0.01, 1.0, 1.25))
    monkeypatch.setattr(slow, "perf_counter", lambda: next(times))
    middleware = SlowMessageMiddleware(0.1)
    message = StreamMessage[object](None, b"private-payload", message_id="event-42")
    response = StreamMessage[object](None, b"", source_type=SourceType.RESPONSE)
    context = ContextRepo()
    error = RuntimeError("handler failed")

    async def succeed(_message: StreamMessage[object]) -> str:
        return "ok"

    async def fail(_message: StreamMessage[object]) -> None:
        raise error

    async def exercise() -> None:
        assert (
            await middleware(None, context=context).consume_scope(succeed, response)
            == "ok"
        )
        assert (
            await middleware(None, context=context).consume_scope(succeed, message)
            == "ok"
        )
        with pytest.raises(RuntimeError) as failure:
            await middleware(None, context=context).consume_scope(fail, message)
        assert failure.value is error

    with caplog.at_level(WARNING, logger=slow.__name__):
        run(exercise())

    (record,) = caplog.records
    assert record.__dict__["message_id"] == "event-42"
    assert record.__dict__["duration_seconds"] == 0.25
    assert "event-42" in record.getMessage()
    assert "private-payload" not in record.getMessage()
