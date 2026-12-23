from asyncio import CancelledError, run
from unittest.mock import AsyncMock

import pytest
from faststream import Response, StreamMessage
from faststream.context import ContextRepo
from faststream.exceptions import NackMessage, RejectMessage
from faststream.message import gen_cor_id

from papilio_tasks.faststream.results import (
    ResultBackend,
    ResultMessage,
    ResultMiddleware,
)


def test_untracked_messages_do_not_touch_the_backend() -> None:
    backend = AsyncMock(spec=ResultBackend)
    middleware = ResultMiddleware(backend)
    context = ContextRepo()
    delivery = middleware(None, context=context)
    message = StreamMessage[object](None, b"payload")

    async def process(msg: StreamMessage[object]) -> str:
        await context.get_local("papilio_progress").set_progress("processing")
        return "done"

    async def verify() -> None:
        value = await delivery.consume_scope(process, message)
        assert value == "done"
        assert context.get_local("papilio_progress") is None
        assert not backend.mock_calls

    run(verify())


@pytest.mark.parametrize(
    "error", [NackMessage(), RejectMessage(), CancelledError(), ValueError("private")]
)
def test_preserves_handler_errors_and_ignores_cancellation(
    error: BaseException,
) -> None:
    backend = AsyncMock(spec=ResultBackend)
    middleware = ResultMiddleware(backend)
    context = ContextRepo()
    delivery = middleware(None, context=context)
    message_id = gen_cor_id()
    message = StreamMessage[object](
        None, b"", headers={"papilio-result-id": message_id}
    )

    async def fail(msg: StreamMessage[object]) -> None:
        raise error

    async def verify() -> None:
        with pytest.raises(type(error)) as caught:
            await delivery.consume_scope(fail, message)
        assert caught.value is error
        if isinstance(error, CancelledError):
            assert not backend.mock_calls
        elif isinstance(error, NackMessage):
            backend.set_result.assert_not_called()
            backend.set_progress.assert_awaited_once()
        else:
            backend.set_result.assert_awaited_once()
            stored_id, result = backend.set_result.await_args.args
            assert stored_id == message_id
            assert result.error == type(error).__name__
            assert result.value is None

    run(verify())


def test_response_metadata_is_not_a_result() -> None:
    backend = AsyncMock(spec=ResultBackend)
    middleware = ResultMiddleware(backend)
    context = ContextRepo()
    delivery = middleware(None, context=context)
    tracked = ResultMessage()
    message = StreamMessage[object](
        None, b"", headers={"papilio-result-id": tracked.id}
    )
    response = Response(0, headers={"private": "hidden"})

    async def process(msg: StreamMessage[object]) -> Response:
        return response

    async def verify() -> None:
        value = await delivery.consume_scope(process, message)
        assert value is response
        stored_id, result = backend.set_result.await_args.args
        assert stored_id == tracked.id
        assert result.value == 0

    run(verify())
