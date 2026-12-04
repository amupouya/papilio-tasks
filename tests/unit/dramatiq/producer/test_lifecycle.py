from asyncio import (
    CancelledError,
    Event,
    create_task,
    get_running_loop,
    run,
    sleep,
    timeout,
)
from threading import Event as ThreadEvent
from threading import get_ident
from unittest.mock import Mock

import pytest
from dramatiq import Broker

from papilio_tasks.dramatiq import ActorRouter, Message, open_producer


def test_cancelled_send_holds_its_slot_until_the_broker_call_finishes() -> None:
    async def verify() -> None:
        router = ActorRouter()
        entered = Event()
        release = ThreadEvent()
        loop = get_running_loop()
        published: list[int] = []
        threads: list[int] = []
        connection_error = OSError("connection unavailable")

        @router.actor()
        def save(number: int) -> int:
            return number

        def enqueue(message: Message[int], *, delay: int | None = None) -> Message[int]:
            threads.append(get_ident())
            number = message.args[0]
            published.append(number)
            if number == 1:
                loop.call_soon_threadsafe(entered.set)
                assert release.wait(5)
            if number == 2:
                raise connection_error
            return message

        def close() -> None:
            threads.append(get_ident())

        broker = Mock(
            spec=Broker,
            enqueue=Mock(side_effect=enqueue),
            close=Mock(side_effect=close),
        )

        def connect() -> Broker:
            threads.append(get_ident())
            return broker

        async with open_producer(connect) as producer, timeout(10):
            first = create_task(producer.send(save, 1))
            try:
                await entered.wait()
                first.cancel()
                with pytest.raises(CancelledError):
                    await first

                second = create_task(producer.send(save, 2))
                await sleep(0)
                assert published == [1] and not second.done()
            finally:
                release.set()

            with pytest.raises(OSError) as exception:
                await second
            assert exception.value is connection_error
            assert (await producer.send(save, 3)).args == (3,)

        with pytest.raises(RuntimeError, match="producer is closed"):
            await producer.send(save, 4)
        assert published == [1, 2, 3]
        assert len(threads) == 5
        assert len(set(threads)) == 1 and threads[0] != get_ident()

    run(verify())
