from asyncio import run, sleep
from datetime import timedelta
from uuid import uuid4

import pytest
from papilio_redis import Client

from papilio_tasks.faststream.results import Progress, Result, ResultReader
from papilio_tasks.faststream.results.redis import RedisResultBackend


def test_stored_none_is_distinct_from_missing_and_survives_redelivery(
    redis_url: str,
) -> None:
    async def verify() -> None:
        async with Client.from_url(redis_url) as client:
            ttl = timedelta(minutes=1)
            backend = RedisResultBackend(client, ttl=ttl)
            reader = ResultReader(backend)
            message_id = uuid4().hex
            result = Result[object](None, None, 0.2)
            await backend.set_result(message_id, result)
            duplicate = Result(0, None, 0.1)
            await backend.set_result(message_id, duplicate)
            assert await reader.get_result(message_id) == result
            assert await reader.get_results([]) == []
            other = RedisResultBackend(client, namespace="other", ttl=ttl)
            assert await other.get_result(message_id) is None

    run(verify())


def test_result_and_progress_expire(redis_url: str) -> None:
    async def verify() -> None:
        async with Client.from_url(redis_url) as client:
            ttl = timedelta(milliseconds=200)
            backend = RedisResultBackend(client, ttl=ttl)
            message_id = uuid4().hex
            first = Progress("starting", 0)
            last = Progress("processing", {"items": [1, 2]})
            result = Result(False, None, 0.1)
            await backend.set_progress(message_id, first)
            await backend.set_progress(message_id, last)
            await backend.set_result(message_id, result)
            assert await backend.get_progress(message_id) == last
            assert await backend.get_result(message_id) == result
            await sleep(0.3)
            assert await backend.get_progress(message_id) is None
            assert await backend.get_result(message_id) is None

    run(verify())


def test_wait_for_unknown_message_times_out(redis_url: str) -> None:
    async def verify() -> None:
        async with Client.from_url(redis_url) as client:
            ttl = timedelta(minutes=1)
            backend = RedisResultBackend(client, ttl=ttl)
            reader = ResultReader(backend)
            with pytest.raises(TimeoutError):
                await reader.wait_result("absent", timeout=0.05)

    run(verify())
