from __future__ import annotations

from asyncio import run, to_thread
from collections.abc import Callable, Iterator
from os import environ
from time import monotonic
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
from dramatiq import Worker

from papilio_tasks.dramatiq import ActorRouter, open_producer
from papilio_tasks.dramatiq.results import ResultBackend, ResultFailure, Results

if TYPE_CHECKING:
    from papilio_tasks.dramatiq.brokers.rabbitmq import RabbitmqBroker
    from papilio_tasks.dramatiq.brokers.redis import RedisBroker


@pytest.fixture(params=["redis", "memcached"])
def stores(
    request: pytest.FixtureRequest,
) -> Iterator[tuple[ResultBackend, ResultBackend]]:
    namespace = f"papilio-results-{uuid4().hex}"
    if request.param == "redis":
        url = environ.get("PAPILIO_TEST_REDIS_URL")
        if url is None:
            pytest.skip("Set PAPILIO_TEST_REDIS_URL for Redis results.")
        pytest.importorskip("redis")
        from redis import Redis

        from papilio_tasks.dramatiq.results.redis import RedisBackend

        with Redis.from_url(url) as writer, Redis.from_url(url) as reader:  # pyright: ignore[reportUnknownMemberType]
            yield (
                RedisBackend(client=writer, namespace=namespace),
                RedisBackend(  # pyright: ignore[reportUnknownMemberType]
                    client=reader, namespace=namespace
                ),
            )
        return

    address = environ.get("PAPILIO_TEST_MEMCACHED_ADDRESS")
    if address is None:
        pytest.skip("Set PAPILIO_TEST_MEMCACHED_ADDRESS for Memcached results.")
    pytest.importorskip("pylibmc")
    from papilio_tasks.dramatiq.results.memcached import MemcachedBackend

    yield (
        MemcachedBackend(servers=[address], namespace=namespace),
        MemcachedBackend(  # pyright: ignore[reportUnknownMemberType]
            servers=[address], namespace=namespace
        ),
    )


def test_reads_delayed_results_and_terminal_errors_across_clients(
    make_broker: Callable[[], RabbitmqBroker | RedisBroker],
    stores: tuple[ResultBackend, ResultBackend],
) -> None:
    async def verify() -> None:
        writer, reader = stores
        queue = f"results-{uuid4().hex}"
        router = ActorRouter(queue_name=queue)

        @router.actor(store_results=True, max_retries=0)
        def compute(value: int) -> int:
            if value < 0:
                raise ValueError("negative input")
            return value + 1

        broker = make_broker()
        broker.add_middleware(Results(backend=writer))
        broker.include_router(router)
        worker = Worker(broker, queues={queue}, worker_threads=1, worker_timeout=60)
        worker.start()
        try:
            async with open_producer(make_broker) as producer:
                planned = compute.message(41)
                start = monotonic()
                delayed = await producer.enqueue(planned, delay=250)
                result = await to_thread(
                    delayed.get_result, backend=reader, block=True, timeout=8000
                )
                assert result == 42
                assert delayed.message_id == planned.message_id
                assert monotonic() - start >= 0.20

                failed = await producer.send(compute, -1)
                with pytest.raises(ResultFailure) as error:
                    await to_thread(
                        failed.get_result, backend=reader, block=True, timeout=8000
                    )
                assert error.value.orig_exc_type == "ValueError"
                assert error.value.orig_exc_msg == "negative input"
        finally:
            worker.stop()
            broker.close()

    run(verify())
